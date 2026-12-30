# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Deletes what was saved, and all that the API holds because of it."""

from __future__ import annotations

import logging
from contextlib import suppress
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, TypeVar

from ._errors import NotFoundError, NovitoraError
from ._files import Sent, send_all
from ._pages import listed, turned
from ._steps import Call, Flow, RequestOptions, Settings, segment, send_json

E = TypeVar("E", bound=BaseException)
Thing = Mapping[str, Any]
"""A job, a batch or a file, as the API gave it."""

log = logging.getLogger("novitora")
MOST_REMEMBERED = 100_000
"""More ids than this are not remembered. The oldest go first."""
sent_for: Dict[str, Sent] = {}
"""What this program sent for each job or batch that it started, apart from what went inside the call: the API does not
count that as a part of the job, so it would stay. An entry without files says that there is nothing of that kind."""


def remember(id: object, sent: Sent) -> None:
    if not isinstance(id, str):
        return  # a strange answer: whoever waits for that job says so
    sent_for.pop(id, None)
    sent_for[id] = sent
    # Counted only now and then: it takes a moment, and a few more do no harm.
    if len(sent_for) % 1000 == 0 or len(sent) >= 100:
        over = sum(len(one) + 1 for one in list(sent_for.values())) - MOST_REMEMBERED
        for oldest in list(sent_for):
            if over <= 0 or oldest == id:
                break
            over -= len(sent_for.pop(oldest, {})) + 1


def about(thing: Optional[Thing], error: E) -> E:
    """Puts the job or the batch on an error, so that whoever catches it can fetch the result later."""
    kind = str(thing["id"]).partition("_")[0] if thing else None
    if kind in ("job", "batch") and isinstance(error, NovitoraError) and getattr(error, kind) is None:
        setattr(error, kind, thing)
    return error


def remove(settings: Settings, kind: str, ids: Sequence[str], options: RequestOptions) -> Flow[None]:
    """Deletes them, a few at a time. What is gone already is as good."""
    failures: List[Exception] = []

    def one(id: str) -> Flow[None]:
        call = Call("DELETE", f"/v1/{kind}/{segment(id)}", patient=lambda: not failures)
        with suppress(NotFoundError):
            yield from send_json(settings, call, options)

    yield from send_all([one(id) for id in ids], failures)


def pages(settings: Settings, path: str, query: Mapping[str, Any], options: RequestOptions) -> Flow[List[Any]]:
    """All entries of a list."""
    found: List[Any] = []
    seen: Set[str] = set()
    call = Call("GET", path, query=query)
    while True:
        page = listed((yield from send_json(settings, call, options)))
        found += page["data"]
        cursor = page.get("next_cursor")
        if not cursor:
            return found
        call = turned(call, cursor, seen)


def outputs_of(settings: Settings, job: Thing, options: RequestOptions) -> Flow[List[Any]]:
    """All files that a job made. The job itself shows only the first ones."""
    # A job that the caller got before its end shows no files, and may have some by now.
    if job["status"] == "succeeded" and len(job["outputs"]) >= job["output_count"]:
        return list(job["outputs"])
    return (yield from pages(settings, f"/v1/jobs/{segment(job['id'])}/outputs", {}, options))


def is_extra(file: Thing) -> bool:
    """Something beside the result, such as the text of ``ocr-pdf``. No download of a job or a batch has it."""
    return file.get("label") is not None


def inputs_of(job: Thing) -> List[str]:
    """The files that this program sent for a job and that no other job of its batch still takes."""
    own = sent_for.get(job["id"])
    if own is not None:
        return list(own)
    shared = sent_for.get(job.get("batch_id") or "", {})
    free: List[str] = []
    inputs: List[Thing] = job.get("inputs") or []
    for id in dict.fromkeys(str(file["id"]) for file in inputs):
        if id in shared:
            shared[id] -= 1
            if shared[id] <= 0:
                free.append(id)
    if shared:
        # So that its share is given back once, also when the same job is saved twice.
        remember(job["id"], dict.fromkeys(free, 1))
    return free


def tell_about_others(id: str) -> None:
    # Only the program that started a job knows which of its files the library sent.
    log.warning(
        "Novitora: %s was deleted. This program did not start it, so files that were sent for it on their own stay "
        "until their time is over, or until `files.delete(id)`.",
        id,
    )


def delete_saved(settings: Settings, thing: Thing, options: RequestOptions) -> Flow[None]:
    """The job with its results, and what the library sent for it. What the caller sent or named by its id stays. When
    something of the job was not saved, only what was saved goes, and one line says so."""
    settings = settings.begin()
    id = thing["id"]
    if "counts" in thing:
        done = yield from pages(settings, "/v1/jobs", {"batch_id": id, "status": "succeeded"}, options)
        for job in done:
            if any(map(is_extra, (yield from outputs_of(settings, job, options)))):
                log.warning(
                    "Novitora: nothing of the batch %s was deleted, because its ZIP does not have the extra files of "
                    "its jobs. Save those from `jobs.outputs(id)`, and then use `batches.delete(id)`.",
                    id,
                )
                return
        sent = sent_for.get(id)
        yield from remove(settings, "batches", [id], options)
        yield from remove(settings, "files", list(sent or ()), options)
        remember(id, {})
        if sent is None:
            tell_about_others(id)
        return

    if "outputs" not in thing:
        yield from remove(settings, "files", [id], options)
        log.warning(
            "Novitora: %s was deleted. Its job stays, with its other files: `jobs.delete(id)` deletes all of it.", id
        )
        return

    outputs = yield from outputs_of(settings, thing, options)
    others = len([file for file in outputs if is_extra(file)])
    if others:
        yield from remove(settings, "files", [file["id"] for file in outputs if not is_extra(file)], options)
        log.warning(
            "Novitora: the job %s stays, because it has %s more %s that you did not save: `jobs.outputs(id)` has them. "
            "What you saved was deleted.",
            id,
            others,
            "file" if others == 1 else "files",
        )
        return
    is_known = id in sent_for or thing.get("batch_id") in sent_for
    yield from remove(settings, "jobs", [id], options)
    yield from remove(settings, "files", inputs_of(thing), options)
    remember(id, {})
    if not is_known and thing.get("input_count"):
        tell_about_others(id)
