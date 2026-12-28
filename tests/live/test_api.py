# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""The same list runs in every Novitora library (novitora-node: test/live/api.test.ts), with the same names.

Needs NOVITORA_API_KEY; a test key is enough and costs nothing, because every file here is one of the public samples.
NOVITORA_BASE_URL points it at another address.
"""

from __future__ import annotations

import inspect
import os
import uuid
from pathlib import Path
from typing import Any, Callable, Iterator
from urllib.request import Request, urlopen

import pytest
from anyio.from_thread import start_blocking_portal

from novitora import (
    AsyncNovitora,
    InvalidRequestError,
    JobFailedError,
    NotFoundError,
    Novitora,
    from_path,
    has_ended,
    save,
)

pytestmark = pytest.mark.live
Do = Callable[[Callable[[Any], Any]], Any]


def sample(name: str) -> str:
    return f"https://novitora.com/samples/{name}"


@pytest.fixture(params=["sync", "async"])
def do(request: pytest.FixtureRequest) -> Iterator[Do]:
    """``do(lambda client: client.run(...))``, once with each client."""
    if request.param == "sync":
        with Novitora() as client:
            yield lambda work: work(client)
        return
    with start_blocking_portal() as portal:

        async def run(work: Callable[[Any], Any]) -> Any:
            async with AsyncNovitora() as client:
                result = work(client)
                if hasattr(result, "__aiter__"):
                    return [one async for one in result]
                return await result if inspect.isawaitable(result) else result

        yield lambda work: portal.call(run, work)


def test_runs_a_tool_on_a_link_and_saves_the_result(do: Do, tmp_path: Path) -> None:
    job = do(lambda client: client.run("convert", {"file": sample("invoice.docx"), "to": "pdf"}))
    path = do(lambda client: save(client.download(job), tmp_path))
    assert path == tmp_path / "invoice.pdf"
    assert path.read_bytes()[:5] == b"%PDF-"


def test_sends_a_file_from_the_disk(do: Do, tmp_path: Path) -> None:
    path = tmp_path / "offer.pdf"
    address = os.environ.get("NOVITORA_SAMPLE_PDF", sample("offer.pdf"))
    with urlopen(Request(address, headers={"user-agent": "novitora-live-tests"})) as answer:  # noqa: S310
        path.write_bytes(answer.read())
    job = do(lambda client: client.run("compress-pdf", {"file": from_path(path)}))
    assert job["inputs"][0]["name"] == "offer.pdf"


def test_two_starts_with_one_key_are_one_job_also_with_two_files(do: Do) -> None:
    files = [sample("offer.pdf"), sample("terms.pdf")]
    key = f"live-{uuid.uuid4()}"
    first = do(lambda client: client.run("merge-pdf", {"files": files}, idempotency_key=key))
    second = do(lambda client: client.run("merge-pdf", {"files": files}, idempotency_key=key))
    assert first["id"] == second["id"]


def test_gives_one_job_to_the_next_before_it_has_ended(do: Do) -> None:
    first = do(lambda client: client.start("convert", {"file": sample("invoice.docx"), "to": "pdf"}))
    second = do(lambda client: client.run("file-info", {"file": first}))
    assert second["data"]["format"] == "pdf"


def test_gives_the_unfinished_job_when_the_time_is_over_and_waits_on(do: Do) -> None:
    job = do(lambda client: client.run("convert", {"file": sample("invoice.docx"), "to": "pdf"}, max_wait=0))
    assert do(lambda client: client.wait(job["id"]))["status"] == "succeeded"


def test_raises_when_the_job_fails_with_the_job_on_the_error(do: Do) -> None:
    with pytest.raises(JobFailedError) as caught:
        do(lambda client: client.run("compress-pdf", {"file": sample("locked.pdf")}))
    assert caught.value.code == "password_required"
    assert has_ended(caught.value.job)


def test_runs_a_batch_from_the_disk_and_by_link_and_a_file_that_fails_stops_nothing(do: Do, tmp_path: Path) -> None:
    path = tmp_path / "offer.pdf"
    address = os.environ.get("NOVITORA_SAMPLE_PDF", sample("offer.pdf"))
    with urlopen(Request(address, headers={"user-agent": "novitora-live-tests"})) as answer:  # noqa: S310
        path.write_bytes(answer.read())
    files = [from_path(path), sample("locked.pdf"), sample("terms.pdf")]
    batch = do(lambda client: client.batches.run("compress-pdf", {"files": files}))
    assert [batch["counts"][one] for one in ("total", "succeeded", "failed")] == [3, 2, 1]
    assert [(one["batch_index"], one["error"]["code"]) for one in batch["failures"]] == [(1, "password_required")]
    assert do(lambda client: save(client.download(batch), tmp_path / "batch.zip")).read_bytes()[:2] == b"PK"
    jobs = do(lambda client: client.jobs.list(batch_id=batch["id"]))
    assert [one["batch_index"] for one in jobs] == [0, 1, 2]


def test_names_the_field_that_is_wrong(do: Do) -> None:
    with pytest.raises(InvalidRequestError) as caught:
        do(lambda client: client.run("compress-pdf", {"file": sample("offer.pdf"), "levl": 1}))
    assert (caught.value.code, caught.value.param) == ("unknown_option", "levl")


def test_lists_reads_and_deletes(do: Do) -> None:
    reference = f"live-{uuid.uuid4()}"
    job = do(lambda client: client.run("file-info", {"file": sample("offer.pdf"), "reference": reference}))
    found = do(lambda client: client.jobs.list(reference=reference))
    assert [one["id"] for one in found] == [job["id"]]
    do(lambda client: client.jobs.delete(job["id"]))
    with pytest.raises(NotFoundError):
        do(lambda client: client.jobs.get(job["id"]))


def test_knows_the_tools_and_the_account(do: Do) -> None:
    assert do(lambda client: client.tools.get("convert"))["name"] == "convert"
    assert len(do(lambda client: client.formats.list().page())["data"]) > 50
    assert (do(lambda client: client.account.get())["credits"]["available"] or 0) >= 0  # None with a test key
