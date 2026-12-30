# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import io
import json
import re
import struct
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest
from conftest import REAL_SLEEP, Do, Reply, Seen, Serve, batch, failure

from novitora import APIConnectionError, APIError, File, NovitoraError, RateLimitError, from_path, has_ended, save

pytestmark = pytest.mark.usefixtures("pauses")
KEY = "idempotency-key"


def is_start(request: Seen) -> bool:
    return request.path.startswith("/v1/batches/") and request.method == "POST"


def text_of(request: Seen) -> str:
    """A file's text, so that its id says which one it was."""
    found = re.search(rb"\r\n\r\n(.*?)\r\n--", request.body, re.DOTALL)
    return found[1].decode() if found else ""


def takes(request: Seen, reply: Reply, count: int = 0) -> None:
    """Takes every file, and starts every batch."""
    if is_start(request):
        reply.json(201, batch("queued"))
    elif request.path == "/v1/files":
        reply.json(201, {"id": f"file_{text_of(request)}"})
    else:
        reply.json(200, batch("finished"))


def test_files_of_this_machine_are_sent_first_each_once_and_a_second_run_sends_the_same(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    server = serve(takes)
    (tmp_path / "a.pdf").write_text("a")
    film = File(b"film", "film.mov")
    link = "https://example.com/b.pdf"
    for _ in range(2):
        files = [from_path(tmp_path / "a.pdf"), link, film, {"id": "job_9"}, film, io.BytesIO()]
        given = {"files": files, "to": "mp4"}
        done = do(server, lambda c, given=given: c.batches.run("convert", given, idempotency_key="archive-7"))
        assert done["status"] == "finished"
    uploads = [one for one in server.seen if one.path == "/v1/files"]
    assert sorted(map(text_of, uploads)) == ["a", "a", "film", "film"]
    assert len({one.headers[KEY] for one in uploads}) == 2
    starts = [one for one in server.seen if is_start(one)]
    assert [(one.path, one.headers[KEY]) for one in starts] == [("/v1/batches/convert", "archive-7")] * 2
    # An empty file goes inside the call: the API refuses it on its own, and here only its own job fails.
    sent = ["file_a", link, "file_film", "job_9", "file_film", "data:application/octet-stream;base64,"]
    assert [json.loads(one.body) for one in starts] == [{"files": sent, "to": "mp4"}] * 2


def test_each_entry_of_jobs_keeps_its_own_options_and_equal_files_have_keys_of_their_own(serve: Serve, do: Do) -> None:
    server = serve(takes)
    link = "https://example.com/b.pdf"
    jobs = [
        {"files": [File(b"a", "1"), "file_9"], "file_name": "one"},
        {"files": [link, File(b"b", "2")]},
        {"files": [File(b"a", "3")]},
    ]
    do(server, lambda client: client.batches.start("merge-pdf", {"jobs": jobs, "reference": "order-1"}))
    assert json.loads(server.seen[-1].body) == {
        "jobs": [
            {"files": ["file_a", "file_9"], "file_name": "one"},
            {"files": [link, "file_b"]},
            {"files": ["file_a"]},
        ],
        "reference": "order-1",
    }
    assert len({one.headers[KEY] for one in server.seen if one.path == "/v1/files"}) == 3
    assert isinstance(jobs[0]["files"][0], File)  # the caller's own list stays as it was


@pytest.mark.parametrize(
    ("given", "message"),
    [
        ({"files": ["file_1", "a.pdf"]}, r"`files\[1\]` is a text, but neither a link nor an id"),
        ({"files": [b"a", from_path("/none/b.pdf")]}, r"b\.pdf"),
        ({"jobs": [{"file": "file_1"}, b"a"]}, r"`jobs\[1\]` is not what one job takes"),
        ({"jobs": [{"file": "file_1"}, {"file": {"name": "a"}}]}, r"`jobs\[1\].file` is no file"),
        ({"files": [File(b"a", "a.pdf")] * 1001}, "takes 1000 files or jobs"),
    ],
)
def test_a_slip_is_an_error_before_anything_is_sent(serve: Serve, do: Do, given: Dict[str, Any], message: str) -> None:
    server = serve(takes)
    with pytest.raises((NovitoraError, FileNotFoundError), match=message):
        do(server, lambda client: client.batches.run("convert", given))
    assert server.seen == []


def test_a_full_minute_is_waited_out_however_often_the_api_says_so_but_not_a_full_day(
    serve: Serve, do: Do, monkeypatch: pytest.MonkeyPatch
) -> None:
    refused = 0
    pause = "1"

    def answer(request: Seen, reply: Reply, count: int) -> None:
        nonlocal refused
        if request.method == "POST":
            refused += 1
            if refused <= 6:
                # The sixth answer is a break, and still the first try: a rate limit is none.
                status = 502 if refused == 6 else 429
                return reply.json(status, failure("rate_limited", True), {"retry-after": pause})
        return takes(request, reply)

    server = serve(answer)
    given = {"files": [b"a"], "to": "pdf"}
    do(server, lambda client: client.batches.start("convert", given))
    assert len(server.seen) == 8
    refused = 2  # the start itself waits as well
    do(server, lambda client: client.batches.start("convert", {"files": ["file_1"], "to": "pdf"}))
    refused = 0
    with pytest.raises(RateLimitError):
        do(server, lambda client: client.start("convert", {"file": "file_1", "to": "pdf"}))
    assert refused == 3
    refused = 0
    with pytest.raises(RateLimitError):
        do(server, lambda client: client.batches.start("convert", given, retries=False))
    assert refused == 1
    refused = 0
    pause = "3600"
    with pytest.raises(RateLimitError) as caught:
        do(server, lambda client: client.batches.start("convert", given))
    assert (refused, caught.value.retry_after) == (1, 3600)

    # Five minutes at most, with the bit by chance: then the caller hears of it.
    refused = 0
    pause = "299"
    with monkeypatch.context() as patch, pytest.raises(RateLimitError):
        patch.setattr("novitora._steps.random.random", lambda: 0.5)
        do(server, lambda client: client.batches.start("convert", given))
    assert refused == 1
    refused = 0
    pause = "1"
    monkeypatch.setattr("novitora._steps.monotonic", lambda: time.monotonic() + refused * 301)
    with pytest.raises(RateLimitError):
        do(server, lambda client: client.batches.start("convert", given))
    assert refused == 1


def test_every_call_of_a_batch_waits_longer_than_a_minute_when_the_api_says_so_also_each_of_a_big_file(
    serve: Serve, do: Do
) -> None:
    refused: Dict[str, int] = {}

    def answer(request: Seen, reply: Reply, count: int) -> None:
        call = f"{request.method} {request.path}"
        refused[call] = refused.get(call, 0) + 1
        if refused[call] == 1:
            reply.json(429, failure("rate_limited", True), {"retry-after": "61"})
        elif request.method == "PUT":
            reply.send(200)
        elif request.path == "/v1/files/start-upload":
            parts = [{"number": 1, "offset": 0, "size": 5, "url": f"{server.url}/part", "received": False}]
            upload: Dict[str, Any] = {"method": "PUT", "headers": {}, "parts": parts, "expires_at": ""}
            reply.json(200, {"id": "file_big", "upload": upload})
        else:
            takes(request, reply)

    server = serve(answer)
    do(server, lambda client: client.batches.start("convert", {"files": [bytes(21 * 1024 * 1024)], "to": "pdf"}))
    assert refused == {
        "POST /v1/files/start-upload": 2,
        "PUT /part": 2,
        "GET /v1/files/file_big": 2,
        "POST /v1/batches/convert": 2,
    }


def test_a_batch_waits_no_hour_for_something_that_is_broken(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.send(502, b"", {"retry-after": "3600"}))
    with pytest.raises(APIError):
        do(server, lambda client: client.batches.start("convert", {"files": ["file_1"], "to": "pdf"}))
    assert len(server.seen) == 1


def test_a_part_that_is_refused_stops_the_other_parts_that_wait(serve: Serve, do: Do, pauses: List[float]) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.path == "/v1/files/start-upload":
            parts = [
                {"number": i, "offset": i, "size": 1, "url": f"{server.url}/part{i}", "received": False} for i in (1, 2)
            ]
            upload: Dict[str, Any] = {"method": "PUT", "headers": {}, "parts": parts, "expires_at": ""}
            reply.json(200, {"id": "file_big", "upload": upload})
        elif request.path == "/part1":
            REAL_SLEEP(0.1)
            reply.json(413, failure("file_too_large"))
        else:
            reply.json(429, failure("rate_limited", True), {"retry-after": "200"})

    server = serve(answer)
    with pytest.raises(APIError, match="file_too_large"):
        do(server, lambda client: client.batches.start("convert", {"files": [bytes(21 * 1024 * 1024)], "to": "pdf"}))
    assert sum(pauses) < 100


def test_a_file_that_the_api_refuses_is_named_stops_the_others_and_starts_nothing(serve: Serve, do: Do) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if text_of(request) != "bad":
            REAL_SLEEP(0.05)  # or a busy machine takes many of them before the client hears of the bad one
            return takes(request, reply)
        return reply.json(413, failure("file_too_large"))

    server = serve(answer)
    jobs = [{"file": File(b"bad" if i == 3 else b"good", f"{i}.pdf")} for i in range(200)]
    with pytest.raises(APIError) as caught:
        do(server, lambda client: client.batches.run("compress-pdf", {"jobs": jobs}))
    assert (caught.value.code, caught.value.param) == ("file_too_large", "jobs[3].file")
    assert str(caught.value) == "jobs[3].file (3.pdf): about file_too_large"
    assert (caught.value.idempotency_key or "").startswith("sdk-")
    assert len(server.seen) < 20
    assert not any(map(is_start, server.seen))


def test_a_file_that_the_api_refuses_also_stops_those_that_wait_for_the_next_minute(serve: Serve, do: Do) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if text_of(request) != "bad":
            return reply.json(429, failure("rate_limited", True), {"retry-after": "50"})
        until = time.monotonic() + 5
        while len(server.seen) < 4 and time.monotonic() < until:
            time.sleep(0.001)
        return reply.json(413, failure("file_too_large"))

    server = serve(answer)
    with pytest.raises(APIError, match=r"^files\[3\] "):
        do(server, lambda client: client.batches.run("convert", {"files": [b"a", b"b", b"c", b"bad"], "to": "pdf"}))
    assert len(server.seen) == 4


def test_failed_files_and_a_canceled_batch_are_no_errors_and_the_caller_hears_how_far_it_is(
    serve: Serve, do: Do
) -> None:
    counts = {"total": 3, "queued": 0, "running": 0, "succeeded": 0, "failed": 3, "canceled": 0}
    states = [batch("queued"), batch("running"), batch("a-state-of-2028"), batch("finished", counts=counts)]
    server = serve(
        lambda request, reply, count: reply.json(
            201 if is_start(request) else 200, states.pop(0) if states else batch("canceled")
        )
    )
    heard: List[str] = []

    def hear(one: Dict[str, Any]) -> None:
        heard.append(one["status"])

    given = {"files": ["file_1"], "to": "pdf"}
    done = do(server, lambda c: c.batches.run("convert", given, on_update=hear))
    assert done["counts"]["failed"] == 3
    assert heard == ["queued", "running", "a-state-of-2028", "finished"]
    assert [one.path for one in server.seen[1:]] == ["/v1/batches/batch_1?wait=25"] * 3
    assert do(server, lambda client: client.batches.wait("batch_1"))["status"] == "canceled"
    assert [has_ended(done), has_ended(batch("canceled")), has_ended(batch("running"))] == [True, True, False]
    do(server, lambda client: client.batches.wait(done))
    assert len(server.seen) == 5  # it had ended, so nobody was asked


def test_waits_on_in_a_state_that_only_the_other_kind_ends_in(serve: Serve, do: Do) -> None:
    jobs = ["finished", "succeeded"]
    batches = ["succeeded", "failed", "finished"]

    def answer(request: Seen, reply: Reply, count: int) -> None:
        is_job = request.path.startswith("/v1/jobs/")
        reply.json(200, {"id": "job_1", "status": jobs.pop(0)} if is_job else batch(batches.pop(0)))

    server = serve(answer)
    assert do(server, lambda client: client.wait("job_1"))["status"] == "succeeded"
    assert do(server, lambda client: client.batches.wait("batch_1"))["status"] == "finished"
    assert len(server.seen) == 5
    # What has no id of ours has ended in any of them.
    others = [
        {"status": "finished"},
        {"status": "succeeded"},
        {"id": 1, "status": "succeeded"},
        {"id": None, "status": "finished"},
    ]
    assert [has_ended(one) for one in others] == [True] * 4


def test_the_unfinished_batch_comes_back_when_the_callers_time_is_over(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(201, batch("running")))
    given = {"files": ["file_1"], "to": "pdf"}
    assert do(server, lambda client: client.batches.run("convert", given, max_wait=0))["status"] == "running"


@pytest.mark.parametrize("how", ["run", "start"])
def test_an_error_leads_on_by_the_key_when_the_start_was_cut_by_the_batch_when_it_had_begun(
    serve: Serve, do: Do, how: str
) -> None:
    is_gone = True

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if is_gone and is_start(request):
            return reply.hang_up()
        if request.method == "GET":
            return reply.json(404, failure("not_found"))
        return takes(request, reply)

    server = serve(answer)
    given = {"files": [b"a"], "to": "pdf"}
    with pytest.raises(APIConnectionError) as cut:
        do(server, lambda client: getattr(client.batches, how)("convert", given))
    assert cut.value.batch is None
    assert len([one for one in server.seen if is_start(one)]) == 3
    is_gone = False
    key = cut.value.idempotency_key
    do(server, lambda client: client.batches.start("convert", given, idempotency_key=key))
    assert {one.headers[KEY] for one in server.seen if is_start(one)} == {key}
    assert len({one.headers[KEY] for one in server.seen if one.path == "/v1/files"}) == 1
    with pytest.raises(APIError) as later:
        do(server, lambda client: client.batches.run("convert", given))
    assert later.value.batch
    assert later.value.batch["id"] == "batch_1"


def test_the_zip_of_a_batch_goes_on_where_it_broke_off_by_its_link_or_with_the_key(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    content = bytes(i % 251 for i in range(299_978)) + struct.pack("<4s12xIxx", b"PK\x05\x06", 299_978)

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.path == "/v1/batches/batch_1":
            return reply.json(200, batch("finished"))
        start = int(request.headers.get("range", "bytes=0-")[6:-1])
        rest = content[start:]
        headers = {
            "content-type": "application/zip",
            "content-disposition": 'attachment; filename="convert-3.zip"',
            "content-length": str(len(rest)),
            "etag": '"one"',
        }
        if start:
            headers["content-range"] = f"bytes {start}-{len(content) - 1}/{len(content)}"
        reply.send(206 if start else 200, rest[:100_000], headers)
        return reply.hang_up() if len(rest) > 100_000 else None

    server = serve(answer)
    linked = batch("finished", download_url=f"{server.url}/d/convert-3.zip")
    content_path = "/v1/batches/batch_1/content"
    for source, place, key in (
        (linked, "/d/convert-3.zip", None),
        ("batch_1", content_path, "Bearer nvt_live_eu_x"),
    ):
        server.seen.clear()
        path = do(server, lambda client, source=source: save(client.download(source), f"{tmp_path}/"))
        assert path == tmp_path / "convert-3.zip"
        assert path.read_bytes() == content
        parts = [one for one in server.seen if one.path != "/v1/batches/batch_1"]
        assert len(parts) == 3
        seen: List[Optional[str]] = [value for one in parts for value in (one.path, one.headers.get("authorization"))]
        assert seen == [place, key] * 3
    with pytest.raises(NovitoraError, match="comes as a ZIP"):
        do(server, lambda client: save(client.download(linked), tmp_path / "all.pdf"))
