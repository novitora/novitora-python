# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""What the library says about its work. ``fixtures/events.json`` is the same file in the library for Node.js."""

from __future__ import annotations

import asyncio
import hashlib
import itertools
import json
import logging
import re
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any, Callable, Dict, List, cast

import pytest
from conftest import REAL_SLEEP, Answer, Do, Reply, Seen, Serve, Store, batch, failure, job
from opentelemetry import context, trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from novitora import (
    APIError,
    APITimeoutError,
    AsyncNovitora,
    File,
    JobFailedError,
    Novitora,
    NovitoraError,
    NovitoraEvent,
    __version__,
    error_report,
    from_stream,
    save,
)
from novitora._events import Work
from novitora._runners import Runner
from novitora._steps import Late, Send
from novitora.otel import open_telemetry

pytestmark = pytest.mark.quiet
KEY = "nvt_live_eu_Aa1Bb2Cc3"
SECRETS = re.compile(r"nvt_|whsec_|token=|secret|plan\.mov|order-77|https?:", re.IGNORECASE)
"""Whatever of these comes out is one too many."""
EXPECTED = json.loads((Path(__file__).parent / "fixtures" / "events.json").read_text(encoding="utf-8"))
MB = 1024 * 1024
RESULT = b"r" * 3000


def story() -> Answer:
    """A big file goes up in two parts, the answer to the start gets lost, the job is slow, the API is busy once, and
    the result breaks off in the middle."""
    counts = {name: itertools.count(1) for name in ("starts", "reads", "downloads")}
    is_first_part_told = threading.Event()

    def answer(request: Seen, reply: Reply, count: int) -> None:
        own = f"http://{request.headers['host']}"
        id = {"request-id": "req_4c1Fb0"}
        if request.path == "/v1/files/start-upload":
            parts = [
                {"url": f"{own}/put/{n}?token=secret", "offset": n * 11 * MB, "size": 11 * MB, "received": False}
                for n in (0, 1)
            ]
            reply.json(201, {"id": "file_1", "upload": {"headers": {}, "parts": parts}}, id)
        elif request.path.startswith("/put/0"):
            reply.send(200)
            threading.Timer(0.1, is_first_part_told.set).start()
        elif request.path.startswith("/put/1"):
            is_first_part_told.wait(10)
            reply.send(200)
        elif request.path == "/v1/files/file_1":
            reply.json(200, {"id": "file_1", "name": "secret-plan.mov"}, id)
        elif request.method == "POST":
            if next(counts["starts"]) == 1:
                reply.hang_up()
            else:
                reply.json(201, job("queued"), id)
        elif request.path.startswith("/v1/jobs/"):
            reads = next(counts["reads"])
            if reads == 2:
                reply.json(503, failure("temporarily_unavailable", True), {"retry-after": "1"})
            elif reads < 4:
                reply.json(200, job("running"), id)
            else:
                outputs = [{"id": "file_2", "name": "secret-plan.mp4", "label": None, "size": 3000}]
                link = f"{own}/get/secret-plan.mp4?token=secret"
                reply.json(200, job("succeeded", outputs=outputs, output_count=1, download_url=link), id)
        else:
            mark = {"etag": f'"{hashlib.sha256(RESULT).hexdigest()}"', "content-type": "video/mp4"}
            if next(counts["downloads"]) == 1:
                reply.send(200, RESULT[:1000], {**mark, "content-length": "3000"})
                reply.hang_up()
            else:
                start = int(request.headers["range"][len("bytes=") : -1])
                reply.send(206, RESULT[start:], {**mark, "content-range": f"bytes {start}-2999/3000"})

    return answer


def tell_it(client: Any) -> Any:
    input = {"file": File(b"\0" * (22 * MB), "secret-plan.mov"), "to": "mp4", "reference": "order-77"}
    run: Any = client.run
    download: Any = client.download
    if isinstance(client, Novitora):
        return len(download(run("convert", input, idempotency_key="order-77-secret")).bytes())

    async def work() -> int:
        return len(await (await download(await run("convert", input, idempotency_key="order-77-secret"))).bytes())

    return work()


def plain(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Times and hosts differ from run to run, and numbers count on over all clients."""
    runs: Dict[int, int] = {}
    calls: Dict[int, int] = {}
    found: List[Dict[str, Any]] = []
    for one in events:
        event: Dict[str, Any] = {**one, "run": runs.setdefault(one["run"], len(runs) + 1)}
        for name in {"ms", "wait_ms"} & event.keys():
            assert isinstance(event[name], int)
            event[name] = "a time"
        if "host" in event:
            event["host"] = re.sub(r"\d+$", "…", event["host"])
        if "call_id" in event:
            event["call_id"] = calls.setdefault(event["call_id"], len(calls) + 1)
        found.append(event)
    return found


def test_a_run_with_everything_in_it_is_told_once_and_in_its_order(
    serve: Serve, do: Do, pauses: List[float], caplog: pytest.LogCaptureFixture
) -> None:
    events: List[Dict[str, Any]] = []
    with caplog.at_level(logging.DEBUG, "novitora"):
        assert do(serve(story()), tell_it, api_key=KEY, on_event=events.append) == 3000
    assert plain(events) == EXPECTED
    assert not SECRETS.search(json.dumps(events))
    lines = [one.getMessage() for one in caplog.records if one.name == "novitora"]
    assert len(lines) == len(events)
    assert not SECRETS.search("\n".join(lines))
    assert re.fullmatch(
        r'run=\d+ retry call="POST /v1/tools/convert" call_id=\d+ host=127\.0\.0\.1:\d+ attempt=2 '
        r"reason=connection_lost wait_ms=\d+ ms=\d+",
        next(line for line in lines if " retry " in line),
    )


def test_a_function_that_raises_changes_nothing_and_that_is_said_once(
    serve: Serve, do: Do, pauses: List[float], caplog: pytest.LogCaptureFixture
) -> None:
    def on_event(event: NovitoraEvent) -> None:
        raise ValueError(KEY)

    assert do(serve(story()), tell_it, on_event=on_event) == 3000
    assert [one.getMessage() for one in caplog.records] == [
        "Novitora: your on_event function raised an error (ValueError). The work goes on. This is said once."
    ]


def test_a_function_that_is_slow_starts_nothing_twice_and_loses_nothing(
    serve: Serve, do: Do, pauses: List[float]
) -> None:
    server = serve(story())
    assert do(server, tell_it, on_event=lambda event: REAL_SLEEP(0.03)) == 3000
    # The second is the repeat after the lost answer, with the same key: the API does the work once.
    starts = [one.headers["idempotency-key"] for one in server.seen if one.path.startswith("/v1/tools/convert")]
    assert starts == ["order-77-secret"] * 2


async def never(event: NovitoraEvent) -> None: ...


@pytest.mark.parametrize("on_event", [never, "print"])
@pytest.mark.parametrize("client", [Novitora, AsyncNovitora])
def test_what_can_never_hear_an_event_is_refused_at_once(client: Callable[..., Any], on_event: Any) -> None:
    with pytest.raises(NovitoraError, match="on_event is a function"):
        client(api_key="x", on_event=on_event)


def test_nothing_is_said_when_nobody_asked(
    serve: Serve, do: Do, pauses: List[float], caplog: pytest.LogCaptureFixture, capfd: pytest.CaptureFixture[str]
) -> None:
    assert do(serve(story()), tell_it) == 3000
    assert caplog.records == []
    assert capfd.readouterr() == ("", "")


PROGRAM = """
import logging, sys
from novitora import Novitora
{setup}
Novitora(api_key="nvt_live_eu_x", base_url={url!r}).account.get()
"""


@pytest.mark.parametrize(
    ("setup", "expected"),
    [
        ("", r"\d{4}-\d\d-\d\dT[\d:]+\.\d{3}Z novitora run=1 call call=\"GET /v1/account\" call_id=1 host=\S+ .*\n"),
        ("logging.basicConfig(format='mine: %(message)s')", r"mine: run=1 call call=\"GET /v1/account\" .*\n"),
        # One that does not want such lines does not keep them from whoever asked for them.
        (
            "logging.basicConfig()\nlogging.getLogger().handlers[0].setLevel(logging.INFO)",
            r"\d{4}\S+Z novitora run=1 .*\n",
        ),
    ],
)
def test_the_environment_switches_the_log_on_and_each_line_comes_once(
    serve: Serve, setup: str, expected: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {"data": []}))
    monkeypatch.setenv("NOVITORA_LOG", "debug")
    program = PROGRAM.format(setup=setup, url=server.url)
    ran = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, check=True)  # noqa: S603
    assert re.fullmatch(expected, ran.stderr), ran.stderr
    assert ran.stdout == ""


def test_what_a_server_or_a_caller_puts_into_an_address_or_an_id_does_not_come_out(serve: Serve, do: Do) -> None:
    bad = failure(KEY)
    bad["error"]["request_id"] = f"req_{KEY}"
    server = serve(lambda _, reply, count: reply.json(404, bad, {"request-id": KEY}))
    events: List[Dict[str, Any]] = []
    works: List[Callable[[Any], Any]] = [
        lambda client: client.jobs.get("secret plan.mov"),
        lambda client: client.request("GET", "/v1/jobs/order-77/secret?token=secret"),
        lambda client: client.batches.get("order-77"),
        lambda client: client.batches.cancel("order-77"),
        lambda client: client.run("secret-plan.mov", {"file": "https://example.com/?token=secret"}),
    ]
    for work in works:
        with pytest.raises(APIError) as caught:
            do(server, work, on_event=events.append)
        assert not SECRETS.search(json.dumps(error_report(caught.value)))
    assert [event.get("call", event["type"]) for event in events] == [
        "GET /v1/jobs/{id}",
        "GET /v1/jobs/{id}/{id}",
        "GET /v1/batches/{id}",
        "POST /v1/batches/{id}/cancel",
        "run",
        "POST /v1/tools/{id}",
        "run",
    ]
    assert events[-1]["tool"] == "{id}"
    assert not SECRETS.search(json.dumps(events))


def test_an_error_becomes_a_report_without_a_link_a_name_or_a_word_of_its_own(
    serve: Serve, do: Do, pauses: List[float]
) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        body = failure("bad_gateway", True)
        body["error"]["message"] = KEY
        reply.hang_up() if count < 3 else reply.json(502, body)

    server = serve(answer)
    input = {"file": File(b"x", "secret-plan.mov"), "to": "pdf"}
    with pytest.raises(APIError) as caught:
        do(server, lambda client: client.run("convert", input))
    report = cast(Dict[str, Any], error_report(caught.value))
    assert re.fullmatch(r"\w+/\d+\.\S+; \w+ \w+", report.pop("runtime"))
    assert isinstance(report.pop("ms"), int)
    assert report == {
        "library": "novitora-python",
        "version": __version__,
        "error": "ServerError",
        "code": "bad_gateway",
        "status": 502,
        "request_id": "req_1",
        "call": "POST /v1/tools/convert",
        "attempts": 3,
    }
    link = {"id": "file_1", "url": f"{server.url}/get?token=secret"}
    with pytest.raises(APIError) as caught:
        do(server, lambda client: client.download(link))
    assert error_report(caught.value).get("call") == "GET {result}"
    assert "token=" not in repr(vars(caught.value))

    dates = {"created_at": "2026-12-29T10:00:00Z", "finished_at": "2026-12-29T10:00:04.000Z"}
    failed = job("failed", **dates, error=failure("password_required")["error"])
    events: List[Dict[str, Any]] = []
    with pytest.raises(JobFailedError) as ended:
        do(
            serve(lambda _, reply, count: reply.json(201, failed)),
            lambda c: c.run("convert", input),
            on_event=events.append,
        )
    why = cast(Dict[str, Any], error_report(ended.value))
    assert (why["error"], why["code"], why["job_id"], why["ms"]) == (
        "JobFailedError",
        "password_required",
        "job_1",
        4000,
    )
    assert (events[-1]["state"], events[-1]["job_id"], events[-1]["error"]) == ("failed", "job_1", "JobFailedError")
    assert error_report(TypeError("secret"))["error"] == "TypeError"


def test_every_way_to_end_is_told(serve: Serve, do: Do) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        is_batch = request.path.startswith("/v1/batches")
        reply.json(200, batch("finished") if is_batch else job("running"))

    server = serve(answer)
    events: List[Dict[str, Any]] = []

    def states() -> List[str]:
        found = [event.get("state", event["type"]) for event in events]
        events.clear()
        return found

    input = {"file": "https://example.com/a", "to": "pdf"}
    do(server, lambda client: client.run("convert", input, max_wait=0), on_event=events.append)
    assert states() == ["started", "call", "job", "unfinished"]
    many = {"files": [input["file"]], "to": "pdf"}
    do(server, lambda client: client.batches.run("convert", many), on_event=events.append)
    assert (events[-1]["type"], events[-1]["batch_id"]) == ("run", "batch_1")
    assert states() == ["started", "call", "job", "finished"]
    with pytest.raises(JobFailedError):
        do(
            serve(lambda _, reply, count: reply.json(200, job("canceled"))),
            lambda c: c.run("convert", input),
            on_event=events.append,
        )
    assert states() == ["started", "call", "job", "canceled"]
    # Without a `run()` the requests of one method still have one number, and another method has another one.
    do(server, lambda client: client.start("convert", input), on_event=events.append)
    do(server, lambda client: client.jobs.get("job_1"), on_event=events.append)
    assert [event["type"] for event in events] == ["call", "job", "call"]
    assert events[0]["run"] == events[1]["run"] != events[2]["run"]


def test_the_end_of_max_total_is_told_as_time_and_not_as_stopped(serve: Serve, do: Do) -> None:
    events: List[Dict[str, Any]] = []

    def slow(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "GET":
            REAL_SLEEP(2)
        reply.json(200, job("running"))

    with pytest.raises(APITimeoutError, match="max_total") as caught:
        input = {"file": "https://example.com/a", "to": "pdf"}
        do(serve(slow), lambda client: client.run("convert", input, max_total=1), on_event=events.append)
    assert [(event["type"], event.get("state"), event.get("error")) for event in events] == [
        ("run", "started", None),
        ("call", None, None),
        ("job", None, None),
        ("call", None, "APITimeoutError"),
        ("run", "failed", "APITimeoutError"),
    ]
    assert events[-1]["job_id"] == "job_1"
    report = error_report(caught.value)
    assert (report["error"], report.get("call"), report.get("job_id")) == (
        "APITimeoutError",
        "GET /v1/jobs/{id}",
        "job_1",
    )


@pytest.mark.parametrize("what", ["request", "pause"])
def test_a_wait_that_ends_a_little_early_is_the_end_of_max_total(
    serve: Serve, monkeypatch: pytest.MonkeyPatch, what: str
) -> None:
    def early(seconds: float) -> None:
        REAL_SLEEP(seconds - 0.01)

    def send(_: Runner, step: Send, seconds: float) -> Any:
        step.leaves()
        early(seconds)
        raise Late("it took too long")

    if what == "request":
        monkeypatch.setattr(Runner, "send", send)
    else:
        monkeypatch.setattr("novitora._runners.time.sleep", early)
    busy = serve(lambda _, reply, count: reply.json(503, failure("busy", True), {"retry-after": "5"}))
    events: List[NovitoraEvent] = []
    client = Novitora(api_key=KEY, base_url=busy.url, on_event=events.append)
    with client, pytest.raises(APITimeoutError, match="max_total"):
        client.jobs.get("job_1", max_total=0.3)
    assert [event["type"] for event in events] == (["call"] if what == "request" else ["retry", "call"])
    assert len(busy.seen) == (0 if what == "request" else 1)


def test_a_request_that_ends_long_before_max_total_is_tried_again(
    monkeypatch: pytest.MonkeyPatch, pauses: List[float]
) -> None:
    def send(_: Runner, step: Send, seconds: float) -> Any:
        raise Late("the system gave the connection up")

    monkeypatch.setattr(Runner, "send", send)
    with Novitora(api_key=KEY) as client, pytest.raises(APITimeoutError, match="did not answer"):
        client.jobs.get("job_1", max_total=50)
    assert len(pauses) > 0


def test_a_request_that_max_total_did_not_let_out_is_not_told(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(200, job("running")))
    events: List[Dict[str, Any]] = []
    input = {"file": "https://example.com/a", "to": "pdf"}
    with pytest.raises(APITimeoutError, match="max_total") as caught:
        do(
            server,
            lambda client: client.run("convert", input, max_total=0.5, on_update=lambda _: REAL_SLEEP(0.6)),
            on_event=events.append,
        )
    assert [request.method for request in server.seen] == ["POST"]
    assert [event["call"] for event in events if event["type"] == "call"] == ["POST /v1/tools/convert"]
    assert events[-1]["error"] == "APITimeoutError"
    assert "call" not in error_report(caught.value)


def test_the_report_names_the_request_that_max_total_ended(serve: Serve, do: Do, tmp_path: Path) -> None:
    server = serve(lambda _, reply, count: REAL_SLEEP(1))
    link = {"id": "file_1", "url": f"{server.url}/get?token=secret"}

    def upload(client: Any) -> Any:
        return client.files.upload(b"small", max_total=0.3)

    def fetch(client: Any) -> Any:
        # An async download begins inside `save()`, and has its time.
        own: Dict[str, Any] = {"max_total": 0.3} if isinstance(client, Novitora) else {}
        return save(client.download(link, **own), tmp_path / "r", max_total=0.3)

    for name, call in (("POST /v1/files", upload), ("GET {result}", fetch)):
        with pytest.raises(APITimeoutError, match="max_total") as caught:
            do(server, call)
        report = error_report(caught.value)
        assert (report.get("call"), report.get("attempts")) == (name, 1)
        assert 200 < report.get("ms", 0) < 1000


def test_a_stream_tells_of_each_part(serve: Serve, do: Do) -> None:
    events: List[Dict[str, Any]] = []
    size = 40 * MB

    def answer(request: Seen, reply: Reply, count: int) -> None:
        own = f"http://{request.headers['host']}"
        if request.path == "/v1/files/start-upload":
            half = size // 2
            parts = [
                {
                    "number": n + 1,
                    "url": f"{own}/put/{n}?token=secret",
                    "offset": n * half,
                    "size": half,
                    "received": False,
                }
                for n in (0, 1)
            ]
            reply.json(201, {"id": "file_1", "upload": {"headers": {}, "parts": parts}})
        elif request.path.startswith("/put"):
            reply.send(200)
        else:
            reply.json(200, {"id": "file_1", "name": "secret-plan.mov"})

    server = serve(answer)
    stream = from_stream((bytes(MB) for _ in range(40)), name="secret-plan.mov", size=size)
    do(server, lambda client: client.files.upload(stream), on_event=events.append)
    assert [(e["bytes"], e["of"]) for e in events if e["type"] == "progress"] == [(size // 2, size), (size, size)]
    assert len({event["run"] for event in events}) == 1
    assert not SECRETS.search(json.dumps(events))


def test_a_save_that_deletes_is_one_piece_of_work(serve: Serve, do: Do, tmp_path: Path) -> None:
    store = Store(serve)
    events: List[Dict[str, Any]] = []
    done = do(store.server, lambda client: client.run("convert", {"file": b"a", "to": "pdf"}))
    target = tmp_path / "secret-plan.pdf"
    do(store.server, lambda client: save(client.download(done), target, then_delete=True), on_event=events.append)
    assert store.jobs == {}
    calls = [event for event in events if event["type"] == "call"]
    assert [event["call"] for event in calls] == ["GET {result}", "DELETE /v1/jobs/{id}"]
    assert len({event["run"] for event in calls}) == 1
    assert not SECRETS.search(json.dumps(events))


def test_no_try_is_told_that_was_never_made(serve: Serve, do: Do) -> None:
    events: List[Dict[str, Any]] = []

    def told() -> List[Any]:
        found = [(event["type"], event.get("attempts"), event.get("status"), event.get("error")) for event in events]
        events.clear()
        return found

    # The caller's time is over before the next try.
    busy = serve(lambda _, reply, count: reply.json(503, failure("busy", True), {"retry-after": "5"}))
    do(busy, lambda client: client.wait(job("running"), max_wait=0.3), on_event=events.append)
    assert told() == [("call", 1, 503, "ServerError")]
    slow = serve(lambda _, reply, count: REAL_SLEEP(0.6))
    do(slow, lambda client: client.wait(job("running"), max_wait=0.3), on_event=events.append)
    assert told() == [("call", 1, None, "APITimeoutError")]
    # It ends once, also when it fails.
    gone = serve(lambda _, reply, count: reply.json(404, failure("not_found")))
    with pytest.raises(APIError):
        do(gone, lambda client: client.wait("job_1"), on_event=events.append)
    assert told() == [("call", 1, 404, "NotFoundError")]
    with pytest.raises(NovitoraError, match="cannot be sent as JSON"):
        do(gone, lambda client: client.request("POST", "/v1/jobs", json={"pages": {1, 2}}), on_event=events.append)
    assert told() == []


def test_a_time_that_is_over_in_a_pause_names_what_went_wrong(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(503, failure("busy", True), {"retry-after": "1"}))
    events: List[Dict[str, Any]] = []

    def on_event(event: Any) -> None:
        events.append(event)
        if event["type"] == "retry":
            REAL_SLEEP(0.8)  # the caller's own function takes the rest of the time

    do(server, lambda client: client.wait(job("running"), max_wait=1.6), on_event=on_event)
    assert [event["type"] for event in events] == ["retry", "call"]
    assert (events[1]["attempts"], events[1]["status"], events[1]["error"]) == (1, 503, "ServerError")


def test_the_end_of_a_run_is_the_last_that_is_told_also_with_threads() -> None:
    told: List[Any] = []
    is_inside, may_go_on = threading.Event(), threading.Event()

    def tell(type: str, run: int, fields: Any) -> None:
        if type == "progress":
            is_inside.set()
            may_go_on.wait(10)
        told.append(fields.get("state", type))

    def flow() -> Any:
        yield None

    work = Work(tell)
    running = work.run("convert", flow())
    next(running)
    part = threading.Thread(target=work.progress, args=("upload", 1, 2))
    part.start()
    is_inside.wait(10)
    threading.Timer(0.1, may_go_on.set).start()
    running.close()
    part.join()
    assert told == ["started", "progress", "stopped"]


def test_a_loop_through_all_pages_is_one_piece_of_work(serve: Serve, do: Do) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        reply.json(200, {"data": [{"id": "job_1"}], "next_cursor": None if "cursor" in request.path else "more"})

    def all_of(client: Any) -> Any:
        if isinstance(client, Novitora):
            return len(list(client.jobs.list()))

        async def count() -> int:
            return len([one async for one in client.jobs.list()])

        return count()

    events: List[Dict[str, Any]] = []
    assert do(serve(answer), all_of, on_event=events.append) == 2
    assert len(events) == 2
    assert events[0]["run"] == events[1]["run"]


def test_nothing_is_told_of_a_run_that_is_over() -> None:
    told: List[Any] = []
    work = Work(lambda type, run, fields: told.append(fields.get("state", type)))

    def flow() -> Any:
        yield None

    running = work.run("convert", flow())
    next(running)
    running.close()
    work.progress("upload", 1, 2)  # by a thread that has not heard of it yet
    assert told == ["started", "stopped"]


def test_an_error_output_that_is_closed_changes_nothing(serve: Serve, monkeypatch: pytest.MonkeyPatch) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {"credits": 1}))
    monkeypatch.setenv("NOVITORA_LOG", "debug")
    program = "import sys\nfrom novitora import Novitora\nclient = Novitora(api_key='x', base_url=sys.argv[1])\n"
    program += "sys.stderr.close()\nprint(client.account.get())"
    ran = subprocess.run([sys.executable, "-c", program, server.url], capture_output=True, text=True, check=False)  # noqa: S603
    assert ran.stdout == "{'credits': 1}\n"


async def test_a_task_that_is_stopped_is_told_as_stopped(serve: Serve) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "GET":
            is_waiting.set()
            is_over.wait(10)
        reply.json(200, job("running"))

    is_waiting, is_over = threading.Event(), threading.Event()
    events: List[Dict[str, Any]] = []
    async with AsyncNovitora(api_key="x", base_url=serve(answer).url, on_event=cast(Any, events.append)) as client:
        task = asyncio.create_task(client.run("convert", {"file": "https://example.com/a", "to": "pdf"}))
        await asyncio.to_thread(is_waiting.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    is_over.set()
    assert [event.get("state", event["type"]) for event in events] == ["started", "call", "job", "call", "stopped"]
    assert [event.get("error") for event in events[-2:]] == ["AbortError", "AbortError"]


def test_opentelemetry_gets_a_whole_span_also_for_an_odd_address(pauses: List[float]) -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    client = Novitora(api_key=KEY, base_url="http://nvt_.invalid", on_event=open_telemetry(provider), retries=False)
    with client, pytest.raises(NovitoraError):
        client.account.get()
    assert [span.name for span in exporter.get_finished_spans()] == ["GET /v1/account", "novitora GET /v1/account"]


def test_opentelemetry_gets_one_tree_for_a_run_with_the_names_for_http(serve: Serve, pauses: List[float]) -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    outer = provider.get_tracer("a program").start_span("order")
    token = context.attach(trace.set_span_in_context(outer))
    try:
        with Novitora(api_key=KEY, base_url=serve(story()).url, on_event=open_telemetry(provider)) as client:
            assert tell_it(client) == 3000
    finally:
        context.detach(token)
    outer.end()
    spans = exporter.get_finished_spans()

    def tree(id: Any, depth: int = 0) -> List[str]:
        below = [span for span in spans if (span.parent.span_id if span.parent else None) == id]
        lines: List[str] = []
        for span in sorted(below, key=lambda one: one.start_time or 0):
            lines += ["  " * depth + span.name, *tree(cast(Any, span.context).span_id, depth + 1)]
        return lines

    lines = tree(None)
    assert lines[:2] == ["order", "  novitora convert"]
    assert len(lines) == len(spans)
    start = lines.index("    novitora POST /v1/tools/convert")
    assert lines[start : start + 4] == [
        "    novitora POST /v1/tools/convert",
        "      POST /v1/tools/convert",
        "      POST /v1/tools/convert",
        "    novitora GET /v1/jobs/{id}",
    ]
    assert len([line for line in lines if re.match(r" {4}\S.*\{upload\}", line)]) == 2

    def facts(span: ReadableSpan) -> Dict[str, Any]:
        return dict(span.attributes or {})

    lost, again = (span for span in spans if span.name == "POST /v1/tools/convert")
    assert (lost.kind, lost.status.status_code) == (SpanKind.CLIENT, StatusCode.ERROR)
    port = facts(lost).pop("server.port")
    assert facts(lost) == {
        "http.request.method": "POST",
        "url.template": "/v1/tools/convert",
        "server.address": "127.0.0.1",
        "server.port": port,
        "error.type": "connection_lost",
    }
    assert isinstance(port, int)
    assert facts(again)["http.request.resend_count"] == 1
    assert facts(again)["http.response.status_code"] == 201
    assert not SECRETS.search("".join(span.to_json() for span in spans))
