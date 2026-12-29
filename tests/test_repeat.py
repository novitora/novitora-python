# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import email.utils
import logging
import math
import platform
import sys
import time
import traceback
from typing import Any, Callable, List, Type

import pytest
from conftest import REAL_SLEEP, Do, Reply, Seen, Serve, failure, job

from novitora import (
    APIConnectionError,
    APIError,
    APITimeoutError,
    File,
    JobFailedError,
    NotFoundError,
    Novitora,
    NovitoraError,
    RateLimitError,
    ServerError,
    __version__,
)
from novitora._errors import quoted, retry_after_seconds
from novitora._steps import pause_before

INPUT = {"file": "https://novitora.com/samples/invoice.docx", "to": "pdf"}
pytestmark = pytest.mark.usefixtures("pauses")


def convert(client: Any) -> Any:
    return client.run("convert", INPUT)


def cut_off(reply: Reply) -> None:
    reply.send(201, b'{"id":', {"content-type": "application/json", "content-length": "999"})
    reply.hang_up()


Break = Callable[[Reply], None]


def page_of_a_proxy(reply: Reply) -> None:
    reply.send(502, b"<html>", {"content-type": "text/html"})


def busy(reply: Reply) -> None:
    reply.json(503, failure("temporarily_unavailable", True), {"retry-after": "1"})


BREAKS: List[Any] = [
    pytest.param(Reply.hang_up, id="the connection breaks before the answer"),
    pytest.param(cut_off, id="the answer breaks off"),
    pytest.param(page_of_a_proxy, id="a proxy answers with a page"),
    pytest.param(busy, id="503"),
]


@pytest.mark.parametrize("break_it", BREAKS)
def test_a_start_is_repeated_with_the_same_key(serve: Serve, do: Do, break_it: Break) -> None:
    server = serve(lambda _, reply, count: break_it(reply) if count < 3 else reply.json(201, job("succeeded")))
    assert do(server, convert)["status"] == "succeeded"
    assert len(server.seen) == 3
    keys = {one.headers["idempotency-key"] for one in server.seen}
    assert len(keys) == 1 and keys.pop().startswith("sdk-")


def test_never_more_than_three_times_in_all(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.hang_up())
    with pytest.raises(APIConnectionError):
        do(server, lambda client: client.start("convert", INPUT))
    assert len(server.seen) == 3


def test_not_at_all_when_repeats_are_switched_off(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(500, failure("internal_error", True)))
    with pytest.raises(APIError) as caught:
        do(server, lambda client: client.start("convert", INPUT), retries=False)
    assert (caught.value.status, caught.value.code, caught.value.request_id) == (500, "internal_error", "req_1")
    assert len(server.seen) == 1
    with pytest.raises(APIError):
        do(server, lambda client: client.wait("job_1", retries=False))
    assert len(server.seen) == 2


def test_two_calls_have_two_keys_and_a_key_of_the_caller_is_sent_as_it_is(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(201, job("succeeded")))
    do(server, lambda client: client.start("convert", INPUT))
    do(server, lambda client: client.start("convert", INPUT))
    do(server, lambda client: client.start("convert", INPUT, idempotency_key="order-7"))
    keys = [one.headers["idempotency-key"] for one in server.seen]
    assert len(set(keys)) == 3 and keys[2] == "order-7"


@pytest.mark.parametrize("status", [408, 425, 500, 502, 504, 520, 524, 529, 530])
def test_a_start_is_repeated_after(serve: Serve, do: Do, status: int) -> None:
    server = serve(lambda _, reply, count: reply.send(status) if count == 1 else reply.json(201, job("succeeded")))
    assert do(server, lambda client: client.start("convert", INPUT))["status"] == "succeeded"
    assert len(server.seen) == 2


@pytest.mark.parametrize(("kind", "break_it"), [(APIConnectionError, Reply.hang_up), (ServerError, page_of_a_proxy)])
def test_an_error_brings_the_key_so_that_the_caller_can_go_on_without_paying_twice(
    serve: Serve, do: Do, kind: Type[NovitoraError], break_it: Break
) -> None:
    server = serve(lambda _, reply, count: break_it(reply))
    with pytest.raises(kind) as caught:
        do(server, convert)
    assert caught.value.idempotency_key == server.seen[0].headers["idempotency-key"]
    # The key of the work, also when it broke at one of its uploads, which have keys of their own.
    files = [INPUT["file"], b"pdf"]
    with pytest.raises(kind) as caught:
        do(server, lambda client: client.run("merge-pdf", {"files": files}, idempotency_key="order-7"))
    assert caught.value.idempotency_key == "order-7"


def test_a_slip_is_refused_before_anything_is_sent(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(201, job("succeeded")))
    with pytest.raises(NovitoraError, match="idempotency_key"):
        do(server, lambda client: client.start("convert", INPUT, idempotency_key=""))
    with pytest.raises(TypeError, match="idempotencyKey"):
        do(server, lambda client: client.run("convert", INPUT, idempotencyKey="order-7"))
    assert server.seen == []


def test_a_pause_longer_than_a_minute_goes_to_the_caller(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(429, failure("daily_limit", True), {"retry-after": "3600"}))
    with pytest.raises(RateLimitError) as caught:
        do(server, lambda client: client.start("convert", INPUT))
    assert caught.value.retry_after == 3600
    assert len(server.seen) == 1


def test_the_pauses_are_about_1_and_4_seconds_and_never_shorter_than_the_api_asked() -> None:
    for _ in range(200):
        assert 0.75 <= (pause_before(1) or 0) <= 1.25
        assert 3 <= (pause_before(2) or 0) <= 5
        assert (pause_before(1, {"retry-after": "7"}) or 0) >= 7
        assert (pause_before(1, {"retry-after": "0"}) or 0) >= 1


def test_a_time_to_come_back_is_read_by_the_clock_of_the_server_because_the_one_here_can_be_wrong() -> None:
    new_year, later = "Fri, 01 Jan 2027 00:00:00 GMT", "Fri, 01 Jan 2027 00:00:30 GMT"
    assert retry_after_seconds({"retry-after": later, "date": new_year}) == 30
    assert retry_after_seconds({"retry-after": new_year, "date": later}) == 0
    assert (retry_after_seconds({"retry-after": email.utils.formatdate(time.time() + 40, usegmt=True)}) or 0) > 30
    assert retry_after_seconds({"retry-after": "soon", "date": new_year}) is None


def test_what_must_not_happen_twice_is_repeated_only_when_the_api_refused_it(serve: Serve, do: Do) -> None:
    def answer(_: Seen, reply: Reply, count: int) -> None:
        if count == 1:
            reply.json(429, failure("too_many_requests", True), {"retry-after": "1"})
        else:
            reply.hang_up()

    server = serve(answer)
    with pytest.raises(APIConnectionError):
        do(server, lambda client: client.webhooks.rotate_secret("wh_1", {}))
    assert len(server.seen) == 2


@pytest.mark.parametrize(("before", "is_done"), [([503], False), ([429], False), ([500], True), ([500, 503], True)])
def test_a_delete_that_finds_nothing_is_done_only_when_an_earlier_try_may_have_done_it(
    serve: Serve, do: Do, before: List[int], is_done: bool
) -> None:
    def answer(_: Seen, reply: Reply, count: int) -> None:
        is_early = count <= len(before)
        reply.json(before[count - 1] if is_early else 404, failure("busy" if is_early else "not_found"))

    server = serve(answer)
    if is_done:
        assert do(server, lambda client: client.jobs.delete("job_1")) is None
    else:
        with pytest.raises(NotFoundError):
            do(server, lambda client: client.jobs.delete("job_1"))


def test_a_repeated_delete_that_finds_nothing_is_done_and_a_first_one_is_an_error(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.hang_up() if count == 1 else reply.json(404, failure("not_found")))
    assert do(server, lambda client: client.jobs.delete("job_1")) is None
    with pytest.raises(NotFoundError):
        do(server, lambda client: client.jobs.delete("job_1"))


def test_waiting_goes_on_through_a_state_it_does_not_know(serve: Serve, do: Do, pauses: List[float]) -> None:
    states = ["queued", "paused_for_review", "running", "succeeded"]
    server = serve(lambda _, reply, count: reply.json(200, job(states[count - 1])))
    updates: List[str] = []

    def note(one: Any) -> None:
        updates.append(one["status"])

    done = do(server, lambda client: client.run("convert", INPUT, on_update=note))
    assert done["status"] == "succeeded"
    assert updates == states
    assert [one.path for one in server.seen[:2]] == ["/v1/tools/convert?wait=25", "/v1/jobs/job_1?wait=25"]
    # This server answers at once and names no pause. It is asked once a second.
    assert len(pauses) == 2 and all(0 < pause <= 1 for pause in pauses)


@pytest.mark.parametrize(("status", "code"), [("failed", "password_required"), ("canceled", "job_canceled")])
def test_a_job_that_failed_is_an_error_that_carries_it(serve: Serve, do: Do, status: str, code: str) -> None:
    reason = failure("password_required")["error"] if status == "failed" else None
    server = serve(lambda _, reply, count: reply.json(201, job(status, error=reason)))
    with pytest.raises(JobFailedError) as caught:
        do(server, convert)
    assert (caught.value.job["id"], caught.value.code) == ("job_1", code)


def test_the_unfinished_job_comes_back_when_the_time_of_the_caller_is_over(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(200, job("running")))
    assert do(server, lambda client: client.run("convert", INPUT, max_wait=0))["status"] == "running"
    assert len(server.seen) == 1


def test_a_start_that_the_api_holds_gets_that_time_on_top_of_its_own_limit(serve: Serve, do: Do) -> None:
    def answer(_: Seen, reply: Reply, count: int) -> None:
        REAL_SLEEP(0.4)
        reply.json(201, job("succeeded"))

    server = serve(answer)
    assert do(server, lambda client: client.run("convert", INPUT, timeout=0.1))["status"] == "succeeded"
    assert len(server.seen) == 1


def test_waiting_reads_on_through_a_longer_break_because_the_job_goes_on_too(serve: Serve, do: Do) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "POST":
            reply.json(201, job("queued"))
        elif count < 5:
            reply.json(503, failure("temporarily_unavailable", True))
        elif count < 6:
            reply.hang_up()
        else:
            reply.json(200, job("succeeded"))

    server = serve(answer)
    assert do(server, convert)["status"] == "succeeded"
    assert len(server.seen) == 6


def test_waiting_ends_when_nothing_answered_for_five_minutes_and_the_error_carries_the_job(
    serve: Serve, do: Do, monkeypatch: pytest.MonkeyPatch
) -> None:
    gone = [0.0]

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "POST":
            return reply.json(201, job("queued"))
        gone[0] += 65  # so that a slow machine has seconds to spare
        reply.hang_up()

    monkeypatch.setattr("novitora._client.monotonic", lambda: time.monotonic() + gone[0])
    server = serve(answer)
    with pytest.raises(APIConnectionError) as caught:
        do(server, convert)
    assert caught.value.job and caught.value.job["id"] == "job_1"
    assert len(server.seen) == 6


def test_waiting_ends_at_once_when_the_api_says_that_asking_again_is_of_no_use(serve: Serve, do: Do) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "POST":
            reply.json(201, job("queued"))
        else:
            reply.json(404, failure("not_found"))

    server = serve(answer)
    with pytest.raises(NotFoundError):
        do(server, convert)
    assert len(server.seen) == 2


def test_waiting_asks_without_waiting_once_something_broke_off_a_waiting_answer(serve: Serve, do: Do) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "POST":
            reply.json(201, job("queued"))
        elif "wait=" in request.path:
            reply.hang_up()
        else:
            reply.json(200, job("running" if count < 5 else "succeeded"), {"retry-after": "2"})

    server = serve(answer)
    assert do(server, convert)["status"] == "succeeded"
    assert [one.path for one in server.seen[1:]] == ["/v1/jobs/job_1?wait=25"] + ["/v1/jobs/job_1"] * 3


def test_waiting_never_outlasts_the_time_of_the_caller_also_when_a_read_hangs(
    serve: Serve, do: Do, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.undo()  # with the real clock

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "POST":
            reply.json(201, job("running"))
        else:
            REAL_SLEEP(10)

    server = serve(answer)
    before = time.monotonic()
    for retries in (True, False):
        found = do(server, lambda client, own=retries: client.run("convert", INPUT, max_wait=1.2, retries=own))
        assert found["status"] == "running"
    assert time.monotonic() - before < 8


def test_what_an_upload_took_of_the_time_of_the_caller_is_no_longer_asked_for(
    serve: Serve, do: Do, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.undo()  # with the real clock

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.path.startswith("/v1/tools/"):
            return reply.json(201, job("succeeded"))
        REAL_SLEEP(1.2)
        reply.json(201, {"id": "file_1"})

    server = serve(answer)
    pair = {"files": ["file_0", File(b"pdf", "a.pdf")]}
    do(server, lambda client: client.run("merge-pdf", pair, max_wait=2.9))
    assert "wait=2" not in server.seen[-1].path


def test_the_key_goes_to_the_address_of_the_api_only_and_never_after_a_redirect(serve: Serve, do: Do) -> None:
    other = serve(lambda _, reply, count: reply.send(200, b"bytes"))

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.path.startswith("/v1/account"):
            reply.send(302, b"", {"location": f"{other.url}/steal"})
        else:
            reply.json(200, job("succeeded", output_count=1, download_url=f"{other.url}/d/x.pdf"))

    server = serve(answer)
    do(server, lambda client: client.download("job_1"))
    with pytest.raises(APIError) as caught:
        do(server, lambda client: client.account.get())
    assert caught.value.status == 302
    assert all(one.headers["authorization"] == "Bearer nvt_live_eu_x" for one in server.seen)
    assert len(other.seen) == 1
    assert "authorization" not in other.seen[0].headers


def test_says_once_that_something_is_outdated_however_many_jobs_there_are(
    serve: Serve, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("novitora._steps.warned", set[str]())
    more = {
        "sunset": "Wed, 01 Jan 2031 00:00:00 GMT",
        "link": '<https://novitora.com/next>; rel="next", <https://novitora.com/docs/2-0-1>; rel="deprecation"',
    }

    def answer(request: Seen, reply: Reply, count: int) -> None:
        reply.json(200, job("succeeded"), {"deprecation": "@1893456000", **(more if request.method == "POST" else {})})

    server = serve(answer)
    with caplog.at_level(logging.WARNING, "novitora"):
        for id in ("job_1", "job_2", "job_3"):
            client = Novitora(api_key="nvt_live_eu_x", base_url=server.url)
            client.jobs.get(id)
        client.files.get("file_1")
        # A page of its own is about one thing, such as this version of the library, in whatever call it comes.
        for tool in ("convert", "newer-tool"):
            client.start(tool, INPUT)
    sent_by = f"It was sent by {client._client.settings.user_agent}."
    assert [one.message for one in caplog.records] == [
        "Novitora: something in GET /v1/jobs/{id} is outdated. See https://novitora.com/docs/api/changelog. " + sent_by,
        "Novitora: something in GET /v1/files/{id} is outdated. See https://novitora.com/docs/api/changelog. "
        + sent_by,
        "Novitora: something in POST /v1/tools/convert is outdated and stops working on Wed, 01 Jan 2031 00:00:00 GMT. "
        "See https://novitora.com/docs/2-0-1. " + sent_by,
    ]


def test_only_what_has_nothing_to_say_may_answer_without_a_body(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.send(204, b""))
    calls: List[Callable[[Any], Any]] = [
        lambda client: client.start("convert", INPUT),
        lambda client: client.jobs.get("job_1"),
        lambda client: client.wait("job_1", max_wait=0),
    ]
    for call in calls:
        with pytest.raises(APIConnectionError):
            do(server, call)
    before = len(server.seen)
    do(server, lambda client: client.jobs.delete("job_1"))
    do(server, lambda client: client.request("POST", "/v1/something-new"))
    assert len(server.seen) == before + 2


@pytest.mark.parametrize("status", [200, 302, 500])
@pytest.mark.parametrize(
    "body",
    [
        '<html><script>go("/x?token=hidden")</script><a href=/dl/hidden>Sign in</a> to the Wi-Fi at '
        "https://hidden.test/a or /files/hidden?x=1</html>",
        '<a title="A > B" href=/dl/hidden>Sign in</a>',
        'Go to "/dl/hidden", (/dl/hidden) or ./dl/hidden with the code hidden_0123456789_0123456789',
        '{"object":"webhook","secret":"hidden',
        ' ["hidden"]',
    ],
)
def test_an_error_shows_no_link_and_no_secret_of_what_came_as_the_answer(
    serve: Serve, do: Do, status: int, body: str
) -> None:
    server = serve(lambda _, reply, count: reply.send(status, body.encode()))
    with pytest.raises(NovitoraError) as caught:
        do(server, lambda client: client.account.get())
    assert "hidden" not in "".join(traceback.format_exception(caught.type, caught.value, caught.tb, chain=True))
    if body.startswith("<html"):
        assert "Sign in to the Wi-Fi at" in str(caught.value)


def test_a_strange_answer_keeps_nobody_busy() -> None:
    began = time.monotonic()
    for one in ("?", "<", "<script", "=", "a", " "):
        quoted(one * 1_000_000)
    assert time.monotonic() - began < 1


@pytest.mark.parametrize("page", [b"<html>Sign in to the Wi-Fi of this hotel</html>", b'"Sign in to the Wi-Fi"'])
def test_a_page_that_comes_instead_of_the_answer_of_the_api_is_no_answer(serve: Serve, do: Do, page: bytes) -> None:
    server = serve(lambda _, reply, count: reply.send(200, page))
    calls: List[Callable[[Any], Any]] = [
        lambda client: client.start("convert", INPUT),
        lambda client: client.account.get(),
        lambda client: client.jobs.delete("job_1"),
    ]
    for call in calls:
        with pytest.raises(APIConnectionError, match="Sign in to the Wi-Fi"):
            do(server, call)
    assert len(server.seen) == 9


def test_an_answer_that_trickles_in_does_not_outlast_the_time_limit(serve: Serve, do: Do) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        reply.send(200, b"{", {"content-type": "application/json", "content-length": "999"})
        for _ in range(100):
            reply.handler.wfile.write(b" ")
            REAL_SLEEP(0.1)

    server = serve(answer)
    before = time.monotonic()
    with pytest.raises(APITimeoutError):
        do(server, lambda client: client.account.get(timeout=0.4, retries=False))
    assert time.monotonic() - before < 8


def test_keys_and_addresses(serve: Serve, do: Do) -> None:
    for ours in (None, "https://api.novitora.com/v1"):
        with pytest.raises(NovitoraError, match="base_url"):
            Novitora(api_key="nvt_live_self_x", base_url=ours)
    for wrong in ("", "api.example.com", "file:///etc", "https://", "https://me:hidden@a.example", "https://a:b/v1"):
        with pytest.raises(NovitoraError, match="has to be a whole address") as caught:
            Novitora(api_key="nvt_live_eu_x", base_url=wrong)
        assert "hidden" not in str(caught.value)
    assert Novitora(api_key="", base_url="http://[::1]:8080/a/v1/").base_url == "http://[::1]:8080/a"
    assert Novitora(api_key="", base_url="http://api.novitora.com/v1").base_url == "https://api.novitora.com"
    server = serve(lambda _, reply, count: reply.json(200, {}))
    address = {"base_url": f"{server.url}/gateway/"}
    do(server, lambda client: client.account.get(), api_key=lambda: "nvt_live_self_y", **address)
    assert server.seen[0].path == "/gateway/v1/account"
    assert server.seen[0].headers["authorization"] == "Bearer nvt_live_self_y"
    # As the docs write addresses. And a file with a key in it often ends with an empty line.
    do(server, lambda client: client.account.get(), api_key="nvt_live_eu_y\n", base_url=f"{server.url}/v1/")
    assert server.seen[1].path == "/v1/account"
    assert server.seen[1].headers["authorization"] == "Bearer nvt_live_eu_y"


@pytest.mark.parametrize("broken", ["nvt_live_eu_hidden\nnvt_live_eu_two", "nvt live eu hidden", "nvt_live_eu_hiddenж"])
def test_a_broken_key_is_refused_and_not_shown(serve: Serve, do: Do, broken: str) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {}))
    for given in (broken, lambda: broken):
        with pytest.raises(NovitoraError) as caught:
            do(server, lambda client: client.account.get(), api_key=given)
        assert "hidden" not in str(caught.value)
    assert server.seen == []


def test_every_slip_in_a_call_is_an_error_of_ours(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {}))
    circle: Any = {}
    circle["circle"] = circle
    slips: List[Any] = [
        ("`api_key` is a text", lambda client: client.account.get(), {"api_key": 5}),
        ("`api_key` is a text", lambda client: client.account.get(), {"api_key": lambda: b"nvt_live_eu_hidden"}),
        (r"wait\(\) takes a job", lambda client: client.wait(None), {}),
        (r"wait\(\) takes a job", lambda client: client.wait({}), {}),
        (r"download\(\) takes a job", lambda client: client.download({}), {}),
        ("has to begin with /", lambda client: client.request("GET", None), {}),
        ("cannot be sent as JSON", lambda client: client.start("convert", {**INPUT, "circle": circle}), {}),
        ("cannot be sent as JSON", lambda client: client.start("convert", {**INPUT, "set": {1}}), {}),
        ("cannot be sent as JSON", lambda client: client.start("convert", {"file": b"a", "more": [{1}]}), {}),
        ("cannot be sent as JSON", lambda client: client.start("convert", {"file": b"a", "set": {1}}), {}),
        ("The method is a text", lambda client: client.request(None, "/v1/jobs"), {}),
        ("The method is a text", lambda client: client.request("", "/v1/jobs"), {}),
    ]
    for words, work, options in slips:
        with pytest.raises(NovitoraError, match=words) as caught:
            do(server, work, **options)
        assert "hidden" not in str(caught.value)
    assert server.seen == []


def test_waits_for_a_job_of_which_only_the_id_is_known(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(200, job("succeeded")))
    assert do(server, lambda client: client.wait({"id": "job_1"}))["status"] == "succeeded"


def test_a_broken_connection_says_to_where_and_what_to_look_at(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: REAL_SLEEP(0.5))
    for url, words in {
        "http://localhost:1": r"^The connection to localhost:1 failed: .*HTTPS_PROXY",
        "http://nobody.invalid": r"^The connection to nobody\.invalid failed: .*the name",
    }.items():
        with pytest.raises(APIConnectionError, match=words):
            do(server, lambda client: client.account.get(), base_url=url, retries=False)
    with pytest.raises(APITimeoutError) as caught:
        do(server, lambda client: client.account.get(), timeout=0.04, retries=False)
    assert str(caught.value) == f"{server.url[7:]} did not answer within 0.04 seconds."


def test_says_what_calls_with_the_language_and_the_system(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {}))
    do(server, lambda client: client.account.get(), user_agent="my-plugin/1.2.0")
    language = f"{platform.python_implementation()}/{platform.python_version()}"
    assert server.seen[0].headers["user-agent"] == (
        f"my-plugin/1.2.0 novitora-python/{__version__} ({language}; {sys.platform} {platform.machine()})"
    )


@pytest.mark.parametrize("limit", [0, -1, math.nan, math.inf, "60", True])
def test_a_time_limit_that_is_none_is_refused_at_once(serve: Serve, do: Do, limit: Any) -> None:
    with pytest.raises(NovitoraError, match="timeout is a number"):
        Novitora(api_key="nvt_live_eu_x", timeout=limit)
    server = serve(lambda _, reply, count: reply.json(200, {}))
    with pytest.raises(NovitoraError, match="timeout is a number"):
        do(server, lambda client: client.account.get(timeout=limit))
    assert server.seen == []
    do(server, lambda client: client.account.get(timeout=1e12))  # more than a socket can count
    do(server, lambda client: client.account.get(timeout=None))  # the usual one


@pytest.mark.parametrize("limit", [-1, math.nan, "3", True])
def test_a_max_wait_that_is_none_is_refused_at_once(serve: Serve, do: Do, limit: Any) -> None:
    server = serve(lambda _, reply, count: reply.json(200, job("succeeded")))
    with pytest.raises(NovitoraError, match="max_wait is a number"):
        do(server, lambda client: client.run("convert", INPUT, max_wait=limit))
    assert server.seen == []
    assert do(server, lambda client: client.run("convert", INPUT, max_wait=math.inf))["status"] == "succeeded"


@pytest.mark.parametrize("options", [{"user_agent": "my\nplugin"}, {"headers": {"x-name": "Ж"}}])
def test_a_header_that_cannot_be_sent_is_a_slip_and_no_broken_connection(serve: Serve, do: Do, options: Any) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {}))
    with pytest.raises(NovitoraError) as caught:
        do(server, lambda client: client.account.get(), **options)
    assert not isinstance(caught.value, APIConnectionError)
    assert server.seen == []
