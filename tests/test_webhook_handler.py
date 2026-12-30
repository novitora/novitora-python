# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import inspect
import json
import logging
import re
import socket
import threading
import time
import traceback
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any, Callable, Dict, Generator, Iterator, List, Mapping, Tuple

import anyio
import pytest
import uvicorn
from werkzeug.serving import make_server

from novitora import (
    NovitoraError,
    WebhookAnswer,
    _webhook_handler,
    handle_webhook,
    handle_webhook_async,
    verify_webhook,
)

SECRET, OLD, WRONG = (
    f"whsec_{base64.b64encode(text.encode()).decode()}" for text in ("a secret of one webhook", "the old one", "wrong")
)
Call = Tuple[bytes, Dict[str, str]]


def event(type: str = "job.succeeded", reference: str = "") -> Dict[str, Any]:
    id = uuid.uuid4().hex
    data = {"id": f"job_{id}", "reference": reference, "download_url": reference or "https://novitora.com/r", "x": "ж"}
    return {"id": f"evt_{id}", "type": type, "timestamp": "2026-12-21T10:00:04Z", "data": data}


def signed(given: Mapping[str, Any], by: str = SECRET, age: int = 0) -> Call:
    body, at = json.dumps(given, ensure_ascii=False).encode(), int(time.time()) - age
    value = hmac.new(base64.b64decode(by[6:]), f"{given['id']}.{at}.".encode() + body, hashlib.sha256).digest()
    signature = f"v1,{base64.b64encode(value).decode()}"
    return body, {"webhook-id": given["id"], "webhook-timestamp": str(at), "webhook-signature": signature}


@pytest.fixture(autouse=True)
def secret_in_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NOVITORA_WEBHOOK_SECRET", f"{SECRET}, {OLD},")


class Work:
    """Stands for ``print`` in the programs of the README, so it sees what their functions do."""

    def __init__(self) -> None:
        self.ran: List[str] = []

    def __call__(self, job: str, url: str) -> None:
        self.ran.append(job)
        if url == "slow":
            time.sleep(0.5)
        if url == "fails once" and self.ran.count(job) == 1:
            raise RuntimeError("the first time goes wrong")


README = (Path(__file__).parent.parent / "README.md").read_text(encoding="utf-8")


def program(framework: str, **names: Any) -> Dict[str, Any]:
    found = [code for code in re.findall(r"^```python\n(.*?)^```", README, re.M | re.S) if f"from {framework}" in code]
    assert len(found) == 1
    exec(found[0], names)  # noqa: S102
    return names


@contextmanager
def wsgi(app: Any) -> Generator[str, None, None]:
    server = make_server("127.0.0.1", 0, app, threaded=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/novitora"
    finally:
        server.shutdown()


@contextmanager
def asgi(app: Any) -> Generator[str, None, None]:
    with socket.create_server(("127.0.0.1", 0)) as door:
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", lifespan="off"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [door]}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{door.getsockname()[1]}/novitora"
        finally:
            server.should_exit = True
            thread.join(10)


def django_app(view: Any, server: str) -> Any:
    from django.conf import settings
    from django.core.handlers.asgi import ASGIHandler
    from django.core.handlers.wsgi import WSGIHandler
    from django.urls import path

    if not settings.configured:
        settings.configure(ALLOWED_HOSTS=["*"], SECRET_KEY="for the tests", MIDDLEWARE=[])
        import django

        django.setup()

    settings.ROOT_URLCONF = (path("novitora", view),)
    return WSGIHandler() if server == "wsgi" else ASGIHandler()


@pytest.fixture(params=["flask", "django", "django with async", "fastapi"])
def address(request: pytest.FixtureRequest, work: Work) -> Iterator[str]:
    if request.param == "flask":
        serving = wsgi(program("flask", __name__="hooks", print=work)["app"])
    elif request.param == "fastapi":
        serving = asgi(program("fastapi", __name__="hooks", print=work)["app"])
    elif request.param == "django":
        serving = wsgi(django_app(program("django", __name__="hooks", print=work)["novitora_webhook"], "wsgi"))
    else:

        async def finished(job: Dict[str, Any]) -> None:
            await anyio.to_thread.run_sync(work, job["id"], job["download_url"])

        async def view(request: Any) -> Any:
            from django.http import HttpResponse

            answer = await handle_webhook_async(request.body, request.headers, {"job.succeeded": finished})
            return HttpResponse(answer.text.encode(), status=answer.status)

        view.csrf_exempt = True  # type: ignore[attr-defined]
        serving = asgi(django_app(view, "asgi"))
    with serving as url:
        yield url


@pytest.fixture
def work() -> Work:
    return Work()


def post(url: str, call: Call) -> int:
    request = urllib.request.Request(url, call[0], {"content-type": "application/json", **call[1]})  # noqa: S310
    try:
        with urllib.request.urlopen(request, timeout=20) as answer:  # noqa: S310
            return answer.status
    except urllib.error.HTTPError as error:
        return error.code


def test_in_each_framework(address: str, work: Work) -> None:
    def expect(given: Dict[str, Any], call: Call, status: int, times: int) -> None:
        assert (post(address, call), work.ran.count(given["data"]["id"])) == (status, times)

    right = event()
    expect(right, signed(right), 200, 1)
    expect(right, signed(right), 200, 1)
    for by, age, status in ((OLD, 0, 200), (SECRET, 310, 400), (WRONG, 0, 400)):
        given = event()
        expect(given, signed(given, by, age), status, int(status == 200))
    changed = event()
    body, headers = signed(changed)
    expect(changed, (body.replace("ж".encode(), "з".encode()), headers), 400, 0)
    unknown = event("job.thought_about")
    expect(unknown, signed(unknown), 200, 0)
    fails = event(reference="fails once")
    for status, times in ((500, 1), (200, 2), (200, 2)):
        expect(fails, signed(fails), status, times)
    slow = event(reference="slow")
    with ThreadPoolExecutor(2) as pool:
        answers = sorted(pool.map(partial(post, address), [signed(slow), signed(slow)]))
    assert (answers, work.ran.count(slow["data"]["id"])) == ([200, 409], 1)


def headers_of(framework: str, given: Mapping[str, str]) -> Any:
    """What the framework itself gives a view: going through them differs."""
    environ = {f"HTTP_{name.upper().replace('-', '_')}": value for name, value in given.items()}
    if "HTTP_CONTENT_LENGTH" in environ:
        environ["CONTENT_LENGTH"] = environ.pop("HTTP_CONTENT_LENGTH")
    if framework == "flask":
        from werkzeug.datastructures import EnvironHeaders

        return EnvironHeaders(environ)
    if framework == "django":
        from django.http.request import HttpHeaders

        return HttpHeaders(environ)
    if framework == "fastapi":
        from starlette.datastructures import Headers

        return Headers(dict(given))
    return dict(given)


@pytest.mark.parametrize(
    ("framework", "advice"),
    [
        ("flask", "request.get_data()"),
        ("django", "request.body"),
        ("fastapi", "await request.body()"),
        ("none", "as text or bytes"),
    ],
)
def test_a_body_that_was_read_before(framework: str, advice: str, caplog: pytest.LogCaptureFixture) -> None:
    body, given = signed(event())
    headers = headers_of(framework, {**given, "content-length": str(len(body))})
    parsed: Any = {"id": "evt_1"}
    for left in (parsed, b""):
        caplog.clear()
        assert handle_webhook(left, headers, {}).status == 500
        assert len(caplog.messages) == 1
        assert advice in caplog.messages[0]
    # In pieces, nobody can tell whether there was a body: it is no mistake of this server for sure.
    pieces = {**given, "transfer-encoding": "chunked"}
    caplog.clear()
    assert handle_webhook(b"", headers_of(framework, pieces), {}).status == 400
    assert "read it before" in caplog.text
    # Nobody read anything here: whoever sent it had nothing to say.
    for false in ({}, {**given, "content-length": "0"}, {**given, "content-length": "00"}):
        assert handle_webhook(b"", headers_of(framework, false), {}).status == 400


@pytest.fixture(params=["plain", "async"])
def handle(request: pytest.FixtureRequest) -> Callable[..., WebhookAnswer]:
    if request.param == "plain":
        return handle_webhook

    def run(*arguments: Any, **options: Any) -> WebhookAnswer:
        return anyio.run(partial(handle_webhook_async, *arguments, **options))

    return run


class Shared:
    def __init__(self, broken: str = "") -> None:
        self.kept: Dict[str, Tuple[str, int]] = {}
        self.broken = broken

    def check(self, name: str) -> None:
        if name == self.broken:
            raise ConnectionError("Redis is away")

    def take(self, id: str, seconds: int) -> str:
        self.check("take")
        if id in self.kept:
            return self.kept[id][0]
        self.kept[id] = ("running", seconds)
        return "new"

    def done(self, id: str, seconds: int) -> None:
        self.check("done")
        self.kept[id] = ("done", seconds)

    def free(self, id: str) -> None:
        self.check("free")
        del self.kept[id]


@pytest.mark.parametrize(
    ("broken", "statuses", "ran", "kept"),
    [
        ("", [500, 200, 200], 2, [("done", 30 * 24 * 3600)]),
        ("take", [500, 500, 500], 0, []),
        ("free", [500, 409, 409], 1, [("running", 600)]),
        ("done", [500, 200, 409], 2, [("running", 600)]),
    ],
)
def test_a_store(
    handle: Callable[..., WebhookAnswer],
    broken: str,
    statuses: List[int],
    ran: int,
    kept: List[Tuple[str, int]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    work, store, given = Work(), Shared(broken), event(reference="fails once")
    handlers = {"job.succeeded": lambda job: work(job["id"], job["reference"])}  # pyright: ignore
    assert [handle(*signed(given), handlers, store=store).status for _ in range(3)] == statuses
    assert (len(work.ran), list(store.kept.values())) == (ran, kept)
    assert any("Redis is away" in line for line in caplog.messages) == bool(broken)


async def test_a_store_that_is_away_does_not_hide_a_stop() -> None:
    with anyio.CancelScope() as scope:

        async def finished(job: Any) -> None:
            scope.cancel()

        await handle_webhook_async(*signed(event()), {"job.succeeded": finished}, store=SlowlyAway())
    assert scope.cancelled_caught


class SlowlyAway(Shared):
    async def done(self, id: str, seconds: int) -> None:  # type: ignore[override]
        await anyio.sleep(0.01)
        raise ConnectionError("Redis is away")


async def test_a_plain_function_that_was_done_when_the_call_stopped_is_done() -> None:
    store = Shared()

    def slow(job: Any) -> None:
        time.sleep(0.1)

    with anyio.move_on_after(0.02):
        await handle_webhook_async(*signed(event()), {"job.succeeded": slow}, store=store)
    assert [state for state, _ in store.kept.values()] == ["done"]
    # Asyncio's own stop does not wait for the thread.
    for function, kept in ((slow, ["done"]), (slow_and_fails, [])):
        store = Shared()
        with pytest.raises(asyncio.TimeoutError):
            work = handle_webhook_async(*signed(event()), {"job.succeeded": function}, store=store)
            await asyncio.wait_for(work, 0.03)
        assert [state for state, _ in store.kept.values()] == kept


def slow_and_fails(job: Any) -> None:
    time.sleep(0.1)
    raise RuntimeError


def test_a_store_with_async_needs_the_other_one(caplog: pytest.LogCaptureFixture) -> None:
    class Async(Shared):
        async def take(self, id: str, seconds: int) -> str:  # type: ignore[override]
            return "new"

    assert handle_webhook(*signed(event()), {"job.succeeded": print}, store=Async()).status == 500
    assert "handle_webhook_async" in caplog.text


def test_an_error_that_counts_as_false_is_one(
    handle: Callable[..., WebhookAnswer], caplog: pytest.LogCaptureFixture
) -> None:
    class Empty(Exception):
        def __bool__(self) -> bool:
            return False

    def fail(job: Any) -> None:
        raise Empty("no such column")

    assert handle(*signed(event()), {"job.succeeded": fail}).status == 500
    assert "no such column" in caplog.text


def test_public_keys_need_no_secret_also_when_it_is_an_empty_text() -> None:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    key = Ed25519PrivateKey.generate()
    public = f"whpk_{base64.b64encode(key.public_key().public_bytes_raw()).decode()}"
    body, headers = signed(event())
    text = f"we_1.{headers['webhook-id']}.{headers['webhook-timestamp']}.".encode() + body
    headers["webhook-signature"] = f"v2a,{base64.b64encode(key.sign(hashlib.sha256(text).digest())).decode()}"
    for none in (None, ""):
        assert handle_webhook(body, headers, {}, secret=none, public_keys=public, endpoint_id="we_1").status == 200


def test_the_memory_tells_two_addresses_apart(handle: Callable[..., WebhookAnswer]) -> None:
    ran: List[str] = []

    def view(name: str) -> Dict[str, Any]:
        def save(job: Any) -> None:
            ran.append(name)

        def tell(job: Any) -> None:
            ran.append(name)

        return {"job.succeeded": save if name == "save" else tell}

    given = event()
    # Made anew for each call, as a view does.
    assert {handle(*signed(given), view(name)).status for name in ("save", "tell", "save", "tell")} == {200}
    assert ran == ["save", "tell"]


def test_the_memory_knows_an_address_by_its_secret(handle: Callable[..., WebhookAnswer]) -> None:
    ran: List[str] = []

    def save(name: str, job: Any) -> None:
        ran.append(name)

    def make(name: str) -> Callable[[Any], None]:
        return lambda job: save(name, job)

    class Service:
        def __init__(self, name: str) -> None:
            self.name = name

        def save(self, job: Any) -> None:
            save(self.name, job)

        def __call__(self, job: Any) -> None:
            save(self.name, job)

    # One maker for two addresses, and all of it made anew for each call, as a view does.
    for again in (make, lambda name: partial(save, name), lambda name: Service(name).save, Service):  # pyright: ignore
        ran.clear()
        given = event()
        for _ in range(2):
            for name, secret in (("a", SECRET), ("b", OLD)):
                answer = handle(*signed(given, by=secret), {"job.succeeded": again(name)}, secret=secret)
                assert answer.status == 200
        assert ran == ["a", "b"]


def test_the_memory_gives_back_what_never_ended_and_stays_small(monkeypatch: pytest.MonkeyPatch) -> None:
    memory, clock = _webhook_handler.Memory(), [1000.0]
    monkeypatch.setattr("novitora._webhook_handler.time.monotonic", lambda: clock[0])
    assert [memory.take("a", 600), memory.take("a", 600)] == ["new", "running"]
    clock[0] += 600
    assert memory.take("a", 600) == "new"
    monkeypatch.setattr(_webhook_handler, "MOST_EVENTS", 3)
    for id in "bcdef":
        memory.take(id, 600)
        memory.done(id, 600)
    assert list(memory.events) == ["a", "e", "f"]
    # What was taken and never ended goes too, and never the one that has just been done.
    clock[0] += 600
    for id in "xyz":
        memory.take(id, 600)
    clock[0] += 600
    memory.take("new", 600)
    memory.done("new", 600)
    assert memory.take("new", 600) == "done"
    assert len(memory.events) <= 3
    # Who comes too late to give it back does not make undone what is done.
    memory.free("new")
    assert memory.take("new", 600) == "done"


async def test_a_call_that_is_stopped_gives_the_event_back() -> None:
    class Slow(Shared):
        """Like one at the other end of a network."""

        async def take(self, id: str, seconds: int) -> str:  # type: ignore[override]
            return super().take(id, seconds)

        async def done(self, id: str, seconds: int) -> None:  # type: ignore[override]
            await anyio.sleep(0.05)
            super().done(id, seconds)

        async def free(self, id: str) -> None:  # type: ignore[override]
            await anyio.sleep(0.05)
            super().free(id)

    store = Slow()
    with anyio.move_on_after(0.05) as scope:
        await handle_webhook_async(*signed(event()), {"job.succeeded": lambda _: anyio.sleep(5)}, store=store)
    assert (scope.cancelled_caught, store.kept) == (True, {})
    with anyio.CancelScope() as scope:

        async def finished(job: Any) -> None:
            scope.cancel()

        # Stopped when the work was done: another try would do it twice.
        await handle_webhook_async(*signed(event()), {"job.succeeded": finished}, store=store)
    assert [state for state, _ in store.kept.values()] == ["done"]


def variables_of(error: BaseException | None) -> str:
    """What a program that watches for errors would send away with this one."""
    found: List[str] = []
    while error:
        for frame, _ in traceback.walk_tb(error.__traceback__):
            if frame.f_code.co_filename != __file__:
                found += [f"{name} = {value!r}" for name, value in frame.f_locals.items()]
        error = error.__cause__ or error.__context__
    return "\n".join(found)


def test_no_error_shows_the_secret(handle: Callable[..., WebhookAnswer], caplog: pytest.LogCaptureFixture) -> None:
    def fail(job: Any) -> None:
        raise RuntimeError("no")

    handle(*signed(event()), {"job.succeeded": fail}, secret=SECRET)
    handle(*signed(event()), {"job.succeeded": fail})
    assert len(caplog.records) == 2
    for record in caplog.records:
        assert record.exc_info
        assert "fail" in "".join(traceback.format_exception(*record.exc_info))
        assert SECRET not in variables_of(record.exc_info[1])


async def test_a_stop_shows_no_secret_either() -> None:
    def interrupted(job: Any) -> None:
        raise KeyboardInterrupt

    async def stopped(job: Any) -> None:
        raise asyncio.CancelledError

    with pytest.raises(KeyboardInterrupt) as first:
        handle_webhook(*signed(event()), {"job.succeeded": interrupted}, secret=SECRET)
    with pytest.raises(asyncio.CancelledError) as second:
        await handle_webhook_async(*signed(event()), {"job.succeeded": stopped}, secret=SECRET)
    for error in (first.value, second.value):
        assert SECRET not in variables_of(error)


def test_an_old_secret_that_is_missing_does_no_harm(handle: Callable[..., WebhookAnswer]) -> None:
    given = [SECRET, None]  # as os.environ.get() gives it when the change is over
    assert handle(*signed(event()), {}, secret=given).status == 200
    assert handle(*signed(event()), {}, secret=[None, None]).status == 500


@pytest.mark.parametrize("wrong", ["secret", "headers", "body"])
def test_a_wrong_type_is_a_line_in_the_log_and_shows_no_secret(
    wrong: str, handle: Callable[..., WebhookAnswer], caplog: pytest.LogCaptureFixture
) -> None:
    body, headers = signed(event())
    given: Dict[str, Any] = {"secret": SECRET, "headers": headers, "body": body}
    given[wrong] = SECRET.encode() if wrong == "secret" else None
    assert handle(**given, handlers={}).status == 500
    assert len(caplog.messages) == 1
    assert SECRET not in caplog.text
    if wrong != "body":
        with pytest.raises(Exception) as found:
            verify_webhook(**given)
        assert SECRET not in variables_of(found.value)


def test_what_is_refused_shows_no_link() -> None:
    body, headers = signed(event(reference="https://novitora.com/r/secret-link"), age=600)
    with pytest.raises(NovitoraError) as found:
        verify_webhook(body, headers, secret=SECRET)
    assert "secret-link" not in variables_of(found.value)


def test_the_memory_holds_no_secret() -> None:
    assert handle_webhook(*signed(event()), {"job.succeeded": lambda job: None}).status == 200
    assert _webhook_handler.memory.events
    assert SECRET not in repr(_webhook_handler.memory.events)


def test_what_went_wrong_stands_in_the_log_alone(
    handle: Callable[..., WebhookAnswer], caplog: pytest.LogCaptureFixture
) -> None:
    def fail(job: Any) -> None:
        raise RuntimeError("invoice is None")

    given = event()
    answer = handle(*signed(given), {"job.succeeded": fail})
    assert answer == ("The work on this event failed.", 500)
    (line,) = caplog.records
    assert line.levelno == logging.ERROR
    assert given["id"] in line.getMessage()
    assert line.exc_info and "invoice is None" in str(line.exc_info[1])


@pytest.mark.parametrize(
    ("in_env", "options", "handlers"),
    [
        ("", {}, {}),
        ("", {"secret": "abc"}, {}),
        (SECRET, {"secret": ""}, {}),
        (SECRET, {"public_keys": ["whpk_x"]}, {}),
        (SECRET, {"secret": " , "}, {}),
        (SECRET, {}, {"job.failed": "x"}),
    ],
)
def test_a_mistake_in_the_setup(
    handle: Callable[..., WebhookAnswer],
    in_env: str,
    options: Dict[str, Any],
    handlers: Dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("NOVITORA_WEBHOOK_SECRET", in_env)
    assert (handle(*signed(event()), handlers, **options).status, len(caplog.records)) == (500, 1)


def test_a_slip_in_a_name_is_said_once(caplog: pytest.LogCaptureFixture) -> None:
    for _ in range(2):
        assert handle_webhook(*signed(event()), {"job.suceeded": print}).status == 200
    assert [line for line in caplog.messages if "job.suceeded" in line] == caplog.messages[:1]


def test_a_function_with_async_needs_the_other_one(caplog: pytest.LogCaptureFixture) -> None:
    async def save(job: Any) -> None: ...

    def hidden(job: Any) -> Any:
        return save(job)

    functions: List[Callable[[Any], Any]] = [save, partial(save), hidden]
    for function in functions:
        caplog.clear()
        assert handle_webhook(*signed(event()), {"job.succeeded": function}).status == 500
        assert "handle_webhook_async" in caplog.text


def test_public_keys_and_the_two_signatures_agree() -> None:
    plain, other = (inspect.signature(one).parameters for one in (handle_webhook, handle_webhook_async))
    assert list(plain) == list(other)
    assert issubclass(_webhook_handler.StoreFailed, NovitoraError)
