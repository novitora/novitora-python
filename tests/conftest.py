# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""A server whose answers a test writes itself, and one way to use both clients."""

from __future__ import annotations

import inspect
import json
import logging
import re
import socket
import threading
import time
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional, Protocol

import anyio
import pytest
from anyio.from_thread import start_blocking_portal

from novitora import AsyncNovitora, Novitora, NovitoraEvent
from novitora._events import Events
from novitora.otel import open_telemetry

REAL_SLEEP = time.sleep


class Seen(NamedTuple):
    method: str
    path: str
    headers: Dict[str, str]
    body: bytes
    port: int
    """Of the caller, so it is another one for each connection."""


class Reply:
    """What a test does with a request."""

    def __init__(self, handler: BaseHTTPRequestHandler) -> None:
        self.handler = handler

    def json(self, status: int, body: Any, headers: Optional[Dict[str, str]] = None) -> None:
        self.send(status, json.dumps(body).encode(), {"content-type": "application/json", **(headers or {})})

    def send(self, status: int, body: bytes = b"", headers: Optional[Dict[str, str]] = None) -> None:
        """``content-length`` can be given, to promise more than comes, or empty, to say nothing."""
        self.handler.send_response(status)
        for name, value in {"content-length": str(len(body)), **(headers or {})}.items():
            if value:
                self.handler.send_header(name, value)
        self.handler.end_headers()
        self.handler.wfile.write(body)
        self.handler.wfile.flush()

    def hang_up(self) -> None:
        self.handler.close_connection = True
        with suppress(OSError):
            self.handler.connection.shutdown(socket.SHUT_RDWR)


Answer = Callable[[Seen, Reply, int], object]


class Server:
    def __init__(self, answer: Answer) -> None:
        self.seen: List[Seen] = []
        lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def handle_one_request(self) -> None:
                try:
                    super().handle_one_request()
                except OSError:
                    self.close_connection = True  # or it would read a connection that was reset forever, on Windows

            def answer(self) -> None:
                body = self.rfile.read(int(self.headers.get("content-length", 0)))
                headers = {name.lower(): value for name, value in self.headers.items()}
                with lock:
                    one = Seen(self.command, self.path, headers, body, self.client_address[1])
                    outer.seen.append(one)
                    count = len(outer.seen)
                answer(one, Reply(self), count)

            do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = answer

            def log_message(self, format: str, *args: Any) -> None:
                pass

        class Http(ThreadingHTTPServer):
            daemon_threads = True
            request_queue_size = 200

        self.http = Http(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.http.server_address[1]}"
        threading.Thread(target=self.http.serve_forever, args=(0.02,), daemon=True).start()

    def close(self) -> None:
        self.http.shutdown()
        self.http.server_close()


Serve = Callable[[Answer], Server]


@pytest.fixture
def serve() -> Iterator[Serve]:
    servers: List[Server] = []

    def start(answer: Answer) -> Server:
        servers.append(Server(answer))
        return servers[-1]

    yield start
    for server in servers:
        server.close()


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--told", action="store_true", help="with the log on and every event told to a function that raises"
    )


def pytest_collection_modifyitems(config: pytest.Config, items: List[pytest.Item]) -> None:
    if config.getoption("--told"):
        items[:] = [one for one in items if not one.get_closest_marker("quiet")]


@pytest.fixture(autouse=True)
def everything_on(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """With ``--told`` every test has to end as it does without it. And nothing secret may come out."""
    if not request.config.getoption("--told"):
        yield
        return
    said: List[str] = []
    hand = open_telemetry()
    real = Events.__init__

    def tell(event: NovitoraEvent) -> None:
        hand(event)
        said.append(json.dumps(event))
        raise RuntimeError("raised on purpose")

    def make(self: Events, on_event: Any) -> None:
        real(self, on_event or tell)
        self.has_raised = True  # the one line about it is not what a test looks at

    class Lines(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if record.levelno == logging.DEBUG:
                said.append(record.getMessage())

    monkeypatch.setattr(Events, "__init__", make)
    lines = Lines()
    log = logging.getLogger("novitora")
    log.addHandler(lines)
    log.setLevel(logging.DEBUG)  # not by the environment, which the programs that a test starts would get as well
    yield
    log.setLevel(logging.NOTSET)
    log.removeHandler(lines)
    for line in said:
        # Only a host has a dot. A link or a file name has one as well.
        rest = re.sub(r'\bhost=\S+|"host": "[^"]+"', "", line)
        assert re.fullmatch(r'[\w {}"=/:,-]+', rest, re.ASCII), line
        assert not re.search("nvt_|whsec_", rest, re.IGNORECASE), line


class Do(Protocol):
    def __call__(self, server: Server, work: Callable[[Any], Any], **options: Any) -> Any: ...


@pytest.fixture(autouse=True)
def environment(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Whoever runs the tests may have set these. Only the live list wants them."""
    if not request.node.get_closest_marker("live"):
        monkeypatch.delenv("NOVITORA_BASE_URL", raising=False)
        monkeypatch.delenv("NOVITORA_API_KEY", raising=False)


@pytest.fixture(params=["sync", "async"])
def do(request: pytest.FixtureRequest) -> Iterator[Do]:
    """``do(server, lambda client: client.run(...))``, once with each client."""
    if request.param == "sync":

        def plain(server: Server, work: Callable[[Any], Any], **options: Any) -> Any:
            settings: Dict[str, Any] = {"api_key": "nvt_live_eu_x", "base_url": server.url, **options}
            with Novitora(**settings) as client:
                return work(client)

        yield plain
        return
    with start_blocking_portal() as portal:

        async def run(server: Server, work: Callable[[Any], Any], options: Dict[str, Any]) -> Any:
            settings: Dict[str, Any] = {"api_key": "nvt_live_eu_x", "base_url": server.url, **options}
            async with AsyncNovitora(**settings) as client:
                result = work(client)
                return await result if inspect.isawaitable(result) else result

        yield lambda server, work, **options: portal.call(run, server, work, options)


@pytest.fixture
def pauses(monkeypatch: pytest.MonkeyPatch) -> List[float]:
    """The pauses between two tries, which take a hundredth of their time here."""
    asked: List[float] = []
    real = anyio.sleep

    def sleep(seconds: float) -> None:
        asked.append(seconds)
        REAL_SLEEP(seconds / 100)

    async def sleep_async(seconds: float) -> None:
        asked.append(seconds)
        await real(seconds / 100)

    monkeypatch.setattr("novitora._runners.time.sleep", sleep)
    monkeypatch.setattr("novitora._runners.anyio.sleep", sleep_async)
    return asked


def failure(code: str, retryable: bool = False) -> Dict[str, Any]:
    docs = "https://novitora.com/docs"
    detail = {"code": code, "message": f"about {code}", "param": None, "retryable": retryable, "docs_url": docs}
    return {"error": {**detail, "request_id": "req_1"}}


def job(status: str, **more: Any) -> Dict[str, Any]:
    empty: Dict[str, Any] = {"outputs": [], "output_count": 0, "download_url": None, "data": None, "error": None}
    return {"id": "job_1", "tool": "convert", "status": status, **empty, **more}


def batch(status: str, **more: Any) -> Dict[str, Any]:
    counts = {"total": 1, "queued": 0, "running": 0, "succeeded": 1, "failed": 0, "canceled": 0}
    empty: Dict[str, Any] = {"counts": counts, "failures": [], "download_url": None}
    return {"id": "batch_1", "tool": "convert", "status": status, **empty, **more}


class Kept(NamedTuple):
    id: str
    name: str
    size: int
    part: int
    parts: Dict[int, bytes]

    def content(self) -> bytes:
        return b"".join(self.parts[number] for number in sorted(self.parts))


class Store:
    """A small API that keeps what it gets, for tests that ask what is there at the end. ``before`` sees each request
    first: True means that it has answered, or broken off the connection, itself."""

    def __init__(
        self,
        serve: Serve,
        before: Callable[[Seen, Reply], object] = lambda request, reply: False,
        results: Optional[List[Dict[str, Any]]] = None,
        **more: Any,
    ) -> None:
        self.files: Dict[str, Kept] = {}
        self.jobs: Dict[str, Dict[str, Any]] = {}
        self.starts: List[Seen] = []
        self.keys: Dict[str, str] = {}
        self.round = 0
        self.before = before
        self.results = results or [{"name": "r.pdf", "label": None}]
        self.more = more
        self.lock = threading.RLock()
        self.server = serve(self.answer)
        self.url = self.server.url

    @property
    def seen(self) -> List[Seen]:
        return self.server.seen

    def once(self, key: Optional[str], make: Callable[[], str]) -> str:
        with self.lock:
            made = self.keys.get(str(key)) or make()
            self.keys[str(key)] = made
            return made

    def keep(self, name: str, size: int, part: int) -> str:
        id = f"file_{len(self.files) + 1}"
        self.files[id] = Kept(id, name, size, part, {})
        return id

    def show(self, file: Kept) -> Dict[str, Any]:
        parts = [
            {
                "number": place + 1,
                "offset": offset,
                "size": min(file.part, file.size - offset),
                "url": f"{self.url}/up/{self.round}/{file.id}/{place + 1}",
                "received": place + 1 in file.parts,
            }
            for place, offset in enumerate(range(0, file.size, file.part))
        ]
        ready = len(parts) == len(file.parts)
        upload: Any = None if ready else {"method": "PUT", "headers": {}, "parts": parts, "expires_at": ""}
        return {"id": file.id, "name": file.name, "label": None, "url": None, "upload": upload}

    def start(self) -> str:
        number = len(self.jobs) + 1
        id = f"job_{number}"
        outputs = [{"id": f"file_{number}out{place}", **one} for place, one in enumerate(self.results)]
        facts = {"outputs": outputs, "output_count": len(outputs), "download_url": f"{self.url}/d/r", "warnings": []}
        self.jobs[id] = {**job("succeeded", **facts), "input_count": 1, "inputs": [], **self.more, "id": id}
        return id

    def answer(self, request: Seen, reply: Reply, count: int) -> None:
        if self.before(request, reply):
            return
        path = request.path.partition("?")[0]
        key = request.headers.get("idempotency-key")
        _, _, kind, id, *rest = [*path.split("/"), "", "", ""]
        if path.startswith("/up/"):
            _, _, _, file, number = path.split("/")
            self.files[file].parts[int(number)] = request.body
            return reply.send(200)
        if path.startswith("/d/"):
            return reply.send(200, b"the result", {"etag": '"a"'})
        if path == "/v1/files/start-upload":
            asked = json.loads(request.body)
            size = asked["size"]
            self.round += 1
            made = self.once(key, lambda: self.keep(asked["name"], size, asked.get("part_size") or size))
            return reply.json(201, self.show(self.files[made]))
        if path == "/v1/files":
            made = self.once(key, lambda: self.keep("small", len(request.body), len(request.body)))
            self.files[made].parts[1] = request.body
            return reply.json(201, self.show(self.files[made]))
        if path.startswith("/v1/tools/"):
            self.starts.append(request)
            return reply.json(201, self.jobs[self.once(key, self.start)])
        here = self.jobs.get(id) if kind == "jobs" else self.files.get(id) and self.show(self.files[id])
        if request.method == "DELETE":
            (self.jobs if kind == "jobs" else self.files).pop(id, None)
            return reply.send(204)
        if rest[0] == "outputs" and here:
            return reply.json(200, {"data": here["outputs"], "next_cursor": None})
        return reply.json(200, here) if here else reply.json(404, failure("not_found"))
