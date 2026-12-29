# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""A server whose answers a test writes itself, and one way to use both clients."""

from __future__ import annotations

import inspect
import json
import socket
import threading
import time
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional, Protocol

import anyio
import pytest
from anyio.from_thread import start_blocking_portal

from novitora import AsyncNovitora, Novitora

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
