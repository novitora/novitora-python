# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""What programs in Python do with a client: fork, run several event loops, send errors to other processes, log."""

from __future__ import annotations

import asyncio
import copy
import io
import logging
import os
import pickle
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
from contextlib import suppress
from pathlib import Path
from typing import Any, Callable, Iterator, List, Optional, Tuple, Type, Union

import httpx2
import pytest
from conftest import REAL_SLEEP, Do, Reply, Seen, Serve, failure, job

from novitora import (
    APIConnectionError,
    AsyncNovitora,
    JobFailedError,
    Novitora,
    NovitoraError,
    PaymentRequiredError,
    from_path,
)
from novitora._runners import plainly
from novitora._steps import Broken, Late

KEY = "nvt_live_eu_hidden"


def program(text: str, *values: str) -> subprocess.Popen[str]:
    # A script that starts the tests in the background switches Ctrl-C off for all that they start.
    heard = "import signal; signal.signal(signal.SIGINT, signal.default_int_handler)"
    command = [sys.executable, "-c", f"{heard}\n{text}", *values]
    # macOS ends a forked process that asks the system for its proxies, whatever program it is. With this nobody asks.
    env = {**os.environ, "NO_PROXY": "127.0.0.1"}
    return subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)  # noqa: S603


@pytest.mark.skipif(not hasattr(os, "fork"), reason="this system has no fork")
def test_a_forked_process_opens_connections_of_its_own(serve: Serve) -> None:
    server = serve(lambda request, reply, count: reply.json(200, {"path": request.path}))
    done = program(
        """
import os, sys
from novitora import Novitora
client = Novitora(api_key="nvt_live_eu_x", base_url=sys.argv[1])
client.account.get()
child = os.fork()
if child:
    assert os.waitpid(child, 0)[1] == 0
for i in range(3):
    client.jobs.get("job_parent" if child else "job_child")
assert list(client._client.homes) == [os.getpid()]
if child:
    print("ok")
""",
        server.url,
    ).communicate(timeout=20)
    assert done[0].strip() == "ok", done[1]
    ports = {name: {one.port for one in server.seen if name in one.path} for name in ("child", "parent")}
    assert len(ports["child"]) == len(ports["parent"]) == 1
    assert ports["child"] != ports["parent"]


def never_done(serve: Serve) -> str:
    """A server that takes the parts of a big upload and never says that it has them. Small files are fine."""

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "PUT":
            REAL_SLEEP(60)
        parts = [{"number": i, "offset": i, "size": 1, "url": f"{server.url}/{i}", "received": False} for i in range(9)]
        is_big = request.path == "/v1/files/start-upload"
        reply.json(200, {"id": "file_1", "upload": {"headers": {}, "parts": parts} if is_big else None})

    server = serve(answer)
    return server.url


@pytest.mark.skipif(not hasattr(os, "fork"), reason="this system has no fork")
def test_a_forked_process_does_not_wait_for_the_uploads_of_the_other(serve: Serve) -> None:
    done = program(
        """
import os, sys, threading, time
from novitora import Novitora
client = Novitora(api_key="nvt_live_eu_x", base_url=sys.argv[1])
threading.Thread(target=client.files.upload, args=[bytes(21 << 20)], daemon=True).start()
while client._client.open().gate.came < 4:
    time.sleep(0.01)
child = os.fork()
if child:
    assert os.waitpid(child, 0)[1] == 0
    print("ok")
else:
    client.files.upload(b"small")
    os._exit(0)
""",
        never_done(serve),
    ).communicate(timeout=30)
    assert done[0].strip() == "ok", done[1]


def test_after_ctrl_c_a_program_can_go_on_at_once(serve: Serve) -> None:
    done = program(
        """
import _thread, sys, threading, time
from novitora import Novitora
client = Novitora(api_key="nvt_live_eu_x", base_url=sys.argv[1])
def stop():
    while client._client.open().gate.came < 4:
        time.sleep(0.01)
    _thread.interrupt_main()
threading.Thread(target=stop, daemon=True).start()
try:
    client.files.upload(bytes(21 << 20))
except KeyboardInterrupt:
    print(client.files.upload(b"small")["id"])
""",
        never_done(serve),
    ).communicate(timeout=30)
    assert done[0].strip() == "file_1", done[1]


def test_one_async_client_works_in_several_event_loops(serve: Serve) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {"count": count}))
    client = AsyncNovitora(api_key="nvt_live_eu_x", base_url=server.url)

    async def twice() -> List[Any]:
        return [await client.account.get(), await client.account.get()]

    assert [asyncio.run(twice()) for _ in range(3)] == [[{"count": n}, {"count": n + 1}] for n in (1, 3, 5)]
    # One connection for each loop, and what belonged to a loop that has ended is let go.
    assert len({one.port for one in server.seen}) == 3
    assert len(client._client.homes) == 1


def test_as_many_jobs_can_wait_at_the_same_time_as_the_caller_likes(serve: Serve) -> None:
    everybody = threading.Barrier(150)

    def answer(_: Seen, reply: Reply, count: int) -> None:
        everybody.wait(30)
        reply.json(200, job("succeeded"))

    server = serve(answer)

    async def main() -> List[Any]:
        async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=server.url, retries=False) as client:
            return await asyncio.gather(*[client.wait("job_1") for _ in range(150)])

    assert len(asyncio.run(main())) == 150


def test_a_client_that_was_closed_opens_again(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {"count": count}))

    def work(client: Any) -> Any:
        if isinstance(client, Novitora):
            client.close()
            return client.account.get()

        async def later() -> Any:
            await client.close()
            return await client.account.get()

        return later()

    assert do(server, work) == {"count": 1}


def test_a_client_that_nobody_closed_leaves_no_open_connection(serve: Serve) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {}))
    text = "import sys, novitora; novitora.Novitora(api_key='x', base_url=sys.argv[1]).account.get(); print('ok')"
    command = [sys.executable, "-W", "always", "-c", text, server.url]
    done = subprocess.run(command, capture_output=True, text=True, timeout=20)  # noqa: S603
    assert (done.stdout.strip(), done.stderr) == ("ok", "")


class Cut(io.BytesIO):
    """A file that became shorter since its size was taken."""

    def read(self, size: Optional[int] = -1) -> bytes:
        return b""


def failing(serve: Serve) -> Iterator[NovitoraError]:
    unpaid = failure("insufficient_credits")
    cases: List[Tuple[Union[bytes, Cut], Callable[[Reply], None]]] = [
        (b"pdf", lambda reply: reply.json(402, unpaid)),
        (b"pdf", lambda reply: reply.json(200, job("failed", error=failure("password_required")["error"]))),
        (b"pdf", lambda reply: reply.hang_up()),
        (b"pdf", lambda reply: reply.send(200, b"<html>")),
        (Cut(b"pdf"), lambda reply: None),
    ]
    for file, answer in cases:
        server = serve(lambda _, reply, count, answer=answer: answer(reply))
        # Through a proxy the library has more variables with the headers in them.
        client = Novitora(api_key=KEY, base_url="http://api.test", proxy=server.url, retries=False)
        with pytest.raises(NovitoraError) as caught:
            client.run("protect-pdf", {"file": file, "open_password": "never-log-this"})
        yield caught.value


def test_errors_can_be_copied_and_sent_to_another_process(serve: Serve) -> None:
    kinds = [PaymentRequiredError, JobFailedError, APIConnectionError, APIConnectionError, NovitoraError]
    for error, kind in zip(failing(serve), kinds, strict=True):
        for other in (pickle.loads(pickle.dumps(error)), copy.copy(error)):  # noqa: S301
            assert type(other) is kind
            assert (other.message, vars(other)) == (str(error), vars(error))


def test_an_error_about_a_file_can_be_sent_to_another_process_too(tmp_path: Path) -> None:
    with Novitora(api_key=KEY) as client, pytest.raises(FileNotFoundError) as caught:
        client.run("convert", {"file": from_path(tmp_path / "none"), "to": "pdf"})
    for other in (pickle.loads(pickle.dumps(caught.value)), copy.copy(caught.value)):  # noqa: S301
        assert type(other) is type(caught.value)
        assert (str(other), vars(other)) == (str(caught.value), vars(caught.value))
        assert (other.errno, other.filename) == (caught.value.errno, caught.value.filename)


def all_that_led_to(error: BaseException) -> List[BaseException]:
    """The error itself comes first."""
    found = [error]
    for one in found:  # grows on the way
        found += [other for other in {one.__cause__, one.__context__} if other and other not in found]
    return found


def names_in(error: BaseException) -> List[str]:
    return [one.name for one in traceback.extract_tb(error.__traceback__)]


def variables(last: BaseException) -> Iterator[str]:
    """What a program sees that logs the variables of an error, as many do, or the request that did not work."""
    for error in all_that_led_to(last):
        if isinstance(error, httpx2.RequestError):
            with suppress(RuntimeError):  # a few have none
                yield f"request = {dict(error.request.headers)} {error.request.read()!r} to {error.request.url}"
        for frame, _ in traceback.walk_tb(error.__traceback__):
            if Path(__file__).parent != Path(frame.f_code.co_filename).parent:
                yield from (f"{name} = {value!r}" for name, value in frame.f_locals.items())


def test_the_key_and_the_input_are_in_no_variable_of_an_error(serve: Serve) -> None:
    async def stopped() -> None:
        server = serve(lambda _, reply, count: REAL_SLEEP(1))
        async with AsyncNovitora(api_key=KEY, base_url="http://api.test", proxy=server.url) as client:
            await asyncio.wait_for(client.run("protect-pdf", {"open_password": "never-log-this"}), 0.3)

    with pytest.raises(asyncio.TimeoutError) as caught:
        asyncio.run(stopped())
    requests = 0
    for error in [*failing(serve), caught.value]:
        for one in variables(error):
            requests += one.startswith("request = ") and "http://api.test/v1/tools/protect-pdf" in one
            assert KEY not in one
            assert "never-log-this" not in one or one.startswith("input = ")
    assert requests == 1


BROKE = httpx2.WriteError("broke", request=httpx2.Request("POST", "http://api.test"))


@pytest.mark.parametrize("problem", [KeyboardInterrupt(), OSError("reset"), Late("late"), BROKE])
def test_nothing_stays_of_the_way_that_an_error_came(problem: BaseException) -> None:
    def write(data: bytes) -> None:
        """Python's own ``ssl.py`` has the headers and the input in such a variable."""
        try:
            raise ConnectionResetError("cause")
        except OSError as error:
            cause = error
        try:
            raise ValueError("context")
        except ValueError:
            raise problem from cause

    with pytest.raises((KeyboardInterrupt, OSError, Broken)) as caught, plainly():
        write(b"never-log-this")
    errors = all_that_led_to(caught.value)
    assert {"cause", "context"} < {str(error) for error in errors}
    assert not any("write" in names_in(error) for error in errors)


@pytest.mark.parametrize("kind", [ValueError, httpx2.ReadError])
def test_an_error_in_a_file_of_the_caller_stays_as_it_is(serve: Serve, do: Do, kind: Type[Exception]) -> None:
    reads: List[int] = []

    class Remote(io.BytesIO):
        def read(self, size: Optional[int] = -1) -> bytes:
            reads.append(1)
            try:
                return self.fetch()
            except OSError as error:
                raise kind("my storage broke") from error

        def fetch(self) -> bytes:
            raise OSError("reset")

    server = serve(lambda _, reply, count: None)
    with pytest.raises(kind, match="my storage broke") as caught:
        do(server, lambda client: client.run("convert", {"file": Remote(b"pdf"), "to": "pdf"}))
    assert len(reads) == 1  # no broken connection of ours, so nothing is sent again
    storage, reset = all_that_led_to(caught.value)
    assert (names_in(storage)[-1], names_in(reset)) == ("read", ["read", "fetch"])
    if isinstance(storage, httpx2.RequestError):
        assert "authorization" not in storage.request.headers  # the library hangs our request on it


def test_an_error_that_the_caller_was_busy_with_stays_as_it_is(serve: Serve, do: Do) -> None:
    def ask_while_busy() -> None:
        try:
            raise KeyError("mine")
        except KeyError:
            server = serve(lambda _, reply, count: reply.hang_up())
            do(server, lambda client: client.account.get(retries=False))

    with pytest.raises(APIConnectionError) as caught:
        ask_while_busy()
    assert [names_in(one) for one in all_that_led_to(caught.value) if "mine" in str(one)] == [["ask_while_busy"]]


def test_the_log_shows_no_link_to_a_result(serve: Serve, do: Do, caplog: pytest.LogCaptureFixture) -> None:
    server = serve(lambda _, reply, count: reply.send(200, b"bytes"))
    done = job("succeeded", output_count=1, download_url=f"{server.url}/d/r.pdf?signature=hidden")
    with caplog.at_level(logging.DEBUG):
        do(server, lambda client: client.download(done))
    assert server.seen[0].path == "/d/r.pdf?signature=hidden"
    assert "hidden" not in caplog.text


@pytest.mark.parametrize("address", ["http://[::1]:1", "http://[zz]:1", "http://a..b:1"])
def test_an_address_that_leads_nowhere_is_a_broken_connection_like_any_other(
    serve: Serve, do: Do, address: str
) -> None:
    server = serve(lambda _, reply, count: None)
    with pytest.raises(APIConnectionError):
        do(server, lambda client: client.tools.get("convert"), base_url=address, retries=False)


def test_an_answer_that_cannot_be_unpacked_is_a_broken_connection_too(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.send(200, b"{}", {"content-encoding": ", ".join(["gzip"] * 6)}))
    with pytest.raises(APIConnectionError) as caught:
        do(server, lambda client: client.account.get(retries=False))
    assert not any("nvt_live_eu_x" in one for one in variables(caught.value))


def test_a_proxy_that_cannot_be_used_is_said_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    for client in (Novitora, AsyncNovitora):
        for proxy in ("ftp://127.0.0.1", "me:hidden@proxy.test:1", "http://me:hid/den@proxy.test:1"):
            with pytest.raises(NovitoraError, match="proxy") as caught:
                client(api_key=KEY, proxy=proxy)
            assert not any("hid" in str(error) for error in all_that_led_to(caught.value))
        monkeypatch.setenv("ALL_PROXY", "socks5://127.0.0.1:1")
        with pytest.raises(NovitoraError, match=r"novitora\[socks\]"):
            client(api_key=KEY)
        monkeypatch.delenv("ALL_PROXY")
        # Many systems name networks here, also in the new notation.
        monkeypatch.setenv("NO_PROXY", "localhost,10.0.0.0/8,fd00::/8,.internal")
        client(api_key=KEY)


@pytest.mark.parametrize("content", [None, "no certificate"])
def test_a_setting_for_certificates_that_leads_nowhere_is_named(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, content: Optional[str]
) -> None:
    if content:
        (tmp_path / "ca.pem").write_text(content)
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "ca.pem"))
    for client in (Novitora, AsyncNovitora):
        with pytest.raises(NovitoraError, match=r"SSL_CERT_FILE names .*ca\.pem") as caught:
            client(api_key=KEY)
        assert isinstance(caught.value, OSError)
        assert ("X509" if content else "ENOENT") in str(caught.value)


def test_an_empty_proxy_is_not_said_to_come_from_the_system() -> None:
    with pytest.raises(NovitoraError, match="The address of the proxy cannot be used"):
        Novitora(api_key=KEY, proxy="")


def test_everything_goes_through_a_proxy_that_the_caller_names(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(200, {}))
    do(server, lambda client: client.account.get(), base_url="http://api.test", proxy=server.url)
    assert server.seen[0].path == "http://api.test/v1/account"


@pytest.mark.skipif(sys.platform == "win32", reason="needs signals")
def test_ctrl_c_ends_a_program_that_is_sending_a_big_file(serve: Serve, tmp_path: Path) -> None:
    sending = threading.Event()

    def answer(request: Seen, reply: Reply, count: int) -> None:
        size = 24 * 1024 * 1024
        parts = [
            {"number": i + 1, "offset": i * size // 4, "size": size // 4, "url": slow, "received": False}
            for i in range(4)
        ]
        reply.json(200, {"id": "file_1", "upload": {"headers": {}, "parts": parts}})
        sending.set()

    # Takes the parts, and never reads them.
    with socket.create_server(("127.0.0.1", 0)) as deaf:
        slow = f"http://127.0.0.1:{deaf.getsockname()[1]}/part"
        server = serve(answer)
        film = tmp_path / "film.mp4"
        film.write_bytes(bytes(24 * 1024 * 1024))
        running = program(
            """
import sys
from novitora import Novitora, from_path
Novitora(api_key="nvt_live_eu_x", base_url=sys.argv[1]).run("compress-video", {"file": from_path(sys.argv[2])})
""",
            server.url,
            str(film),
        )
        assert sending.wait(10)
        time.sleep(0.5)
        running.send_signal(signal.SIGINT)
        # Waiting for the uploads would take a minute.
        _, told = running.communicate(timeout=30)
        assert "KeyboardInterrupt" in told
