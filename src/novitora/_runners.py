# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Carries out the steps of ``_steps.py``: ``Runner`` with plain calls and threads, ``AsyncRunner`` with ``async``.

Nothing else knows which library sends the requests, and none of its types is public.
"""

from __future__ import annotations

import contextvars
import errno
import functools
import inspect
import math
import os
import socket
import ssl
import sys
import threading
import time
from collections import deque
from contextlib import contextmanager, suppress
from types import TracebackType
from typing import (
    Any,
    AsyncIterator,
    Callable,
    Deque,
    Dict,
    Generator,
    Iterator,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Type,
    TypeVar,
    Union,
    cast,
)

import anyio
import anyio.lowlevel
import anyio.to_thread
import certifi
import httpx2

from ._errors import APIConnectionError, NovitoraError, about_file
from ._files import Body
from ._last_calls import time_over
from ._steps import (
    LARGEST_ANSWER,
    Answer,
    Ask,
    Broken,
    Call,
    Close,
    Flow,
    Gated,
    Late,
    Locked,
    NextChunk,
    Read,
    RequestOptions,
    Send,
    Settings,
    Sleep,
    Step,
    TimeOver,
    Total,
    Within,
    Work,
    send_json,
)

T = TypeVar("T")
Kind = TypeVar("Kind")
Failed = TypeVar("Failed", bound=BaseException)
C = TypeVar("C", httpx2.Client, httpx2.AsyncClient)

OURS = __name__.partition(".")[0]
AT_ONCE = 4
"""Parts of files sent at the same time, over all runs of a client. With more of them on a slow line, each would be so
slow that it runs into its time limit."""
SILENCE = 60.0
"""Seconds without a single byte, until a result on its way counts as broken off."""


def certificates() -> ssl.SSLContext:
    """The system's certificates, because many company networks open the encryption with one of their own."""
    try:
        context = httpx2.create_ssl_context()
    except OSError as error:
        for name in ("SSL_CERT_FILE", "SSL_CERT_DIR"):
            if place := os.environ.get(name):
                raise about_file(f"{name} names {place}, and no certificates can be read there", error) from error
        raise
    # Python 3.13 began to refuse many of those, for details that no browser minds.
    context.verify_flags &= ~ssl.VERIFY_X509_STRICT
    is_chosen = os.environ.get("SSL_CERT_FILE") or os.environ.get("SSL_CERT_DIR")
    if not is_chosen and sys.platform not in ("darwin", "win32"):
        # A small container may have none at all.
        context.load_verify_locations(certifi.where())
    return context


def connect(kind: Type[C], proxy: Optional[str], context: ssl.SSLContext) -> C:
    # Every call that waits for a job holds a connection, so their number is up to the caller.
    limits = httpx2.Limits(max_connections=None, max_keepalive_connections=100)
    try:
        return kind(verify=context, proxy=proxy, limits=limits)
    except ImportError as error:
        raise NovitoraError('A SOCKS proxy needs one more package: pip install "novitora[socks]".') from error
    except (ValueError, httpx2.InvalidURL):
        pass  # without the library's words: a piece of the password can stand in them
    named = "" if proxy is not None else " in HTTPS_PROXY, HTTP_PROXY or ALL_PROXY"
    raise NovitoraError(
        f"The address of the proxy{named} cannot be used. It begins with http://, https:// or socks5://, "
        "and in a password %2F stands for / and %40 for @."
    )


class Clock(Dict[str, float]):
    """The time limit of a request as a whole. The library wants one for each step, and gets what is left."""

    def __init__(self, seconds: float) -> None:
        super().__init__(connect=seconds, write=seconds, read=seconds, pool=seconds)
        self.end = time.monotonic() + seconds
        self.is_opened = False

    def get(self, key: str, default: Any = None) -> float:
        if self.is_opened:
            return SILENCE
        self.check()  # nothing is sent any more when it is over
        return max(0.001, self.end - time.monotonic())

    def check(self) -> None:
        # What comes or goes in many small pieces never waits long for one of them.
        if not self.is_opened and time.monotonic() >= self.end:
            raise Late("it took too long")

    def opened(self) -> None:
        """The result has begun to come. It may take as long as it likes, but not stand still."""
        self.is_opened = True


class Stream(httpx2.SyncByteStream, httpx2.AsyncByteStream):
    """A body on its way out."""

    def __init__(self, body: Body, clock: Clock) -> None:
        self.body = body
        self.clock = clock

    def __iter__(self) -> Iterator[bytes]:
        for chunk in self.body:
            self.clock.check()
            yield chunk

    async def __aiter__(self) -> AsyncIterator[bytes]:
        chunks = iter(self)
        while (chunk := await anyio.to_thread.run_sync(next, chunks, None)) is not None:
            yield chunk


class Arriving(httpx2.SyncByteStream, httpx2.AsyncByteStream):
    """An answer on its way here. The time is looked at before it is unpacked: of a packed one nothing may come out."""

    def __init__(self, response: httpx2.Response, clock: Clock) -> None:
        self.stream: Any = response.stream
        self.clock = clock

    def __iter__(self) -> Iterator[bytes]:
        for chunk in self.stream:
            self.clock.check()
            yield chunk

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self.stream:
            self.clock.check()
            yield chunk

    def close(self) -> None:
        self.stream.close()

    async def aclose(self) -> None:
        await self.stream.aclose()


class Quiet(httpx2.URL):
    """The address of an upload or a result. Whoever knows it has the file, so the library's log gets the start only."""

    def __str__(self) -> str:
        return f"{self.scheme}://{self.netloc.decode()}/..."


def request_of(http: Union[httpx2.Client, httpx2.AsyncClient], step: Send, clock: Clock) -> httpx2.Request:
    content = step.content
    if isinstance(content, Body):
        request = http.build_request(
            step.method, step.url, headers={**step.headers, "content-length": str(content.size)}
        )
        request.stream = Stream(content, clock)
    else:
        request = http.build_request(step.method, step.url, headers=step.headers, content=content)
    if step.key is None:
        request.url = Quiet(request.url)
    else:
        request.headers["authorization"] = f"Bearer {step.key.text}"
    request.extensions["timeout"] = clock
    return request


def forget_the_way(error: Optional[BaseException], done: Set[int]) -> bool:
    """Takes away how an error came here, and all that led to it. The variables on that way hold the API key and the
    input, and many programs log those of an error. What the caller's own file object did stays, because it says why
    reading failed. True for such an error."""
    if error is None or id(error) in done:
        return False
    done.add(id(error))
    parts: List[TracebackType] = []
    own: Optional[TracebackType] = None
    part = error.__traceback__
    while part is not None:
        parts.append(part)
        if part.tb_frame.f_globals.get("__name__") == Body.__module__:
            own = part.tb_next  # nothing but a file is called from there
        part = part.tb_next
    for part in parts[: parts.index(own) if own else None]:
        part.tb_next = own
    error.__traceback__ = own
    if own is None:
        forget_the_way(error.__cause__, done)
        forget_the_way(error.__context__, done)
    if isinstance(error, httpx2.RequestError):
        # The library hangs our request on it, with the key and the whole input, and on one of the caller's file too.
        # What is left says where it went. A few have none.
        with suppress(RuntimeError):
            error.request = httpx2.Request(error.request.method, str(error.request.url))
    return own is not None


def without_our_way(error: Failed) -> Failed:
    """Takes our own part out of how an error came here, and out of what led to it. Many programs log the variables of
    an error, and ours hold the headers and the input of a call, and links that open a result. What a function of the
    caller's did stays."""
    waiting: List[Optional[BaseException]] = [error]
    done: Set[int] = set()
    while waiting:
        one = waiting.pop()
        if one is None or id(one) in done:
            continue
        done.add(id(one))
        part = one.__traceback__
        while part is not None and str(part.tb_frame.f_globals.get("__name__")).partition(".")[0] == OURS:
            part = part.tb_next
        one.__traceback__ = part
        waiting += [one.__cause__, one.__context__]
    return error


def _quiet(method: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(method)
    def now(*args: Any, **named: Any) -> Any:
        try:
            return method(*args, **named)
        except NovitoraError as problem:
            raise without_our_way(problem)  # noqa: B904
        finally:
            del args, named

    @functools.wraps(method)
    async def later(*args: Any, **named: Any) -> Any:
        work = method(*args, **named)
        del args, named
        try:
            return await work
        except NovitoraError as problem:
            raise without_our_way(problem)  # noqa: B904

    return later if inspect.iscoroutinefunction(method) else now


def quiet(kind: Type[Kind]) -> Type[Kind]:
    """Lets no error show what a method of the class was given: a key, a password, a link. See `without_our_way`."""
    for name, method in list(vars(kind).items()):
        if inspect.isfunction(method) and (name == "__init__" or not name.startswith("_")):
            setattr(kind, name, _quiet(method))
    return kind


REFUSED = (errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ETIMEDOUT)
REFUSED_ON_WINDOWS = (121, 1225, 1231, 1232)
"""The same four, as an event loop hears them there: ``winerror`` has them, and ``errno`` says only 22."""


def reason_of(error: BaseException) -> str:
    """What went wrong with a connection, and what to look at when that is not on our side."""
    found: List[BaseException] = [error]
    for one in found:  # grows on the way
        inner = [one.__cause__, one.__context__, *getattr(one, "exceptions", ())]
        found += [other for other in inner if other is not None and other not in found]
    text = str(error) or type(error).__name__
    for one in found:
        if isinstance(one, socket.gaierror):
            return f"{text}. Check the name, and whether this machine can look names up."
        if isinstance(one, ssl.SSLCertVerificationError):
            return (
                f"{text}. Your network may open the encryption: add its certificate to the system, or name its file "
                "in SSL_CERT_FILE."
            )
        if isinstance(one, OSError) and (one.errno in REFUSED or getattr(one, "winerror", 0) in REFUSED_ON_WINDOWS):
            return f"{one}. Check whether this machine may go there, and HTTPS_PROXY if your network has a proxy."
    return text


@contextmanager
def plainly() -> Generator[None, None, None]:
    """Makes the library's errors our own. Others stay what they are: a file that cannot be read, or a stop from
    outside."""
    before = sys.exc_info()[1]  # what the caller was busy with already
    try:
        yield
    except BaseException as error:
        is_callers = forget_the_way(error, {id(before)})
        # The last two are about an address: it is none, or no name in it can be asked for.
        if is_callers or not isinstance(error, (Broken, httpx2.RequestError, httpx2.InvalidURL, UnicodeError)):
            raise
        late = isinstance(error, (httpx2.TimeoutException, Late))
        raise Late("it took too long") if late else Broken(reason_of(error)) from error


def too_big(response: httpx2.Response) -> List[bytes]:
    """What counts of an answer that is bigger than any of the API's: of an error, its status."""
    if response.is_success:
        raise APIConnectionError("An answer came that is too big to be the API's.")
    return []


class Gate:
    """Lets a few threads through at the same time, in the order in which they came. A semaphore lets the same ones
    through again and again, so a small upload would wait for the end of a big one."""

    def __init__(self) -> None:
        self.changed = threading.Condition()
        self.inside = 0
        self.waiting: Deque[object] = deque()

    @contextmanager
    def place(self, total: Optional[Total] = None) -> Generator[None, None, None]:
        ticket = object()
        with self.changed:
            self.waiting.append(ticket)
            try:
                is_next = self.changed.wait_for(
                    lambda: self.inside < AT_ONCE and self.waiting[0] is ticket, total.left() if total else None
                )
                if not is_next:
                    raise TimeOver()
                self.inside += 1
            finally:
                # Also of one that waited in vain: it had no place, so it gives none back.
                self.waiting.remove(ticket)
                self.changed.notify_all()
        try:
            yield
        finally:
            with self.changed:
                self.inside -= 1
                self.changed.notify_all()


def in_time(total: Optional[Total], function: Callable[[], T]) -> T:
    """Calls what cannot be stopped from outside, such as a read or the search for a name, and does not wait for it any
    longer than there is time. Then it goes on in its thread until it ends by itself."""
    if total is None:
        return function()
    if not total.left():
        raise TimeOver()
    found: List[T] = []
    problems: List[BaseException] = []

    def work() -> None:
        try:
            found.append(function())
        except BaseException as problem:
            problems.append(problem)

    context = contextvars.copy_context()
    thread = threading.Thread(target=context.run, args=(work,), name="novitora", daemon=True)
    thread.start()
    while thread.is_alive() and (left := total.left()):
        thread.join(min(left, 0.5))  # Windows hears Ctrl-C only between two waits
    if problems:
        # A limit of this request that is over in the same moment is that of the call.
        if isinstance(problems[0], Late) and not total.left():
            raise TimeOver()
        raise problems[0]
    if not found:
        raise TimeOver()
    return found[0]


def needs_async(value: object) -> None:
    """Refuses what only an event loop can wait for."""
    if inspect.isawaitable(value):
        if inspect.iscoroutine(value):
            value.close()
        raise NovitoraError("An `async` stream needs AsyncNovitora.")


class Home(NamedTuple):
    http: httpx2.Client
    gate: Gate


class Runner:
    def __init__(self, settings: Settings, proxy: Optional[str], context: Optional[ssl.SSLContext]) -> None:
        self.settings = settings
        self.proxy = proxy
        self.context = context or certificates()
        self.homes: Dict[int, Home] = {}
        """The connections of each process. After a fork two of them would speak through one connection, and get each
        other's answers. And whoever holds a place at the gate is in the other one, so it would never come back."""
        self.open()  # says at once when the proxy cannot be used

    def open(self) -> Home:
        process = os.getpid()
        home = self.homes.get(process)
        if home is None:
            for other in list(self.homes):
                if other != process:
                    self.homes.pop(other, None)  # not closed: that would wait for a lock, perhaps for ever
            # When two threads come at once, the first one wins. A lock of ours could stay locked in the same way.
            home = self.homes.setdefault(process, Home(connect(httpx2.Client, self.proxy, self.context), Gate()))
        return home

    def close(self) -> None:
        home = self.homes.pop(os.getpid(), None)
        if home is not None:
            home.http.close()

    def __del__(self) -> None:
        # Whoever makes a client for one call and drops it leaves no open connection behind.
        with suppress(Exception):
            self.close()

    def json(self, call: Call, options: RequestOptions, settings: Optional[Settings] = None) -> Any:
        flow = send_json(settings or self.settings, call, options)
        del call, options  # see `without_our_way`
        return self.run(flow)

    def run(self, flow: Flow[T], total: Optional[Total] = None) -> T:
        value: Any = None
        error: Optional[Exception] = None
        try:
            while True:
                try:
                    step = flow.send(value) if error is None else flow.throw(error)
                except StopIteration as done:
                    return done.value
                except NovitoraError as problem:
                    raise without_our_way(problem)  # noqa: B904
                value, error = None, None
                try:
                    value = self.do(step, total)
                except Exception as problem:
                    error = problem
        finally:
            flow.close()

    def do(self, step: Step, total: Optional[Total]) -> Any:
        if isinstance(step, Close):
            return step.response.close()
        if isinstance(step, Within):
            try:
                return self.run(step.flow, step.total)
            except TimeOver as over:
                raise step.total.error(over) from None
        if total and not total.left():
            raise TimeOver()
        if isinstance(step, Send):
            # What is on its way when the time is over must not go on by itself: it could start a job.
            left = total.left() if total else math.inf
            try:
                return in_time(total, lambda: self.send(step, min(step.timeout, left)))
            except Late:
                # It had only what was left of the whole call. A clock with big steps can still show a rest.
                if left <= step.timeout:
                    raise TimeOver() from None
                raise
        if isinstance(step, Sleep):
            time.sleep(min(step.seconds, total.left()) if total else step.seconds)
            if total and not total.left():
                raise TimeOver()
            return None
        if isinstance(step, Ask):
            value = in_time(total, step.function)
            if inspect.isawaitable(value):
                raise NovitoraError("An `async` function for the key needs AsyncNovitora.")
            return value
        if isinstance(step, Work):
            return in_time(total, step.function)
        if isinstance(step, Read):
            if step.is_async:
                raise NovitoraError("An `async` stream needs AsyncNovitora.")
            value = in_time(total, step.function)
            needs_async(value)
            return value
        if isinstance(step, NextChunk):
            return in_time(total, lambda: self.next_chunk(step))
        if isinstance(step, Gated):
            with self.open().gate.place(total):
                return self.run(step.flow, total)
        if isinstance(step, Locked):
            with step.holder.guard:
                step.holder.lock = step.holder.lock or threading.Lock()
            if not step.holder.lock.acquire(timeout=total.left() if total else -1):
                raise TimeOver()
            try:
                return self.run(step.flow, total)
            finally:
                step.holder.lock.release()
        return self.all(step.flows, total)

    def next_chunk(self, step: NextChunk) -> Optional[bytes]:
        with plainly():
            return cast(Optional[bytes], next(step.chunks, None))

    def send(self, step: Send, seconds: float) -> Answer:
        clock = Clock(seconds)
        http = self.open().http
        step.leaves()
        with plainly():
            response = http.send(request_of(http, step, clock), stream=True, follow_redirects=False)
            step.is_answered = True
            response.stream = Arriving(response, clock)
            headers = dict(response.headers)
            if step.stream and response.is_success:
                clock.opened()
                return Answer(response.status_code, headers, b"", response, response.iter_bytes())
            chunks: List[bytes] = []
            size = 0
            try:
                for chunk in response.iter_bytes():
                    chunks.append(chunk)
                    size += len(chunk)
                    if size > LARGEST_ANSWER:
                        chunks = too_big(response)
                        break
            finally:
                response.close()
        return Answer(response.status_code, headers, b"".join(chunks))

    def all(self, flows: Sequence[Flow[None]], total: Optional[Total]) -> None:
        waiting = deque(flows)
        problems: List[BaseException] = []

        def work() -> None:
            while True:
                try:
                    flow = waiting.popleft()
                except IndexError:
                    return
                try:
                    self.run(flow, total)
                except BaseException as problem:
                    problems.append(problem)
                    waiting.clear()

        # Not a pool of Python's own: a program that was stopped would wait at its end for every upload.
        threads = [
            # With what the caller's thread knows, for a stream that asks for the request it belongs to.
            threading.Thread(target=contextvars.copy_context().run, args=(work,), name="novitora", daemon=True)
            for _ in range(min(len(waiting), AT_ONCE))
        ]
        try:
            for thread in threads:
                thread.start()
            for thread in threads:
                while thread.is_alive():
                    thread.join(0.5)  # Windows hears Ctrl-C only between two waits
        except BaseException:
            # What is on its way ends by itself, perhaps only at its time limit. Another run need not wait for that.
            self.homes[os.getpid()] = Home(self.open().http, Gate())
            raise
        finally:
            waiting.clear()
        if problems:
            raise problems[0]


class AsyncHome(NamedTuple):
    http: httpx2.AsyncClient
    gate: anyio.Semaphore


class AsyncRunner:
    def __init__(self, settings: Settings, proxy: Optional[str], context: Optional[ssl.SSLContext]) -> None:
        self.settings = settings
        self.proxy = proxy
        self.context = context or certificates()
        self.homes: Dict[Any, AsyncHome] = {}
        """The connections of each event loop. A program can run several, one after the other or in threads."""
        connect(httpx2.AsyncClient, proxy, self.context)  # says at once when the proxy cannot be used

    def open(self) -> AsyncHome:
        loop = anyio.lowlevel.current_token().native_token
        if loop not in self.homes:
            for other in list(self.homes):
                if getattr(other, "is_closed", bool)():
                    self.homes.pop(other, None)  # a loop in another thread may do the same now
            http = connect(httpx2.AsyncClient, self.proxy, self.context)
            self.homes[loop] = AsyncHome(http, anyio.Semaphore(AT_ONCE))
        return self.homes[loop]

    async def close(self) -> None:
        home = self.homes.pop(anyio.lowlevel.current_token().native_token, None)
        if home is not None:
            await home.http.aclose()

    async def json(self, call: Call, options: RequestOptions, settings: Optional[Settings] = None) -> Any:
        flow = send_json(settings or self.settings, call, options)
        del call, options
        return await self.run(flow)

    async def run(self, flow: Flow[T], total: Optional[Total] = None) -> T:
        value: Any = None
        error: Optional[Exception] = None
        try:
            while True:
                try:
                    step = flow.send(value) if error is None else flow.throw(error)
                except StopIteration as done:
                    return done.value
                except NovitoraError as problem:
                    raise without_our_way(problem)  # noqa: B904
                value, error = None, None
                try:
                    if total is None or isinstance(step, (Close, Within)):
                        value = await self.do(step)
                    elif not total.left():
                        raise TimeOver()
                    else:
                        with anyio.move_on_after(total.left()) as scope:
                            value = await self.do(step)
                        if scope.cancelled_caught:
                            raise TimeOver()
                except Exception as problem:
                    error = problem
        finally:
            flow.close()

    async def do(self, step: Step) -> Any:
        if isinstance(step, Within):
            before = time_over.set(step.total)
            try:
                return await self.run(step.flow, step.total)
            except TimeOver as over:
                raise step.total.error(over) from None
            finally:
                time_over.reset(before)
        if isinstance(step, Send):
            return await self.send(step)
        if isinstance(step, Sleep):
            return await anyio.sleep(step.seconds)
        if isinstance(step, Ask):
            value = step.function()
            return await value if inspect.isawaitable(value) else value
        if isinstance(step, Work):
            # Whoever stops the call does not wait for the disk or for a stream that stands still.
            return await anyio.to_thread.run_sync(step.function, abandon_on_cancel=True)
        if isinstance(step, Read):
            value = step.function() if step.is_async else await self.do(Work(step.function))
            return await value if inspect.isawaitable(value) else value
        if isinstance(step, Locked):
            step.holder.lock = step.holder.lock or anyio.Lock()
            async with step.holder.lock:
                return await self.run(step.flow)
        if isinstance(step, NextChunk):
            with plainly():
                return await anext(step.chunks, None)
        if isinstance(step, Close):
            return await step.response.aclose()
        if isinstance(step, Gated):
            async with self.open().gate:
                return await self.run(step.flow)
        return await self.all(step.flows)

    async def send(self, step: Send) -> Answer:
        clock = Clock(step.timeout)
        http = self.open().http
        step.leaves()
        with plainly():
            response = await http.send(request_of(http, step, clock), stream=True, follow_redirects=False)
            step.is_answered = True
            response.stream = Arriving(response, clock)
            headers = dict(response.headers)
            if step.stream and response.is_success:
                clock.opened()
                return Answer(response.status_code, headers, b"", response, response.aiter_bytes())
            chunks: List[bytes] = []
            size = 0
            try:
                async for chunk in response.aiter_bytes():
                    chunks.append(chunk)
                    size += len(chunk)
                    if size > LARGEST_ANSWER:
                        chunks = too_big(response)
                        break
            finally:
                await response.aclose()
        return Answer(response.status_code, headers, b"".join(chunks))

    async def all(self, flows: Sequence[Flow[None]]) -> None:
        waiting = deque(flows)

        async def work() -> None:
            while waiting:
                await self.run(waiting.popleft())

        async with anyio.create_task_group() as group:
            for _ in range(min(len(waiting), AT_ONCE)):
                group.start_soon(work)
