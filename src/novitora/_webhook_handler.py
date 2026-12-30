# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""The lines around ``verify_webhook()``: the answer, an event that comes twice, a function that fails.

``handling()`` is a flow as in ``_steps.py``: it yields what has to be called and gets the result back, so that both
``handle_webhook()`` and ``handle_webhook_async()`` share every line of it.
"""

from __future__ import annotations

import functools
import hashlib
import inspect
import os
import re
import threading
import time
from contextlib import suppress
from itertools import islice
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    Generator,
    Hashable,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Protocol,
    Sequence,
    Set,
    Tuple,
    Union,
    cast,
)

import anyio
import anyio.to_thread

from ._errors import NovitoraError, WebhookVerificationError
from ._events import log
from ._runners import without_our_way
from ._webhooks import verify_webhook

KNOWN = {"job.succeeded", "job.failed", "job.canceled", "batch.finished", "batch.canceled", "webhook.test"}
TAKEN = 10 * 60
"""Seconds an event stays taken. A server that dies in the middle never gives it back."""
LATE = TAKEN - 60
"""From then on nobody gives it back any more: on a slow way to the store, it could be the next try's by then."""
REMEMBERED = 30 * 24 * 3600
"""As long as the API can send an event again by hand."""
MOST_EVENTS = 100_000
"""Events that one program remembers for itself, at a few hundred bytes each."""

Body = Union[str, bytes, bytearray, memoryview]
Handlers = Mapping[str, Callable[[Any], object]]
Work = Generator[Callable[[], object], Any, "WebhookAnswer"]
warned: Set[str] = set()


class WebhookAnswer(NamedTuple):
    """What your view answers. Flask takes it as it is."""

    text: str
    status: int


class WebhookStore(Protocol):
    """Where the ids of events are kept that were here before, for a program with several processes or servers.

    One store belongs to one address: an event has the same id at each of yours. With ``handle_webhook_async()`` its
    functions may be ``async``.
    """

    def take(self, id: str, seconds: int, /) -> Any:
        """Takes an event for so many seconds, in one step, so that only one of two callers can have it. Give ``"new"``
        when it is yours now, ``"done"`` when it was marked as done, and anything else while somebody has it."""

    def done(self, id: str, seconds: int, /) -> Any:
        """Marks it as done, and remembers that for so many seconds."""

    def free(self, id: str, /) -> Any:
        """Gives it back: your function failed, so the next try may have it."""


class StoreFailed(NovitoraError):
    pass


class Memory:
    """What one program remembers for itself."""

    def __init__(self) -> None:
        self.events: Dict[Hashable, Tuple[str, float]] = {}
        self.lock = threading.Lock()

    def take(self, id: Hashable, seconds: int) -> str:
        with self.lock:
            state, until = self.events.get(id, ("", 0.0))
            if until > time.monotonic():
                return state
            self.keep(id, "running", seconds)
            return "new"

    def done(self, id: Hashable, seconds: int) -> None:
        with self.lock:
            self.keep(id, "done", seconds)

    def free(self, id: Hashable) -> None:
        with self.lock:
            if self.events.get(id, ("", 0.0))[0] == "running":
                del self.events[id]

    def keep(self, id: Hashable, state: str, seconds: int) -> None:
        now = time.monotonic()
        self.events.pop(id, None)  # so that it stands at the end, behind all older ones
        too_many = len(self.events) - MOST_EVENTS + 1
        if too_many > 0:
            gone = (one for one, (state, until) in self.events.items() if state == "done" or until <= now)
            for oldest in list(islice(gone, too_many)):
                del self.events[oldest]
        self.events[id] = (state, now + seconds)


memory = Memory()


def name_of(function: Callable[..., object]) -> Hashable:
    """The same for a function each time a view makes it anew, so never the object itself."""
    while isinstance(function, functools.partial):
        function = cast("functools.partial[object]", function).func
    inner = inspect.unwrap(function)
    named: Any = inner if hasattr(inner, "__qualname__") else cast(object, type(inner))
    return (named.__module__, named.__qualname__, getattr(inner, "__code__", None))


def handle_webhook(
    body: Body,
    headers: Mapping[str, str],
    handlers: Handlers,
    *,
    secret: Union[str, Sequence[Optional[str]], None] = None,
    public_keys: Union[str, Sequence[str], None] = None,
    endpoint_id: Optional[str] = None,
    tolerance: float = 300,
    store: Optional[WebhookStore] = None,
    now: Optional[float] = None,
) -> WebhookAnswer:
    """Takes a call to your webhook: checks it, skips an event it had before, and runs your function for its kind.

    It gives what your view answers. When your function raises, the answer is a 500 and we send the event again. What
    went wrong goes to the logger ``novitora``. We wait 15 seconds for the answer, so put long work into a queue.

    >>> @app.post("/novitora")
    ... def novitora_webhook():
    ...     return handle_webhook(request.get_data(), request.headers, {"job.succeeded": save_invoice})

    :param body: The body as it arrived, before anything parses it: ``request.get_data()`` in Flask, ``request.body`` in
        Django, ``await request.body()`` in FastAPI.
    :param headers: The headers of the call.
    :param handlers: One function for each kind of event you want, such as ``job.succeeded``. It gets the job, or for
        ``batch.finished`` and ``batch.canceled`` the batch.
    :param secret: The webhook's secret (``whsec_…``), or ``NOVITORA_WEBHOOK_SECRET`` when left out. While you change
        it, give the old and the new one: a list, or one text with a space between them.
    :param public_keys: Instead of a secret, as in ``verify_webhook()``.
    :param endpoint_id: Goes with ``public_keys``.
    :param tolerance: Seconds the call may be old, or early: 0 or more. Leave it out: each try is signed with the time
        it goes out, also one that comes hours later or by hand, so the 300 fit all of them. With more, somebody who has
        seen an old call can send it to you again.
    :param store: For more than one process: a place that all of them share. When left out, each remembers for itself.
    :param now: The time in Unix seconds, for tests.
    """
    work = handling(body, headers, handlers, secret, public_keys, endpoint_id, tolerance, store, now, False)
    del secret, headers, body  # see `without_our_way`
    result: object = None
    failed: Optional[BaseException] = None
    while True:
        try:
            step = work.throw(failed) if failed is not None else work.send(result)
        except StopIteration as end:
            return cast(WebhookAnswer, end.value)
        failed = None
        try:
            result = step()
        except BaseException as error:
            failed = error


async def handle_webhook_async(
    body: Body,
    headers: Mapping[str, str],
    handlers: Handlers,
    *,
    secret: Union[str, Sequence[Optional[str]], None] = None,
    public_keys: Union[str, Sequence[str], None] = None,
    endpoint_id: Optional[str] = None,
    tolerance: float = 300,
    store: Optional[WebhookStore] = None,
    now: Optional[float] = None,
) -> WebhookAnswer:
    """``handle_webhook()`` for programs with ``async``. Your functions may be ``async`` or not: one that is not runs
    in a thread, so that it holds up nobody else.

    >>> @app.post("/novitora")
    ... async def novitora_webhook(request: Request):
    ...     answer = await handle_webhook_async(await request.body(), request.headers, {"job.succeeded": save_invoice})
    ...     return PlainTextResponse(answer.text, answer.status)
    """
    work = handling(body, headers, handlers, secret, public_keys, endpoint_id, tolerance, store, now, True)
    del secret, headers, body  # see `without_our_way`
    result: object = None
    failed: Optional[BaseException] = None
    is_stopped = False
    while True:
        try:
            step = work.throw(failed) if failed is not None else work.send(result)
        except StopIteration as end:
            return cast(WebhookAnswer, end.value)
        failed = None
        try:
            # After a stop, perhaps because the caller went away, what is left to say to the store still goes out.
            with anyio.fail_after(5 if is_stopped else None, shield=is_stopped):
                result = step()
                if inspect.isawaitable(result):
                    result = await cast(Awaitable[object], result)
        except BaseException as error:
            failed = error
            is_stopped = is_stopped or not isinstance(error, Exception)


def handling(
    body: Body,
    headers: Mapping[str, str],
    handlers: Handlers,
    secret: Union[str, Sequence[Optional[str]], None],
    public_keys: Union[str, Sequence[str], None],
    endpoint_id: Optional[str],
    tolerance: float,
    store: Optional[WebhookStore],
    now: Optional[float],
    is_async: bool,
) -> Work:
    try:
        check(handlers, is_async)
        if secret is None and not public_keys:
            secret = os.environ.get("NOVITORA_WEBHOOK_SECRET", "")
        secrets = secrets_of(secret)
        if not secrets and not public_keys:
            raise NovitoraError("There is no secret. Set NOVITORA_WEBHOOK_SECRET, or give a `secret`.")
        event = cast(
            Dict[str, Any],
            verify_webhook(
                as_it_arrived(body, headers),
                headers,
                secret=secrets or None,
                public_keys=public_keys,
                endpoint_id=endpoint_id,
                tolerance=tolerance,
                now=now,
            ),
        )
        id = event.get("id")
        if not isinstance(id, str) or not id:
            raise WebhookVerificationError("The event has no id.")
    except WebhookVerificationError as error:
        log.warning("Novitora webhook: %s", error)
        return WebhookAnswer(str(error), 400)
    except NovitoraError as error:
        # What is wrong with this server is only in its log.
        log.error("Novitora webhook: %s", error)
        return WebhookAnswer(NOT_SET_UP, 500)
    except Exception as error:  # a wrong type, such as no headers at all
        log.error("Novitora webhook: %s: %s", type(error).__name__, error)
        return WebhookAnswer(NOT_SET_UP, 500)

    kind = str(event.get("type"))
    function = handlers.get(kind)
    if function is None:
        return WebhookAnswer("Nothing here waits for this kind of event.", 200)
    place: Any = store if store is not None else memory
    # An event has one id at every address, and this program has one memory for all of them. What tells them apart is
    # the secret, and the function for whoever gives the secrets of all addresses to each.
    # It stands there as a hash: many programs log the variables of an error, and nothing here may show them a secret.
    address = hashlib.sha256("\n".join(secrets or ()).encode()).digest()
    del secret, secrets, headers, body
    key: Any = id if store is not None else (id, address, endpoint_id, name_of(function))

    began = time.monotonic()
    try:
        state = yield from kept("take", id, lambda: place.take(key, TAKEN), is_async)
    except StoreFailed:
        return WebhookAnswer("This server cannot look up which events it had.", 500)
    if state == "done":
        return WebhookAnswer("This event was here before.", 200)
    if state != "new":
        return WebhookAnswer("This event is being worked on.", 409)

    data = event.get("data")
    thread = InThread(function, data)
    try:
        if is_async and not is_coroutine(function):
            result = yield thread.run
            if inspect.isawaitable(result):  # a partial or an object that gives a coroutine
                yield lambda: result
        else:
            result = yield lambda: function(data)
            if not is_async:
                no_awaitable(result, ONLY_ASYNC)
    except BaseException as error:
        is_stop = not isinstance(error, Exception)
        if is_stop and thread.state == "running":
            # A thread cannot be stopped. How it ends decides what becomes of the event.
            with suppress(Exception):
                yield thread.wait
        if is_stop and thread.state == "done":
            yield from surely("done", id, lambda: place.done(key, REMEMBERED), is_async)
        elif thread.state != "running" and time.monotonic() - began < LATE:
            yield from surely("free", id, lambda: place.free(key), is_async)
        if is_stop:
            raise
        log.error(
            "Novitora webhook: your function for %s failed at %s. We send it again.",
            kind,
            id,
            exc_info=(type(error), without_our_way(error), error.__traceback__),
        )
        return WebhookAnswer("The work on this event failed.", 500)
    # The work is done, whatever the store says: another try would do it twice.
    yield from surely("done", id, lambda: place.done(key, REMEMBERED), is_async)
    return WebhookAnswer("ok", 200)


NOT_SET_UP = "This address is not set up right. The log of its server says why."
ONLY_ASYNC = "A function with `async` needs `await handle_webhook_async(…)`."
Said = Generator[Callable[[], object], Any, None]


class InThread:
    """A function without ``async``, and how far it is."""

    def __init__(self, function: Callable[[Any], object], data: object) -> None:
        self.function, self.data = function, data
        self.state = ""

    def run(self) -> Awaitable[object]:
        return anyio.to_thread.run_sync(self.work)

    def work(self) -> object:
        self.state, end = "running", "failed"
        try:
            result = self.function(self.data)
            end = "" if inspect.isawaitable(result) else "done"
            return result
        finally:
            self.state = end

    async def wait(self) -> None:
        while self.state == "running":
            await anyio.sleep(0.02)


def surely(name: str, id: str, step: Callable[[], object], is_async: bool) -> Said:
    """Tells the store, and once more when the call was stopped right then. When the store fails, the log has it."""
    try:
        yield from kept(name, id, step, is_async)
    except StoreFailed:
        pass
    except BaseException:
        with suppress(StoreFailed):
            yield from kept(name, id, step, is_async)
        raise


def kept(
    name: str, id: str, step: Callable[[], object], is_async: bool
) -> Generator[Callable[[], object], Any, object]:
    try:
        result = yield step
        if not is_async:
            no_awaitable(result, "A store with `async` needs `await handle_webhook_async(…)`.")
        return result
    except Exception as error:
        log.error("Novitora webhook: the store's %s() failed at %s: %s: %s", name, id, type(error).__name__, error)
        raise StoreFailed(name) from error


def no_awaitable(result: object, advice: str) -> None:
    if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
            result.close()
        raise NovitoraError(advice)


def is_coroutine(function: Callable[..., object]) -> bool:
    return inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(type(function).__call__)


def check(handlers: Handlers, is_async: bool) -> None:
    for kind, function in handlers.items():
        if not callable(function):
            raise NovitoraError(f"What stands beside {kind!r} is no function.")
        if not is_async and is_coroutine(function):
            raise NovitoraError(ONLY_ASYNC)
        # No mistake for sure: the API can have a kind of event that is newer than this version.
        if kind not in KNOWN and kind not in warned and len(warned) < 100:
            warned.add(kind)
            log.warning("Novitora webhook: this version knows no event %r. Is it a slip?", kind)


def secrets_of(secret: Union[str, Sequence[Optional[str]], None]) -> Optional[List[str]]:
    if secret is None:
        return None
    given = [secret] if isinstance(secret, (str, bytes)) else secret
    # One that is missing is None, as os.environ.get() gives it when a change is over.
    return [part for one in given if one for part in re.split(r"[\s,]+", one) if part]


def as_it_arrived(body: Body, headers: Mapping[str, str]) -> Body:
    """The body, or one sentence that says what took it away, for the framework whose headers these are."""
    if isinstance(cast(object, body), (str, bytes, bytearray, memoryview)):
        named = {name.lower(): value for name, value in headers.items()}
        # Without the length, an empty call of a stranger would look like a mistake of this server.
        if len(body) > 0 or "webhook-signature" not in named:
            return body
        if not named.get("content-length", "").strip("0 "):
            if named.get("transfer-encoding"):
                raise WebhookVerificationError("The call has no body, or something read it before.")
            return body
    module = type(headers).__module__
    if module.startswith("werkzeug"):
        advice = "In Flask, give request.get_data(), before anything looks at request.json or request.form."
    elif module.startswith("django"):
        advice = "In Django, give request.body, before anything reads request.POST or the request itself."
    elif module.startswith("starlette"):
        advice = "In FastAPI, give await request.body(), not await request.json() and not a model."
    else:
        advice = "Give the body as text or bytes, before anything parses it as JSON."
    raise NovitoraError(f"This is not the body as it arrived, so its signature cannot be checked. {advice}")
