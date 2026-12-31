# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Says what the library is doing, to whoever wants to know, without anything secret."""

from __future__ import annotations

import inspect
import itertools
import logging
import math
import os
import re
import sys
import threading
import time
from contextlib import suppress
from errno import errorcode
from time import monotonic
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Generator,
    Literal,
    Mapping,
    NotRequired,
    Optional,
    Tuple,
    TypedDict,
    TypeVar,
    Union,
    cast,
)
from urllib.parse import urlsplit

from ._errors import APIError, APITimeoutError, JobFailedError, NovitoraError, did_nothing
from ._last_calls import end_of, time_over

if TYPE_CHECKING:
    from ._steps import Answer

T = TypeVar("T")
log = logging.getLogger("novitora")


class RunEvent(TypedDict):
    """``run()`` or ``batches.run()`` has begun or ended."""

    type: Literal["run"]
    run: int
    """Everything that one call of a method did has the same number, such as all of one ``run()``."""
    tool: str
    state: str
    """``started``, then how it ended: ``succeeded``, ``failed`` or ``canceled`` for a job, ``finished`` or ``canceled``
    for a batch, ``unfinished`` when ``max_wait`` was over, ``stopped`` when you stopped it."""
    job_id: NotRequired[str]
    batch_id: NotRequired[str]
    error: NotRequired[str]
    """The class of the error, such as ``ServerError``."""
    code: NotRequired[str]
    ms: NotRequired[int]
    """From its start to its end."""


class CallEvent(TypedDict):
    """A request has ended, with all its tries. A download has ended when its last byte is here."""

    type: Literal["call"]
    run: int
    call: str
    """Without ids: ``GET /v1/jobs/{id}``. ``PUT {upload}`` sends a part of a file, ``GET {result}`` follows a result
    link."""
    call_id: int
    """Its ``retry`` events have the same number."""
    host: str
    """Whom it went to, such as ``api.novitora.com``."""
    status: NotRequired[int]
    """Of the last answer, when there was one."""
    attempts: int
    ms: int
    """All tries and the pauses between them."""
    request_id: NotRequired[str]
    error: NotRequired[str]
    code: NotRequired[str]


class RetryEvent(TypedDict):
    """A try went wrong, and another one follows."""

    type: Literal["retry"]
    run: int
    call: str
    call_id: int
    host: str
    attempt: int
    """The number of the try that follows: 2 for the first repeat."""
    reason: str
    """``connection_lost``, ``timeout``, ``rate_limited`` (429), ``unavailable`` (425, 503), ``damaged`` or
    ``server_error``."""
    wait_ms: int
    """The pause before it."""
    status: NotRequired[int]
    request_id: NotRequired[str]
    ms: int
    """How long the try took that went wrong."""


class ProgressEvent(TypedDict):
    """A file of more than 20 MB on its way to us, after each of its parts, or a result on its way to you."""

    type: Literal["progress"]
    run: int
    what: Literal["upload", "download"]
    bytes: int
    of: NotRequired[int]
    """Bytes in all, when they are known."""
    file_id: NotRequired[str]


class JobEvent(TypedDict):
    """A job or a batch has another status than before."""

    type: Literal["job"]
    run: int
    job_id: NotRequired[str]
    batch_id: NotRequired[str]
    status: str


NovitoraEvent = Union[RunEvent, CallEvent, RetryEvent, ProgressEvent, JobEvent]
"""What the library is doing. None of them ever has a key, a link, a file name, the value of an option or your
``reference``. New types and new fields can come, so let through what you do not know."""
OnEvent = Callable[[NovitoraEvent], object]

FIELDS = {
    "run": "tool state job_id batch_id error code ms",
    "call": "call call_id host status attempts ms request_id error code",
    "retry": "call call_id host attempt reason wait_ms status request_id ms",
    "progress": "what bytes of file_id",
    "job": "job_id batch_id status",
}
"""Every field that an event can have, in its order. What is not on this list does not go out. The library for Node.js
has the same list."""

DOTTED = r"[\w.:[\]-]+"
FORMS = {
    "call": r"[A-Z_-]+ [\w{}/-]+",
    "tool": r"[\w{}-]+",
    "host": DOTTED,
    "request_id": DOTTED,
    "version": DOTTED,
    "runtime": r"[\x20-\x7e]+",
}
"""What may stand in a field, where it is more than a word."""
SECRET = re.compile(r"(nvt|whsec)_", re.IGNORECASE)
"""A key or a webhook's secret, however it got there: a server can answer with what it was sent."""
WORDS = re.compile(
    r"v1|account|batches|deliveries|files|fonts|formats|jobs|passes|tools|webhooks|webhook-(public-keys|secret)|import|"
    r"start-upload|content|cancel|outputs|resend|rotate-secret|test"
)
"""The words in our addresses. Anything else in one is an id, or something that a caller put there."""

LEAST_STEP = 1024 * 1024
"""An event for each twentieth of a download, but not for less than this."""
ENDED = ("succeeded", "failed", "canceled", "finished")
"""The first three are the ends of a job, the last two those of a batch."""

runs = itertools.count(1)
calls = itertools.count(1)


def name_of(method: str, path: str) -> str:
    """A call without ids: ``GET /v1/jobs/{id}``. No path means a link."""
    if not path:
        return f"{method} {'{result}' if method == 'GET' else '{upload}'}"
    parts = re.split(r"[?#]", path)[0].split("/")

    def shown(at: int, part: str) -> str:
        # Behind `batches` stands a tool only where a batch is started, and the id of one everywhere else.
        starts = method == "POST" and at == len(parts) - 1
        named = at > 0 and (parts[at - 1] == "tools" or (parts[at - 1] == "batches" and starts))
        is_tool = named and re.fullmatch(r"[a-z0-9-]+", part)
        return part if not part or is_tool or WORDS.fullmatch(part) else "{id}"

    return f"{method} {'/'.join(shown(at, part) for at, part in enumerate(parts))}"


def only_known(names: str, fields: Mapping[str, object]) -> Dict[str, Any]:
    """The fields on the list, and those only. A value that looks like something else is left out."""
    known: Dict[str, Any] = {}
    for name in names.split(" "):
        value = fields.get(name)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            if math.isfinite(value):
                known[name] = int(value + 0.5)
        elif isinstance(value, str) and len(value) <= 255 and not SECRET.search(value):  # noqa: SIM102
            if re.fullmatch(FORMS.get(name, r"[\w-]+"), value, re.ASCII):
                known[name] = value
    return known


def class_of(error: BaseException) -> str:
    # A flow that is closed from outside: Ctrl-C, or a task that was stopped. The library for Node.js calls it so. The
    # end of `max_total` closes one as well.
    if isinstance(error, GeneratorExit):
        return "APITimeoutError" if end_of(error) == "late" else "AbortError"
    return getattr(error, "told_as", type(error).__name__)


def code_of(error: Optional[BaseException]) -> object:
    code = getattr(error, "code", None)
    return errorcode.get(error.errno or 0) if code is None and isinstance(error, OSError) else code


def id_of(thing: Optional[Mapping[str, Any]]) -> Dict[str, object]:
    if thing is None:
        return {}
    return {"batch_id" if str(thing.get("id")).startswith("batch_") else "job_id": thing.get("id")}


def host_of(url: str) -> str:
    """Without a port it is 443, the usual one of https."""
    try:
        parts = urlsplit(url)
        name = parts.hostname or ""
        port = parts.port or (80 if parts.scheme.lower() == "http" else 443)
    except ValueError:
        return ""
    name = f"[{name}]" if ":" in name else name
    return name if port == 443 else f"{name}:{port}"


def reason_of(error: BaseException, is_late: bool) -> str:
    if is_late or isinstance(error, APITimeoutError):
        return "timeout"
    if not isinstance(error, APIError):
        return "damaged" if end_of(error) == "damaged" else "connection_lost"
    if error.status == 409:
        return "damaged"
    return "rate_limited" if error.status == 429 else "unavailable" if did_nothing(error.status) else "server_error"


class Watch:
    """One request with all its tries. Whoever repeats says so here, and whoever makes it ends it. It counts in any
    case, because an error says how many tries there were."""

    def __init__(self, work: Optional[Work]) -> None:
        self.work = work
        self.began = self.try_began = monotonic()
        self.ended = False
        self.attempts = 0
        self.ms = 0.0
        self.call = ""
        """Empty until it is sent."""
        self.host = ""
        self.id = 0

    def sent(self, method: str, path: str, url: str) -> None:
        self.attempts += 1
        self.try_began = monotonic()
        self.call = name_of(method, path)
        self.host = host_of(url)

    def again(self, error: BaseException, pause: float, is_late: bool = False) -> None:
        """This went wrong, and after ``pause`` seconds comes another try."""
        if self.work:
            self.work.retry(self, error, reason_of(error, is_late), pause)

    def end(self, answer: Optional[Answer] = None, error: Optional[BaseException] = None) -> None:
        """It is over, with an answer or an error, or with neither when nobody waits for it any more. Only the first end
        counts, and what was never sent has none."""
        if self.ended or not self.call:
            return
        self.ended = True
        self.ms = (monotonic() - self.began) * 1000
        if self.work:
            self.work.call(self, answer, error)
        request = {"call": self.call, "attempts": self.attempts, "ms": self.ms}
        if isinstance(error, NovitoraError):
            error._request = request
        elif error and end_of(error) == "late" and (limit := time_over.get()):
            limit.request = request  # the error comes later, from the clock


class Work:
    """What one call of a method does, from its start to its end."""

    def __init__(self, tell: Callable[[str, int, Mapping[str, object]], None]) -> None:
        self.number = next(runs)
        self.send = tell
        self.is_over = False
        self.lock = threading.RLock()
        """The parts of a big file go in threads, and the end of a run is the last that is told."""
        self.last_status: Tuple[object, object] = ("", "")
        self.bytes: Dict[str, int] = {}

    def tell(self, type: str, fields: Mapping[str, object]) -> None:
        with self.lock:
            if not self.is_over:  # after Ctrl-C a part can still be on its way
                self.is_over = type == "run" and fields["state"] != "started"
                self.send(type, self.number, fields)

    def run(self, tool: str, flow: Generator[Any, Any, T]) -> Generator[Any, Any, T]:
        began = monotonic()
        if not re.fullmatch(r"[a-z0-9-]+", tool):
            tool = "{id}"  # it is none, but it may be something secret
        self.tell("run", {"tool": tool, "state": "started"})
        try:
            found = yield from flow
        except BaseException as error:
            state = "stopped" if isinstance(error, GeneratorExit) else "failed"
            if isinstance(error, JobFailedError):
                state = error.job["status"]
            thing = getattr(error, "job", None) or getattr(error, "batch", None)
            facts = {**id_of(thing), "error": class_of(error), "code": code_of(error)}
            self.tell("run", {"tool": tool, "state": state, **facts, "ms": (monotonic() - began) * 1000})
            raise
        thing = cast(Mapping[str, Any], found)
        state = thing["status"] if thing["status"] in ENDED else "unfinished"
        self.tell("run", {"tool": tool, "state": state, **id_of(thing), "ms": (monotonic() - began) * 1000})
        return found

    def status(self, thing: Mapping[str, Any]) -> None:
        """Told only when it is another status than before: a job is read every few seconds."""
        status = (thing.get("id"), thing.get("status"))
        if status != self.last_status:
            self.last_status = status
            self.tell("job", {**id_of(thing), "status": thing.get("status")})

    def about(self, watch: Watch) -> Dict[str, object]:
        watch.id = watch.id or next(calls)
        return {"call": watch.call, "call_id": watch.id, "host": watch.host}

    def retry(self, watch: Watch, error: BaseException, reason: str, pause: float) -> None:
        facts = {
            "attempt": watch.attempts + 1,
            "reason": reason,
            "wait_ms": pause * 1000,
            "status": getattr(error, "status", None),
            "request_id": getattr(error, "request_id", None),
            "ms": (monotonic() - watch.try_began) * 1000,
        }
        self.tell("retry", {**self.about(watch), **facts})

    def call(self, watch: Watch, answer: Optional[Answer], error: Optional[BaseException]) -> None:
        if answer:
            headers = answer.headers
            facts: Dict[str, object] = {"status": answer.status}
            facts["request_id"] = headers.get("request-id") or headers.get("cf-ray")
        else:
            facts = {name: getattr(error, name, None) for name in ("status", "request_id")}
            facts["error"] = class_of(error or GeneratorExit())
            facts["code"] = code_of(error)
        self.tell("call", {**self.about(watch), "attempts": watch.attempts, "ms": watch.ms, **facts})

    def progress(
        self, what: str, bytes: int, of: Optional[int], file_id: str = "", is_end: Optional[bool] = None
    ) -> None:
        """Not told when that is hardly more than the last time. The end is told in any case."""
        last = self.bytes.get(file_id)
        step = 1 if what == "upload" else max(LEAST_STEP, (of or 0) / 20)
        ends = bytes == of if is_end is None else is_end
        if last is not None and (bytes <= last or (bytes < last + step and not ends)):
            return
        self.bytes[file_id] = bytes
        self.tell("progress", {"what": what, "bytes": bytes, "of": of, "file_id": file_id})


class Events:
    """Hands the events of a client on, to the caller's function and to the log."""

    def __init__(self, on_event: Optional[OnEvent]) -> None:
        if on_event is not None and (not callable(on_event) or inspect.iscoroutinefunction(on_event)):
            raise NovitoraError("on_event is a function that takes an event, and not an `async` one.")
        self.on_event = on_event
        self.has_raised = False
        if os.environ.get("NOVITORA_LOG", "").strip().lower() == "debug":
            write_log()

    def open(self) -> Optional[Work]:
        """Begins a piece of work. None when nobody wants to know: then nothing here does any work."""
        return Work(self.tell) if self.on_event or log.isEnabledFor(logging.DEBUG) else None

    def tell(self, type: str, run: int, fields: Mapping[str, object]) -> None:
        known = only_known(FIELDS[type], fields)
        event = {"type": type, "run": run, **known}
        if log.isEnabledFor(logging.DEBUG):
            facts = (f'{name}="{value}"' if " " in str(value) else f"{name}={value}" for name, value in known.items())
            log.debug("run=%d %s %s", run, type, " ".join(facts))
        if self.on_event is None:
            return
        try:
            result = self.on_event(cast(Any, event))
            if inspect.iscoroutine(result):
                result.close()
                raise TypeError
        except Exception as error:
            if not self.has_raised:
                self.has_raised = True
                # Without the error's message: nobody knows what stands in that.
                log.warning(
                    "Novitora: your on_event function raised an error (%s). The work goes on. This is said once.",
                    class_of(error),
                )


class ErrorOutput(logging.Handler):
    """Writes to the standard error output what no other handler takes. So a program that has set up ``logging`` sees
    each line once, and one that has not sees it as well."""

    def emit(self, record: logging.LogRecord) -> None:
        logger: Optional[logging.Logger] = log
        while logger:
            for one in logger.handlers:
                if one is not self and not isinstance(one, logging.NullHandler) and record.levelno >= one.level:
                    return
            logger = logger.parent if logger.propagate else None
        when = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created))
        with suppress(AttributeError, OSError, ValueError):  # it can be closed, or not be there at all
            sys.stderr.write(f"{when}.{int(record.msecs):03d}Z novitora {record.getMessage()}\n")


switch = threading.Lock()


def write_log() -> None:
    """``NOVITORA_LOG=debug`` writes every event as a line, without a change in the program."""
    with switch:
        log.setLevel(logging.DEBUG)
        if not any(isinstance(one, ErrorOutput) for one in log.handlers):
            log.addHandler(ErrorOutput())
