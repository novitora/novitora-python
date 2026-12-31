# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""What a request does, without saying how, so both clients share every line of it.

A flow is a generator. It yields a step ("send this", "sleep that long"), gets the step's result back, and returns its
own. ``_runners.py`` carries the steps out: once with plain calls and threads, once with ``async``.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import platform
import random
import re
import sys
import uuid
from contextlib import suppress
from dataclasses import dataclass, field
from functools import partial
from time import monotonic
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    Dict,
    Generator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    TypedDict,
    TypeGuard,
    TypeVar,
    Union,
    cast,
)
from urllib.parse import quote, urlencode, urlsplit

from ._clean import one_line
from ._errors import (
    APIConnectionError,
    APITimeoutError,
    NovitoraError,
    did_nothing,
    is_broken,
    make_api_error,
    quoted,
    retry_after_seconds,
)
from ._events import Events, OnEvent, Watch, log
from ._events import Work as Told
from ._last_calls import Kind, LastCalls, ends_as
from ._version import __version__

if TYPE_CHECKING:
    from ._files import Body

T = TypeVar("T")
ApiKey = Union[str, Callable[[], Union[str, Awaitable[str]]]]

DEFAULT_BASE_URL = "https://api.novitora.com"
CHANGELOG = "https://novitora.com/docs/api/changelog"
DEFAULT_TIMEOUT = 60.0
LONGEST_TIMEOUT = 2_000_000.0
"""A socket cannot count much further."""
TRIES = 3
"""Three tries in all, and only here: nothing below repeats as well."""
LONGEST_PAUSE = 60.0
"""A longer pause goes to the caller: a daily limit can ask for hours."""
PAUSES = (1.0, 4.0, 8.0, 15.0, 30.0)
"""One request gets the first two. Waiting for a job goes on through a longer break, with all of them."""
PATIENCE = 300.0
"""Seconds the library goes on where giving up costs more than waiting: for a job that runs, or ``Call.patient``."""
SLOWEST_BYTES_PER_SECOND = 16_000
"""Slower than this and an upload counts as stuck. It is what the API allows: we never give up before it does."""

LARGEST_ANSWER = 64 * 1024 * 1024
"""No answer of the API is nearly as big: files come as downloads. Without an end, one would fill the memory."""

ADDRESS = re.compile(r"https?://(\[[^\]/]+\]|[^/?#@:\s]+)(:\d+)?(/[^?#\s]*)?", re.IGNORECASE)
HEADER = re.compile(r"[!#$%&'*+.^_`|~0-9a-z-]+:[\t\x20-\x7e]*")

warned: Set[str] = set()
"""What was said to be outdated. Once in a program's life, however many clients it makes."""


class RequestOptions(TypedDict, total=False):
    """What every call takes besides its own fields. ``None`` is the same as left out."""

    idempotency_key: Optional[str]
    """Names this piece of work, so that a repeat never does it twice. A new one for each call when left out."""
    timeout: Optional[float]
    """Seconds this request may take, more than 0."""
    max_total: Optional[float]
    """Seconds for all of the call, more than 0: sending, repeats and waiting together, and for a download until its
    last byte is here. When they are over you get an ``APITimeoutError``, with the job on it if one has started, and
    with the repeat key. In a list it counts for each page."""
    retries: Optional[bool]
    """``False`` never sends this request twice."""
    headers: Optional[Mapping[str, str]]


@dataclass
class Call:
    method: str
    path: str = field(repr=False)
    """A path on the API's address, or the whole address of an upload or a result, which never gets the key."""
    query: Mapping[str, Any] = field(default_factory=lambda: cast(Dict[str, Any], {}))
    json: Any = field(default=None, repr=False)
    body: Optional[Body] = None
    headers: Mapping[str, str] = field(default_factory=lambda: cast(Dict[str, str], {}))
    auth: bool = True
    takes_key: bool = False
    """The call takes a repeat key, so it can always be sent again."""
    only_refused: bool = False
    """Doing it twice would matter, so it is sent again only when the API said it did nothing."""
    patient: Optional[Callable[[], bool]] = None
    """For one of many that belong together. While the API says when to come back, that is no failure and counts as no
    try. False means that the others have failed, so this one stops as well."""
    hold: float = 0
    """Seconds the API may hold the answer. They come on top of the time limit."""
    may_be_empty: bool = False
    """An answer without a body is fine. After a DELETE it always is."""
    attempt: int = 1
    """Which try this is, for a call whose repeats are counted outside."""
    is_step: bool = False
    """A step of something bigger, such as one part of an upload, that is told of as a whole (``LastCalls``)."""
    watch: Optional[Watch] = field(default=None, repr=False)
    """Of whoever repeats this request itself, and so also says when it is over."""


@dataclass
class Answer:
    status: int
    headers: Mapping[str, str]
    """Their names are in lower case."""
    content: bytes = field(repr=False)
    response: Any = None
    """Still open, and ``content`` empty, when ``Send.stream`` was set and it went well."""
    chunks: Any = None
    """What ``NextChunk`` takes, for the same case."""
    tried: int = 1
    """How many tries it took to get here."""


class TimeOver(NovitoraError):
    """The time of the whole call is over. Only inside the library: the caller gets an ``APITimeoutError``."""

    told_as = "APITimeoutError"

    def __init__(self) -> None:
        super().__init__("")
        ends_as("late", self)


class Total:
    """The clock of a call with ``max_total``."""

    def __init__(self, seconds: object) -> None:
        if not is_number(seconds) or not 0 < seconds < math.inf:
            raise NovitoraError("max_total is a number of seconds, more than 0.")
        self.seconds = seconds
        self.end = monotonic() + seconds
        self.request: Optional[Mapping[str, Any]] = None
        """What was on its way when an async call was over, for ``error_report()``."""

    def left(self) -> float:
        return max(0.0, self.end - monotonic())

    def is_over(self) -> bool:
        """After a wait. Windows can end one a step of its timer, 16 ms, before its time."""
        return self.left() < 0.03

    def error(self, over: TimeOver) -> APITimeoutError:
        """What the caller gets, with all that is known."""
        more = f" {over}" if str(over) else ""
        late = APITimeoutError(f"The {self.seconds:g} seconds of `max_total` are over.{more}")
        late.__dict__.update(over.__dict__)
        late._request = late._request or self.request
        return late


class Broken(Exception):
    """The connection broke, or something else than the API answered: nobody knows whether the request got there."""


class Late(Broken):
    """The time of the request was over."""


class Secret:
    """The API key. Many programs log the variables of an error, so it does not show itself."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return "<API key>"


@dataclass
class Send:
    """One request. Gives its ``Answer``, or raises ``Broken``."""

    method: str
    url: str = field(repr=False)
    headers: Dict[str, str] = field(repr=False)
    key: Optional[Secret]
    """For the API's own address only."""
    content: Union[bytes, Body, None] = field(repr=False)
    timeout: float
    stream: bool
    leaves: Callable[[], None] = field(repr=False)
    """Called when it goes out. When the time of the whole call is over before, it never does."""
    is_answered: bool = False
    """True as soon as the answer has begun."""


@dataclass
class Sleep:
    seconds: float


@dataclass
class Ask:
    """Calls a function of the user's, which may be ``async`` in the async client."""

    function: Callable[[], Any]


@dataclass
class Work:
    """Calls a function that may have to wait for a disk or a stream. The async client does it in a thread, so that
    everything else goes on."""

    function: Callable[[], Any] = field(repr=False)


@dataclass
class Read:
    """The next bytes of a stream of the caller's. ``function`` gives them, or with ``async`` something to wait for."""

    function: Callable[[], Any] = field(repr=False)
    is_async: bool


@dataclass
class NextChunk:
    """The next bytes of an open response, or None at its end."""

    chunks: Any


@dataclass
class Close:
    response: Any


@dataclass
class Gated:
    """A flow that sends a part of a file. Only a few of a client's run at the same time."""

    flow: Flow[Any]


@dataclass
class Locked:
    """A flow that only one at a time may run. ``holder`` has a ``lock``, which the runner makes."""

    holder: Any = field(repr=False)
    flow: Flow[Any]


@dataclass
class Within:
    """A flow that has to end in time, whatever it is doing."""

    total: Total
    flow: Flow[Any]


@dataclass
class All:
    """Runs flows, a few at the same time. They keep their results and their errors themselves."""

    flows: Sequence[Flow[None]]


Step = Union[Send, Sleep, Ask, Work, Read, NextChunk, Close, Gated, Locked, Within, All]
Flow = Generator[Step, Any, T]


def within(options: RequestOptions, work: Callable[[RequestOptions, float], Flow[T]]) -> Flow[T]:
    """Does the work within ``max_total``, when there is one. The work gets options without it, and when its time is
    over."""
    own = cast(RequestOptions, {name: value for name, value in options.items() if name != "max_total"})
    seconds = options.get("max_total")
    if seconds is None:
        return (yield from work(own, math.inf))
    total = Total(seconds)
    return (yield Within(total, work(own, total.end)))


def segment(value: str) -> str:
    """One part of an address."""
    if isinstance(cast(object, value), str) and value not in ("", ".", ".."):
        with suppress(UnicodeEncodeError):  # half a letter, which no address can hold
            return quote(value, safe="")
    raise NovitoraError(f"This is not an id or a name: {value!r}")


def pause_before(tried: int, headers: Optional[Mapping[str, str]] = None, is_patient: bool = False) -> Optional[float]:
    """Seconds until the next try, or None when the caller has to decide. ``tried`` counts from 1. Whoever is patient
    looks at the whole time instead of at one pause."""
    asked = None if headers is None else retry_after_seconds(headers)
    if asked is not None:
        least = max(1, asked)  # "at once" would only make a storm of tries
        # A bit more by chance, never less: many callers told the same second must not all come back in it.
        return None if asked > LONGEST_PAUSE and not is_patient else least + random.random() * max(0.25, least / 10)  # noqa: S311
    return PAUSES[min(tried, len(PAUSES)) - 1] * (0.75 + random.random() / 2)  # noqa: S311


def is_number(value: object) -> TypeGuard[float]:
    """True and False are none, although Python counts them as 1 and 0."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def check_timeout(value: object) -> float:
    if not is_number(value) or not 0 < value < math.inf:
        raise NovitoraError("timeout is a number of seconds, more than 0.")
    return value


def keyed(key: Optional[str], flow: Flow[T]) -> Flow[T]:
    """Does a piece of work, and puts its repeat key on the error when it fails."""
    try:
        return (yield from flow)
    except NovitoraError as error:
        if key is not None:
            error.idempotency_key = key
        raise


def new_repeat_key() -> str:
    """A repeat key for one piece of work that has none."""
    return f"sdk-{uuid.uuid4()}"


def check_repeat_key(key: str) -> str:
    """An empty key is a slip (a variable that was not set), and without a key a repeat would cost twice."""
    if not isinstance(cast(object, key), str) or not re.fullmatch(r"[\x20-\x7e]{1,255}", key) or not key.strip():
        raise NovitoraError("idempotency_key has to be 1 to 255 plain characters (ASCII).")
    return key


def upload_key(key: str, field: str, place: int) -> str:
    """The key of an upload: made from the work's own key, the field, and the file's place in it."""
    text = json.dumps([key, field, place], separators=(",", ":"), ensure_ascii=False)
    return f"sdk-{hashlib.sha256(text.encode(errors='replace')).hexdigest()}"


def surroundings() -> str:
    """The language and the system, such as ``CPython/3.14.1; linux x86_64``: a fault can be in one of them alone."""
    language = f"{platform.python_implementation()}/{platform.python_version()}"
    return f"{language}; {sys.platform} {platform.machine()}"


def leads_up(path: str) -> bool:
    """Whether an address that begins with a slash leaves the folder it is put behind, however it is read: for some
    programs a backslash is a slash too, and two slashes are one."""
    path = re.sub("%2e", ".", re.split("[?#]", path)[0], flags=re.IGNORECASE)
    for parts in (path.split("/"), re.split(r"[/\\]", path)):
        depth = 0
        for part in parts:
            depth += -1 if part == ".." else part not in ("", ".")
            if depth < 0:
                return True
    return False


class Settings:
    """What a client was made with."""

    def __init__(
        self,
        api_key: Optional[ApiKey],
        base_url: Optional[str],
        timeout: Optional[float],
        retries: bool,
        headers: Optional[Mapping[str, str]],
        user_agent: Optional[str],
        telemetry: bool,
        on_event: Optional[OnEvent] = None,
    ) -> None:
        # An empty `base_url` is refused below: it is a setting that is missing, and would send the key to our address.
        usual = os.environ.get("NOVITORA_BASE_URL", "").strip() or DEFAULT_BASE_URL
        address = usual if base_url is None else base_url
        # The docs write addresses with /v1 at the end, and every path here begins with it.
        address = re.sub(r"/v1\Z", "", address.rstrip("/"))
        # Ours with http:// is a slip, and would send the key in the open.
        self.base_url = re.sub(r"\Ahttp:(?=//([^/]+\.)?novitora\.com([:/]|\Z))", "https:", address, flags=re.IGNORECASE)
        if not ADDRESS.fullmatch(self.base_url):
            # Without the address: it may have a password in it.
            raise NovitoraError(
                "base_url has to be a whole address, such as https://gateway.example.com/novitora, "
                "without a name or a password in it."
            )
        self.timeout = DEFAULT_TIMEOUT if timeout is None else check_timeout(timeout)
        self.retries = retries
        self.headers = lower(headers)
        self.user_agent = " ".join(filter(None, [user_agent, f"novitora-python/{__version__} ({surroundings()})"]))
        self.calls = LastCalls(telemetry)
        api_key = os.environ.get("NOVITORA_API_KEY") if api_key is None else api_key
        self.api_key = api_key if callable(api_key) else self.checked_key(api_key)
        self.events = Events(on_event)
        self.told: Optional[Told] = None
        """The piece of work that these settings belong to, when somebody wants to know what happens in it."""

    def begin(self) -> Settings:
        """The settings for a call of one method, so that all requests it makes have the same number in the events."""
        told = None if self.told else self.events.open()
        if told is None:
            return self
        own = copy.copy(self)
        own.told = told
        return own

    def checked_key(self, text: object) -> Optional[Secret]:
        if text is not None and not isinstance(text, str):
            raise NovitoraError("`api_key` is a text, or a function that gives one.")
        key = (text or "").strip()
        # Without the key: an error is often kept in a log.
        if re.search(r"[^\x21-\x7e]", key):
            raise NovitoraError("The API key has a space, a line break or another character that no key has.")
        # The only thing the library reads in a key: this kind works in a customer's own network, nowhere else.
        if re.match(r"nvt_[a-z0-9]+_self_", key) and self.base_url == DEFAULT_BASE_URL:
            raise NovitoraError(
                "This key belongs to an API in your own network: pass its address as `base_url` "
                "or set NOVITORA_BASE_URL."
            )
        return Secret(key) if key else None

    def key(self) -> Flow[Secret]:
        given = self.api_key
        key = self.checked_key((yield Ask(given))) if callable(given) else given
        if key is None:
            raise NovitoraError(
                "There is no API key: pass `api_key` or set NOVITORA_API_KEY. "
                "Make one at https://novitora.com/account/api-keys."
            )
        return key

    def repeats(self, options: RequestOptions) -> bool:
        """False when the caller has switched repeats off."""
        given = options.get("retries")
        return self.retries if given is None else given

    def address(self, call: Call) -> Tuple[str, bool]:
        whole = re.match(r"https?://", call.path, re.IGNORECASE) is not None
        url = call.path if whole else f"{self.base_url}/{call.path.lstrip('/')}"
        query = [(name, plain(value)) for name, value in call.query.items() if value is not None]
        return (f"{url}{'&' if '?' in url else '?'}{urlencode(query, errors='replace')}" if query else url), not whole

    def link(self, given: object) -> str:
        """The address of an upload or a result, as the API gave it. Whoever knows it has the file, so no error quotes
        it. One with plain http counts too: an API in a network of its own can have a storage like that."""
        if isinstance(given, str):
            # One of the API's own begins with a slash, and leads to no place above the API.
            if re.match(r"/(?!/)", given) and not leads_up(given):
                return given
            with suppress(ValueError):  # `port` says it too
                link = urlsplit(given if re.match(r"https?://", given, re.IGNORECASE) else "")
                if link.hostname and "@" not in link.netloc and link.port != 0:
                    return given
        raise NovitoraError("The API gave an address for a file that cannot be used.")

    def warn(self, call: Call, headers: Mapping[str, str]) -> None:
        """Says once that something in a kind of call is outdated, or this version of the library as a whole."""
        if not headers.get("deprecation"):
            return
        kind = f"{call.method} {re.sub(r'/[a-z]+_[A-Za-z0-9]+(?=/|$)', '/{id}', call.path.split('?')[0])}"
        link = re.search(
            r'<(https://[^<>\s]+)>;[^,]*\brel="?deprecation\b', headers.get("link", "")[:2000], re.IGNORECASE
        )
        page = link[1] if link else CHANGELOG
        # A page of its own is about one thing, whatever call it comes with.
        thing = kind if page == CHANGELOG else page
        if thing in warned:
            return
        warned.add(thing)
        end = f" and stops working on {headers['sunset']}" if headers.get("sunset") else ""
        log.warning(
            "Novitora: something in %s is outdated%s. See %s. It was sent by %s.",
            *map(one_line, (kind, end, page, self.user_agent)),
        )


def lower(headers: Optional[Mapping[str, str]]) -> Dict[str, str]:
    return {name.lower(): str(value) for name, value in (headers or {}).items()}


def plain(value: object) -> str:
    """A value as text, the same in an address and in a form."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return ",".join(plain(one) for one in cast(List[object], value))
    return str(value)


def checked(options: RequestOptions) -> RequestOptions:
    """The caller's options, once it is sure that they can be used."""
    if unknown := set(options) - set(RequestOptions.__annotations__):
        raise TypeError(f"There is no option called {', '.join(sorted(unknown))}.")
    if (timeout := options.get("timeout")) is not None:
        check_timeout(timeout)
    if (key := options.get("idempotency_key")) is not None:
        check_repeat_key(key)
    return options


def json_of(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError) as error:
        raise NovitoraError(
            "A field has something in it that cannot be sent as JSON, such as itself or a set."
        ) from error


def body_of(call: Call) -> Union[bytes, Body, None]:
    return call.body if call.json is None else json_of(call.json).encode(errors="replace")


def text_of(answer: Answer) -> str:
    return answer.content.decode(errors="replace")


def read_object(answer: Answer, may_be_empty: bool = False) -> Any:
    """The API answers with an object, or where it has nothing to say, as after a DELETE, with 204 and nothing. Anything
    else comes from something in between, such as the sign-in page of a network, and nobody knows whether the request
    ever got there."""
    if answer.status == 204 and may_be_empty:
        return None
    try:
        found = json.loads(answer.content)
    except (ValueError, RecursionError):
        found = None
    if not isinstance(found, dict):
        raise Broken(f"this came instead of the API's answer: {quoted(text_of(answer))}")
    return cast(Any, found)


def read_error(answer: Answer) -> Any:
    """The body of an error: JSON when it can be read as that, text otherwise."""
    try:
        return json.loads(answer.content)
    except (ValueError, RecursionError):
        return text_of(answer) or None


def send(
    settings: Settings, call: Call, options: RequestOptions, read: Callable[[Answer], T], stream: bool = False
) -> Flow[T]:
    """Sends a request, reads its answer with ``read``, and repeats both when that is safe: three tries in all."""
    given = checked(options)
    if given.get("max_total") is not None:
        return (yield from within(given, lambda own, _: send(settings, call, own, read, stream)))
    # One key for the call as a whole, so all its tries are the same piece of work.
    key = (given.get("idempotency_key") or new_repeat_key()) if call.takes_key else None
    watch = call.watch or Watch(settings.begin().told)

    def watched(read: Callable[[Answer], T]) -> Flow[T]:
        try:
            return (yield from keyed(key, tries_of(settings, call, given, read, stream, key, watch)))
        except BaseException as error:
            if not call.watch:
                watch.end(error=error)
            raise

    if call.is_step:
        return (yield from watched(read))

    request_id: Optional[str] = None

    def noting(answer: Answer) -> T:
        nonlocal request_id
        request_id = answer.headers.get("request-id")
        return read(answer)

    end = settings.calls.begin(kind_of(call))
    try:
        result = yield from watched(noting)
    except BaseException as error:
        end(error, request_id)
        raise
    end("ok", request_id)
    return result


def kind_of(call: Call) -> Kind:
    is_start = call.method == "POST" and re.fullmatch(r"/v1/(tools|batches)/[^/]+", call.path)
    return "start" if is_start else "other"


def tries_of(
    settings: Settings,
    call: Call,
    options: RequestOptions,
    read: Callable[[Answer], T],
    stream: bool,
    key: Optional[str],
    watch: Watch,
) -> Flow[T]:
    url, own = settings.address(call)
    headers = {**settings.headers, **lower(options.get("headers"))} if own else {}
    headers.update(lower(call.headers))
    if call.json is not None:
        headers["content-type"] = "application/json"
    if key is not None:
        headers["idempotency-key"] = key
    headers["user-agent"] = settings.user_agent
    for name, value in headers.items():
        if not HEADER.fullmatch(f"{name}:{value}"):
            raise NovitoraError(f"The header {name!r} has a character that no header can hold.")
    limit = (options.get("timeout") or settings.timeout) + call.hold
    if call.body is not None:
        limit += call.body.size / SLOWEST_BYTES_PER_SECOND
    limit = min(limit, LONGEST_TIMEOUT)
    tries = TRIES if settings.repeats(options) else 1
    always = call.takes_key or not call.only_refused

    # Only where the key goes: no other address hears which try this is, or how the calls before it ended.
    tells = own and call.auth

    began = monotonic()
    may_be_done = False  # by a try whose answer got lost
    tried = 0
    sent = call.attempt - 1
    while True:
        tried += 1
        sent += 1
        secret = (yield from settings.key()) if own and call.auth else None
        body = body_of(call)  # before the next line: what cannot be sent takes nothing with it
        told = settings.calls.take() if tells else []
        ours = {"novitora-last-call": ", ".join(told)} if told else {}
        if tells and sent > 1:
            ours["novitora-attempt"] = str(min(sent, 99))
        # A redirect is never followed: it would take the key to wherever it leads.
        leaves = partial(watch.sent, call.method, call.path if own else "", url)
        sending = Send(call.method, url, {**headers, **ours}, secret, body, limit, stream, leaves)
        try:
            answer: Answer = yield sending
            if secret and len(secret.text) >= 8:
                # A server that shows what it was sent would show the key as well.
                answer.content = answer.content.replace(secret.text.encode(), b"[API key]")
            if own:
                settings.warn(call, answer.headers)
            if 200 <= answer.status < 300:
                answer.tried = tried
                result = read(answer)
                if not call.watch:
                    watch.end(answer)
                return result
        except Broken as broken:
            # What ran out of time has most likely arrived, and nothing is told twice.
            if not sending.is_answered and not isinstance(broken, Late):
                settings.calls.give_back(told)
            if not always or tried >= tries:
                cause = broken.__cause__ or broken
                # No more of the address: whoever knows a link to a result has the file.
                host = re.sub(r"^https?://([^/?#]*@)?([^/?#]*).*", r"\2", url, flags=re.IGNORECASE | re.DOTALL)
                if isinstance(broken, Late):
                    raise APITimeoutError(f"{host} did not answer within {round(limit, 3):g} seconds.") from cause
                raise APIConnectionError(f"The connection to {host} failed: {broken}") from cause
            may_be_done = True
            pause = cast(float, pause_before(tried))
            watch.again(broken, pause, isinstance(broken, Late))
        else:
            status = answer.status
            if status == 404 and call.method == "DELETE" and may_be_done:
                watch.end(answer)
                return cast(T, None)
            problem = make_api_error(status, read_error(answer), answer.headers)
            may_be_done = may_be_done or is_broken(status)
            refused = did_nothing(status)
            again = refused or ((is_broken(status) or (status == 409 and problem.retryable)) and always)
            pause = None
            if refused and call.patient and tries > 1 and retry_after_seconds(answer.headers) is not None:
                pause = cast(float, pause_before(tried, answer.headers, is_patient=True))
                if monotonic() - began + pause < PATIENCE:
                    tried -= 1  # it counts as no try
                else:
                    pause = None
            elif again and tried < tries:
                pause = pause_before(tried, answer.headers)
            if pause is None:
                raise problem
            watch.again(problem, pause)
        left = pause
        while left > 0:
            if call.patient and not call.patient():
                raise NovitoraError("Another file could not be sent, so this one is not sent either.")
            step = min(left, 1.0) if call.patient else left
            yield Sleep(step)
            left -= step


def send_json(settings: Settings, call: Call, options: RequestOptions) -> Flow[Any]:
    """A request whose answer is JSON, or nothing."""
    may_be_empty = call.may_be_empty or call.method == "DELETE"
    return send(settings, call, options, lambda answer: read_object(answer, may_be_empty))
