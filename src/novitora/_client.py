# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import math
import re
import ssl
from time import monotonic
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    List,
    Literal,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
    Union,
    Unpack,
    cast,
    overload,
)

from ._download import AsyncDownload, Download, DownloadSource, open_download
from ._errors import (
    APIConnectionError,
    APIError,
    APITimeoutError,
    JobFailedError,
    JobWarningError,
    NovitoraError,
    retry_after_seconds,
)
from ._events import OnEvent, Watch
from ._files import LocalFile, Opened, is_file, open_file, prepare_batch, prepare_input, send_file, send_stream
from ._resources import (
    Account,
    AsyncAccount,
    AsyncBatches,
    AsyncDeliveries,
    AsyncFiles,
    AsyncFonts,
    AsyncFormats,
    AsyncJobs,
    AsyncPasses,
    AsyncTools,
    AsyncWebhooks,
    Batches,
    Deliveries,
    Files,
    Fonts,
    Formats,
    Jobs,
    Passes,
    Tools,
    Webhooks,
)
from ._runners import AsyncRunner, Runner, quiet
from ._steps import (
    LONGEST_PAUSE,
    LONGEST_TIMEOUT,
    PATIENCE,
    Answer,
    ApiKey,
    Call,
    Flow,
    RequestOptions,
    Settings,
    Sleep,
    Work,
    checked,
    is_number,
    keyed,
    new_repeat_key,
    pause_before,
    read_object,
    segment,
    send,
    send_json,
    within,
)
from ._streams import StreamFile
from ._then_delete import remember

if TYPE_CHECKING:
    from . import types as t
    from ._tools import (
        AsyncRun,
        AsyncRunBatch,
        AsyncStart,
        AsyncStartBatch,
        Run,
        RunBatch,
        Start,
        StartBatch,
    )

D = TypeVar("D")
Update = Optional[Callable[[Any], object]]
Warnings = Union[bool, Sequence[str]]

HOLD = 25
"""Seconds the API holds an answer. Many proxies hang up after 30."""
GRACE = 10
"""A waiting read may take this many seconds longer than it was asked to wait."""
JOB_ENDS = ("succeeded", "failed", "canceled")
BATCH_ENDS = ("finished", "canceled")


def has_ended(job: Mapping[str, Any]) -> bool:
    """True when the job or the batch has ended. A state that you do not know means: not yet."""
    kind = str(job.get("id")).partition("_")[0]
    status = job.get("status")
    return (kind != "batch" and status in JOB_ENDS) or (kind != "job" and status in BATCH_ENDS)


def deadline(max_wait: Optional[float]) -> float:
    if max_wait is None:
        return math.inf
    if not is_number(max_wait) or not max_wait >= 0:
        raise NovitoraError("max_wait is a number of seconds, 0 or more.")
    return monotonic() + max_wait


def run_flow(
    settings: Settings,
    tool: str,
    input: Mapping[str, Any],
    max_wait: Optional[float],
    on_update: Update,
    fail_on_warnings: Warnings,
    options: RequestOptions,
) -> Flow[Any]:
    until = deadline(max_wait)
    check_warnings(fail_on_warnings)
    settings = settings.begin()
    given = checked(options)
    key = given.get("idempotency_key") or new_repeat_key()

    def work(own: RequestOptions, end: float) -> Flow[Any]:
        job = yield from start_flow(settings, tool, input, {**own, "idempotency_key": key}, until, end)
        if on_update:
            on_update(job)
        return (yield from wait_job_flow(settings, job, until, on_update, fail_on_warnings, own, end))

    flow = within(given, lambda own, end: keyed(key, work(own, end)))
    return (yield from (settings.told.run(tool, flow) if settings.told else flow))


def check_warnings(chosen: object) -> None:
    """Refuses what cannot be meant, before anything is sent."""
    if isinstance(chosen, bool):
        return
    if not isinstance(chosen, (list, tuple, set, frozenset)):
        raise NovitoraError('fail_on_warnings is True, or a list of codes such as ["font_replaced"].')


def start_flow(
    settings: Settings,
    tool: str,
    input: Mapping[str, Any],
    options: RequestOptions,
    until: float,
    end: float = math.inf,
) -> Flow[t.Job]:
    """The answer may wait for the end of the job, as long as there is time until then and until ``end``."""
    settings = settings.begin()
    given = checked(options)
    if not isinstance(cast(object, input), Mapping):
        raise NovitoraError("The second value is a dict with the tool's fields.")
    path = f"/v1/tools/{segment(tool)}"
    key = given.get("idempotency_key") or new_repeat_key()

    def work(own: RequestOptions, own_end: float) -> Flow[t.Job]:
        content, sent = yield from prepare_input(settings, input, key, own)
        # Of what the uploads have left over. A second less than all of it, so that the job is known before the end.
        hold = int(max(0, min(HOLD, until - monotonic(), min(end, own_end) - 1 - monotonic())))
        call = Call("POST", path, query={"wait": hold} if hold else {}, hold=hold, takes_key=True, **content)
        job = yield from send_json(settings, call, {**own, "idempotency_key": key})
        remember(job.get("id"), sent)
        if settings.told:
            settings.told.status(job)
        return job

    return (yield from within(given, lambda own, own_end: keyed(key, work(own, own_end))))


def wait_job_flow(
    settings: Settings,
    job: Union[Mapping[str, Any], str],
    until: float,
    on_update: Update,
    fail_on_warnings: Warnings,
    options: RequestOptions,
    end: float = math.inf,
) -> Flow[Any]:
    check_warnings(fail_on_warnings)
    known = yield from wait_flow(settings, "job", job, until, on_update, options, end)
    if not has_ended(known):
        return known
    if known.get("status") != "succeeded":
        raise JobFailedError(known)
    warnings: List[t.JobWarning] = (known.get("warnings") or []) if fail_on_warnings else []
    if not isinstance(fail_on_warnings, bool):
        warnings = [one for one in warnings if one.get("code") in fail_on_warnings]
    if warnings:
        raise JobWarningError(known, warnings)
    return known


def run_batch_flow(
    settings: Settings,
    tool: str,
    input: Mapping[str, Any],
    max_wait: Optional[float],
    on_update: Update,
    options: RequestOptions,
) -> Flow[Any]:
    until = deadline(max_wait)
    settings = settings.begin()
    given = checked(options)
    key = given.get("idempotency_key") or new_repeat_key()

    def work(own: RequestOptions, end: float) -> Flow[Any]:
        batch = yield from start_batch_flow(settings, tool, input, {**own, "idempotency_key": key})
        if on_update:
            on_update(batch)
        return (yield from wait_flow(settings, "batch", batch, until, on_update, own, end))

    flow = within(given, lambda own, end: keyed(key, work(own, end)))
    return (yield from (settings.told.run(tool, flow) if settings.told else flow))


def start_batch_flow(settings: Settings, tool: str, input: Mapping[str, Any], options: RequestOptions) -> Flow[t.Batch]:
    settings = settings.begin()
    given = checked(options)
    if not isinstance(cast(object, input), Mapping):
        raise NovitoraError("The second value is a dict with `files` and the tool's options, or with `jobs`.")
    path = f"/v1/batches/{segment(tool)}"
    key = given.get("idempotency_key") or new_repeat_key()

    def work(own: RequestOptions) -> Flow[t.Batch]:
        fields, sent = yield from prepare_batch(settings, input, key, own)
        call = Call("POST", path, json=fields, takes_key=True, patient=lambda: True)
        batch = yield from send_json(settings, call, {**own, "idempotency_key": key})
        remember(batch.get("id"), sent)
        if settings.told:
            settings.told.status(batch)
        return batch

    return (yield from within(given, lambda own, _: keyed(key, work(own))))


def wait_flow(
    settings: Settings,
    kind: Literal["job", "batch"],
    thing: Union[Mapping[str, Any], str],
    until: float,
    on_update: Update,
    options: RequestOptions,
    end: float = math.inf,
) -> Flow[Any]:
    """Waits until it has ended, or until the caller's time is over, and gives it as it is then."""
    if options.get("max_total") is not None:

        def again(own: RequestOptions, end: float) -> Flow[Any]:
            return wait_flow(settings, kind, thing, until, on_update, own, end)

        return (yield from within(options, again))
    asking = ask_until(settings, kind, thing, until, on_update, options, end)
    if isinstance(thing, Mapping) and "status" in thing and (has_ended(thing) or until <= monotonic()):
        return (yield from asking)  # nothing to ask, so this is no call
    return (yield from settings.calls.follow("wait", asking))


def ask_until(
    settings: Settings,
    kind: Literal["job", "batch"],
    thing: Union[Mapping[str, Any], str],
    until: float,
    on_update: Update,
    options: RequestOptions,
    end: float,
) -> Flow[Any]:
    if not isinstance(cast(object, thing), str) and not (isinstance(cast(object, thing), Mapping) and "id" in thing):
        raise NovitoraError(f"wait() takes a {kind}, or its id.")
    known: Optional[Mapping[str, Any]] = None if isinstance(thing, str) or "status" not in thing else thing
    id = thing if isinstance(thing, str) else thing["id"]
    path = f"/v1/{'jobs' if kind == 'job' else 'batches'}/{segment(id)}"
    own = checked(options)
    settings = settings.begin()
    watch: Optional[Watch] = None
    failure: Optional[Exception] = None
    heard = monotonic()
    failed = 0
    holds = True
    try:
        while known is None or not has_ended(known):
            asked = monotonic()
            left = until - asked
            if known is not None and left <= 0:
                return known
            # A second less than what is left, so that the answer is here before the time is over.
            hold = max(0, int(min(HOLD, left - 1, end - asked - 1))) if holds else 0
            limit = min(hold + GRACE, left)
            query = {"wait": hold} if hold else {}
            watch = watch or Watch(settings.told)
            call = Call("GET", path, query=query, attempt=failed + 1, is_step=True, watch=watch)
            # Sent once: the repeats are counted here. A job that nobody has read yet is read once in any case.
            once: RequestOptions = {
                **own,
                "retries": False,
                "timeout": max(limit, GRACE) if known is None else limit,
            }
            try:
                known, pause, answered = yield from send(settings, call, once, read_thing)
                watch.end(answered)
                watch = None
            except (APIError, APIConnectionError) as error:
                # The time that ran out is the caller's, so this is no break: also not where a break is an error.
                if known is not None and limit == left and isinstance(error, APITimeoutError):
                    watch.end(error=error)
                    return known
                answer = error if isinstance(error, APIError) else None
                if (answer and not answer.retryable) or not settings.repeats(own):
                    raise
                # Something on the way does not let an answer wait. From here on the API says when to come back.
                holds = holds and answer is not None
                failed += 1
                # The job goes on meanwhile, and it is paid. So a pause of more than a minute is waited out here too.
                pause = pause_before(failed, answer.headers if answer else None)
                if pause is None:
                    pause = cast(float, cast(APIError, answer).retry_after)
                # Whoever set a time gets the job when it is over, as it was when it was last read.
                is_open = until == math.inf
                if (is_open or known is None) and monotonic() + pause >= (heard + PATIENCE if is_open else until):
                    raise
                failure = error
                if monotonic() + pause < until:
                    watch.again(error, pause)
                else:
                    watch.end(error=error)  # there is no next try
                    watch = None
            else:
                heard = monotonic()
                failed = 0
                if settings.told:
                    settings.told.status(known)
                if on_update:
                    on_update(known)
                if has_ended(known):
                    break
                # Also a server that answers at once and names no pause is not asked more than once a second.
                pause = max(pause, 1 - (monotonic() - asked), 0)
            yield Sleep(min(pause, max(0, until - monotonic()), LONGEST_TIMEOUT))
    except BaseException as error:
        if watch:
            watch.end(error=error)
        # So that whoever catches it can wait on.
        if isinstance(error, NovitoraError) and getattr(error, kind) is None:
            setattr(error, kind, known or {"id": id})  # not read yet, but it is there and paid
        raise
    finally:
        if watch:
            watch.end(error=failure)  # the caller's time was over
    return known


def read_thing(answer: Answer) -> Tuple[Mapping[str, Any], float, Answer]:
    return read_object(answer), min(retry_after_seconds(answer.headers) or 0, LONGEST_PAUSE), answer


def upload_flow(settings: Settings, file: LocalFile, options: RequestOptions) -> Flow[Any]:
    given = checked(options)
    if not is_file(file):
        raise NovitoraError('files.upload() takes a file: from_path("…"), bytes, or a file that was opened with "rb".')
    key = given.get("idempotency_key") or new_repeat_key()

    def work(own: RequestOptions) -> Flow[Any]:
        if isinstance(file, StreamFile):
            file.claim(object())
            return (yield from send_stream(settings, file, key, own))
        opened: Opened = yield Work(lambda: open_file(file, "file"))
        return (yield from send_file(settings, opened, key, own))

    return (yield from within(given, lambda own, _: keyed(key, work(own))))


def add_font_flow(settings: Settings, input: Mapping[str, Any], options: RequestOptions) -> Flow[t.Font]:
    settings = settings.begin()
    given = checked(options)
    key = given.get("idempotency_key") or new_repeat_key()

    def work(own: RequestOptions) -> Flow[t.Font]:
        content, _ = yield from prepare_input(settings, input, key, own)
        call = Call("POST", "/v1/fonts", takes_key=True, **content)
        return (yield from send_json(settings, call, {**own, "idempotency_key": key}))

    return (yield from within(given, lambda own, _: keyed(key, work(own))))


def any_call(method: str, path: str, query: Optional[Mapping[str, Any]], json: Any, options: RequestOptions) -> Call:
    if not isinstance(cast(object, method), str) or not re.fullmatch("[A-Za-z_-]+", method):
        raise NovitoraError("The method is a text, such as GET.")
    if not isinstance(cast(object, path), str) or not path.startswith("/") or path.startswith("//"):
        raise NovitoraError("The path has to begin with /, such as /v1/jobs.")
    return Call(
        method.upper(),
        path,
        query=query or {},
        json=json,
        takes_key=options.get("idempotency_key") is not None,
        only_refused=method.upper() not in ("GET", "PUT", "DELETE"),
        may_be_empty=True,
    )


@quiet
class BatchesWithRun(Batches):
    """The calls for batches, and those that start one and wait for it."""

    if TYPE_CHECKING:
        run: RunBatch
        start: StartBatch
    else:

        def run(self, tool, input, *, max_wait=None, on_update=None, **options):
            """Runs a tool on up to 1,000 files and waits until all of them are done, however long that takes. ``files``
            takes what ``file`` takes in ``run()``; those on this machine are sent first, a few at a time.

            A file that fails is no error: ``counts`` and ``failures`` of the batch say how it went, also when it was
            canceled. An exception means that the batch could not start, or that nobody can tell. With ``max_wait``
            (seconds) you get the unfinished batch when that time is over, so look at its ``status``. ``on_update`` is
            called with the batch each time it was read.
            """
            flow = run_batch_flow(self._client.settings, tool, input, max_wait, on_update, options)
            del input, options  # see `without_our_way`
            return self._client.run(flow)

        def start(self, tool, input, **options):
            """Starts a batch and gives it at once, when its files are sent. ``wait(batch)`` waits for it later."""
            flow = start_batch_flow(self._client.settings, tool, input, options)
            del input, options
            return self._client.run(flow)

    def wait(
        self,
        batch: Union[t.Batch, str],
        *,
        max_wait: Optional[float] = None,
        on_update: Optional[Callable[[t.Batch], object]] = None,
        **options: Unpack[RequestOptions],
    ) -> t.Batch:
        """Waits for a batch, given as it is or by its id, also from another program. The same rules as ``run()``."""
        until = deadline(max_wait)
        return self._client.run(wait_flow(self._client.settings, "batch", batch, until, on_update, options))


@quiet
class AsyncBatchesWithRun(AsyncBatches):
    """The calls for batches, and those that start one and wait for it."""

    if TYPE_CHECKING:
        run: AsyncRunBatch
        start: AsyncStartBatch
    else:

        async def run(self, tool, input, *, max_wait=None, on_update=None, **options):
            """Runs a tool on up to 1,000 files and waits until all of them are done, however long that takes. ``files``
            takes what ``file`` takes in ``run()``; those on this machine are sent first, a few at a time.

            A file that fails is no error: ``counts`` and ``failures`` of the batch say how it went, also when it was
            canceled. An exception means that the batch could not start, or that nobody can tell. With ``max_wait``
            (seconds) you get the unfinished batch when that time is over, so look at its ``status``. ``on_update`` is
            called with the batch each time it was read.
            """
            flow = run_batch_flow(self._client.settings, tool, input, max_wait, on_update, options)
            del input, options
            return await self._client.run(flow)

        async def start(self, tool, input, **options):
            """Starts a batch and gives it at once, when its files are sent. ``wait(batch)`` waits for it later."""
            flow = start_batch_flow(self._client.settings, tool, input, options)
            del input, options
            return await self._client.run(flow)

    async def wait(
        self,
        batch: Union[t.Batch, str],
        *,
        max_wait: Optional[float] = None,
        on_update: Optional[Callable[[t.Batch], object]] = None,
        **options: Unpack[RequestOptions],
    ) -> t.Batch:
        """Waits for a batch, given as it is or by its id, also from another program. The same rules as ``run()``."""
        until = deadline(max_wait)
        return await self._client.run(wait_flow(self._client.settings, "batch", batch, until, on_update, options))


@quiet
class FilesWithUpload(Files):
    """The calls for files, and ``upload``, which makes several of them."""

    def upload(self, file: LocalFile, **options: Unpack[RequestOptions]) -> t.FileObject:
        """Sends a file once, to use it in several tools. For one tool you do not need this: ``run()`` sends files
        itself."""
        return self._client.run(upload_flow(self._client.settings, file, options))


@quiet
class AsyncFilesWithUpload(AsyncFiles):
    """The calls for files, and ``upload``, which makes several of them."""

    async def upload(self, file: LocalFile, **options: Unpack[RequestOptions]) -> t.FileObject:
        """Sends a file once, to use it in several tools. For one tool you do not need this: ``run()`` sends files
        itself."""
        return await self._client.run(upload_flow(self._client.settings, file, options))


@quiet
class FontsWithAdd(Fonts):
    """The calls for the fonts of your team, and ``add``, which takes the font itself too."""

    def add(self, input: t.FontInput, **options: Unpack[RequestOptions]) -> t.Font:
        """Adds a font to those of your team, so that its files are drawn in it. ``"licensed": True`` is your word that
        the font's licence allows that. It takes some seconds until the font is ``ready``: read it again with
        ``get()``."""
        return self._client.run(add_font_flow(self._client.settings, input, options))


@quiet
class AsyncFontsWithAdd(AsyncFonts):
    """The calls for the fonts of your team, and ``add``, which takes the font itself too."""

    async def add(self, input: t.FontInput, **options: Unpack[RequestOptions]) -> t.Font:
        """Adds a font to those of your team, so that its files are drawn in it. ``"licensed": True`` is your word that
        the font's licence allows that. It takes some seconds until the font is ``ready``: read it again with
        ``get()``."""
        return await self._client.run(add_font_flow(self._client.settings, input, options))


@quiet
class Novitora:
    """The Novitora API.

    >>> client = Novitora()  # reads NOVITORA_API_KEY
    >>> job = client.run("convert", {"file": from_path("invoice.docx"), "to": "pdf"})
    >>> save(client.download(job), "invoice.pdf")
    """

    def __init__(
        self,
        *,
        api_key: Optional[ApiKey] = None,
        base_url: Optional[str] = None,
        timeout: Optional[float] = None,
        retries: bool = True,
        headers: Optional[Mapping[str, str]] = None,
        user_agent: Optional[str] = None,
        telemetry: bool = True,
        on_event: Optional[OnEvent] = None,
        proxy: Optional[str] = None,
        ssl_context: Optional[ssl.SSLContext] = None,
    ) -> None:
        """
        :param api_key: Your API key, or a function that gives one when it is needed (for a pass that is renewed).
            ``NOVITORA_API_KEY`` when left out. ``""`` for the calls that need none.
        :param base_url: Another address, for a proxy or a test. It may have a path. ``NOVITORA_BASE_URL``, then
            ``https://api.novitora.com``.
        :param timeout: Seconds one request may take: 60. Uploads get more by their size, waiting calls their own.
        :param retries: ``False`` never sends a request twice. Three tries in all when left out.
        :param headers: Headers for every request to the API.
        :param user_agent: Your product's name and version, such as ``my-plugin/1.2.0``.
        :param telemetry: ``False``: requests no longer say how the ones before them ended. The README names all that
            they say otherwise.
        :param on_event: Called with everything the library does: requests, repeats, progress, a job's status. What it
            raises changes nothing. The parts of a big file go in threads, and call it from those.
            ``NOVITORA_LOG=debug`` in the environment writes the same as lines, and so does ``logging`` for ``novitora``
            at the level ``DEBUG``.
        :param proxy: A proxy's address, such as ``http://proxy.example.com:8080``. When left out, the one that the
            system names (``HTTPS_PROXY``, ``NO_PROXY``). ``socks5://`` needs ``pip install "novitora[socks]"``.
        :param ssl_context: Your own ``ssl.SSLContext``, for a client certificate or other authorities. When left out,
            the system's certificates count, or those that ``SSL_CERT_FILE`` names.
        """
        self._settings = Settings(api_key, base_url, timeout, retries, headers, user_agent, telemetry, on_event)
        client = Runner(self._settings, proxy, ssl_context)
        self._client = client
        self.account = Account(client)
        self.batches = BatchesWithRun(client)
        self.deliveries = Deliveries(client)
        self.files = FilesWithUpload(client)
        self.fonts = FontsWithAdd(client)
        self.formats = Formats(client)
        self.jobs = Jobs(client)
        self.passes = Passes(client)
        self.tools = Tools(client)
        self.webhooks = Webhooks(client)

    @property
    def base_url(self) -> str:
        """The API's address."""
        return self._settings.base_url

    def close(self) -> None:
        """Closes the connections. A later call opens new ones."""
        self._client.close()

    def __enter__(self) -> Novitora:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    if TYPE_CHECKING:
        run: Run
        start: Start
    else:

        def run(self, tool, input, *, max_wait=None, on_update=None, fail_on_warnings=False, **options):
            """Runs a tool and waits for its result, however long that takes. Files are sent for you, and a repeat
            after a lost connection never makes a second job.

            Raises ``JobFailedError`` when the job failed or was canceled, with the job on the error. With ``max_wait``
            (seconds) you get the unfinished job when that time is over, so look at its ``status``. ``max_total``
            (seconds) limits all of the call, and raises. ``on_update`` is called with the job each time it was read.

            ``fail_on_warnings`` makes a warning an error: ``True`` for every one, or a list of codes, such as
            ``["signature_broken", "font_replaced"]``. You get a ``JobWarningError`` with the job on it. The job is done
            and paid, and its result can still be fetched.
            """
            flow = run_flow(self._settings, tool, input, max_wait, on_update, fail_on_warnings, options)
            del input, options
            return self._client.run(flow)

        def start(self, tool, input, **options):
            """Starts a tool and gives the job at once, usually ``queued``. ``wait(job)`` waits for it later, also from
            another program."""
            flow = start_flow(self._settings, tool, input, options, monotonic())
            del input, options
            return self._client.run(flow)

    @overload
    def wait(
        self,
        job: str,
        *,
        max_wait: Optional[float] = None,
        on_update: Optional[Callable[[t.Job], object]] = None,
        fail_on_warnings: Warnings = False,
        **options: Unpack[RequestOptions],
    ) -> t.Job: ...
    @overload
    def wait(
        self,
        job: t.JobOf[D],
        *,
        max_wait: Optional[float] = None,
        on_update: Optional[Callable[[t.Job], object]] = None,
        fail_on_warnings: Warnings = False,
        **options: Unpack[RequestOptions],
    ) -> t.JobOf[D]: ...
    def wait(
        self,
        job: Any,
        *,
        max_wait: Any = None,
        on_update: Any = None,
        fail_on_warnings: Any = False,
        **options: Unpack[RequestOptions],
    ) -> Any:
        """Waits for a job, given as it is or by its id. The same rules as ``run()``."""
        return self._client.run(
            wait_job_flow(self._settings, job, deadline(max_wait), on_update, fail_on_warnings, options)
        )

    def download(self, source: DownloadSource, **options: Unpack[RequestOptions]) -> Download:
        """Fetches a result: of a job (a ZIP when it made several files), of a batch (a ZIP) or one file.

        It uses the link, or the API itself when there is none, and goes on where it stopped when the connection breaks.
        """
        flow = open_download(self._settings, source, options)
        del source, options
        return Download(self._client, self._client.run(flow))

    def request(
        self,
        method: str,
        path: str,
        *,
        query: Optional[Mapping[str, Any]] = None,
        json: Any = None,
        **options: Unpack[RequestOptions],
    ) -> Any:
        """Any call of the API, also one that is newer than this library."""
        return self._client.json(any_call(method, path, query, json, options), options)


@quiet
class AsyncNovitora:
    """The Novitora API, for ``asyncio``. The same names as ``Novitora``.

    >>> async with AsyncNovitora() as client:  # reads NOVITORA_API_KEY
    ...     job = await client.run("convert", {"file": from_path("invoice.docx"), "to": "pdf"})
    ...     await save(client.download(job), "invoice.pdf")
    """

    def __init__(
        self,
        *,
        api_key: Optional[ApiKey] = None,
        base_url: Optional[str] = None,
        timeout: Optional[float] = None,
        retries: bool = True,
        headers: Optional[Mapping[str, str]] = None,
        user_agent: Optional[str] = None,
        telemetry: bool = True,
        on_event: Optional[OnEvent] = None,
        proxy: Optional[str] = None,
        ssl_context: Optional[ssl.SSLContext] = None,
    ) -> None:
        """
        :param api_key: Your API key, or a function that gives one when it is needed (for a pass that is renewed).
            ``NOVITORA_API_KEY`` when left out. ``""`` for the calls that need none.
        :param base_url: Another address, for a proxy or a test. It may have a path. ``NOVITORA_BASE_URL``, then
            ``https://api.novitora.com``.
        :param timeout: Seconds one request may take: 60. Uploads get more by their size, waiting calls their own.
        :param retries: ``False`` never sends a request twice. Three tries in all when left out.
        :param headers: Headers for every request to the API.
        :param user_agent: Your product's name and version, such as ``my-plugin/1.2.0``.
        :param telemetry: ``False``: requests no longer say how the ones before them ended. The README names all that
            they say otherwise.
        :param on_event: Called with everything the library does: requests, repeats, progress, a job's status. What it
            raises changes nothing. It is a plain function, not an ``async`` one. ``NOVITORA_LOG=debug`` in the
            environment writes the same as lines, and so does ``logging`` for ``novitora`` at the level ``DEBUG``.
        :param proxy: A proxy's address, such as ``http://proxy.example.com:8080``. When left out, the one that the
            system names (``HTTPS_PROXY``, ``NO_PROXY``). ``socks5://`` needs ``pip install "novitora[socks]"``.
        :param ssl_context: Your own ``ssl.SSLContext``, for a client certificate or other authorities. When left out,
            the system's certificates count, or those that ``SSL_CERT_FILE`` names.
        """
        self._settings = Settings(api_key, base_url, timeout, retries, headers, user_agent, telemetry, on_event)
        client = AsyncRunner(self._settings, proxy, ssl_context)
        self._client = client
        self.account = AsyncAccount(client)
        self.batches = AsyncBatchesWithRun(client)
        self.deliveries = AsyncDeliveries(client)
        self.files = AsyncFilesWithUpload(client)
        self.fonts = AsyncFontsWithAdd(client)
        self.formats = AsyncFormats(client)
        self.jobs = AsyncJobs(client)
        self.passes = AsyncPasses(client)
        self.tools = AsyncTools(client)
        self.webhooks = AsyncWebhooks(client)

    @property
    def base_url(self) -> str:
        """The API's address."""
        return self._settings.base_url

    async def close(self) -> None:
        """Closes the connections of this event loop. A later call opens new ones."""
        await self._client.close()

    async def __aenter__(self) -> AsyncNovitora:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    if TYPE_CHECKING:
        run: AsyncRun
        start: AsyncStart
    else:

        async def run(self, tool, input, *, max_wait=None, on_update=None, fail_on_warnings=False, **options):
            """Runs a tool and waits for its result, however long that takes. Files are sent for you, and a repeat
            after a lost connection never makes a second job.

            Raises ``JobFailedError`` when the job failed or was canceled, with the job on the error. With ``max_wait``
            (seconds) you get the unfinished job when that time is over, so look at its ``status``. ``max_total``
            (seconds) limits all of the call, and raises. ``on_update`` is called with the job each time it was read.

            ``fail_on_warnings`` makes a warning an error: ``True`` for every one, or a list of codes, such as
            ``["signature_broken", "font_replaced"]``. You get a ``JobWarningError`` with the job on it. The job is done
            and paid, and its result can still be fetched.
            """
            flow = run_flow(self._settings, tool, input, max_wait, on_update, fail_on_warnings, options)
            del input, options
            return await self._client.run(flow)

        async def start(self, tool, input, **options):
            """Starts a tool and gives the job at once, usually ``queued``. ``wait(job)`` waits for it later, also from
            another program."""
            flow = start_flow(self._settings, tool, input, options, monotonic())
            del input, options
            return await self._client.run(flow)

    @overload
    async def wait(
        self,
        job: str,
        *,
        max_wait: Optional[float] = None,
        on_update: Optional[Callable[[t.Job], object]] = None,
        fail_on_warnings: Warnings = False,
        **options: Unpack[RequestOptions],
    ) -> t.Job: ...
    @overload
    async def wait(
        self,
        job: t.JobOf[D],
        *,
        max_wait: Optional[float] = None,
        on_update: Optional[Callable[[t.Job], object]] = None,
        fail_on_warnings: Warnings = False,
        **options: Unpack[RequestOptions],
    ) -> t.JobOf[D]: ...
    async def wait(
        self,
        job: Any,
        *,
        max_wait: Any = None,
        on_update: Any = None,
        fail_on_warnings: Any = False,
        **options: Unpack[RequestOptions],
    ) -> Any:
        """Waits for a job, given as it is or by its id. The same rules as ``run()``."""
        return await self._client.run(
            wait_job_flow(self._settings, job, deadline(max_wait), on_update, fail_on_warnings, options)
        )

    async def download(self, source: DownloadSource, **options: Unpack[RequestOptions]) -> AsyncDownload:
        """Fetches a result: of a job (a ZIP when it made several files), of a batch (a ZIP) or one file.

        It uses the link, or the API itself when there is none, and goes on where it stopped when the connection breaks.
        """
        flow = open_download(self._settings, source, options)
        del source, options
        return AsyncDownload(self._client, await self._client.run(flow))

    async def request(
        self,
        method: str,
        path: str,
        *,
        query: Optional[Mapping[str, Any]] = None,
        json: Any = None,
        **options: Unpack[RequestOptions],
    ) -> Any:
        """Any call of the API, also one that is newer than this library."""
        return await self._client.json(any_call(method, path, query, json, options), options)
