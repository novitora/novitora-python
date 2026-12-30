# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import email.utils
import errno
import re
import ssl
import time
from functools import cache
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Tuple, Type, cast

from ._clean import one_line, text_in

if TYPE_CHECKING:
    from .types import Batch, Job, JobWarning


class NovitoraError(Exception):
    """Base class of every error this library raises, so one ``except`` catches them all."""

    job: Optional[Job] = None
    """The job this error is about, when one had already started. It goes on without you: ``wait(job)`` picks it up."""
    batch: Optional[Batch] = None
    """The same for a batch: ``batches.wait(batch)`` picks it up."""
    idempotency_key: Optional[str] = None
    """The repeat key of the call that failed, yours or the one the library made. Nobody can tell whether a lost answer
    stood for a job: make the same call again with this ``idempotency_key``, and it is done and paid once."""
    _request: Optional[Mapping[str, Any]] = None
    """The request that failed, for ``error_report()``."""

    def __init__(self, *args: object) -> None:
        # Some of its words can come from somebody else: from a server, or from the name of a file.
        super().__init__(*(one_line(one) if isinstance(one, str) else one for one in args))

    @property
    def message(self) -> str:
        """What went wrong, in words. The same as ``str(error)``."""
        return str(self)

    def __reduce__(self) -> Tuple[Any, ...]:
        # An error often goes from one process to another, and Python would make it anew with the wrong values.
        return _made_again, (type(self), self.args, self.__dict__)


def _made_again(kind: Type[NovitoraError], args: Tuple[Any, ...], facts: Dict[str, Any]) -> NovitoraError:
    error = kind.__new__(kind, *args)
    error.__dict__.update(facts)
    return error


WHY = {
    errno.ENOENT: "it is not there",
    errno.EACCES: "permission denied",
    errno.EPERM: "permission denied",
    errno.EEXIST: "a file is in the way",
    errno.ENOTDIR: "a file is in the way",
    errno.ENOSPC: "the disk is full",
    errno.EMFILE: "this program has too many files open",
}


class FileError(NovitoraError):
    """What the system says about a file. Each one is also the error of the system itself, such as
    ``FileNotFoundError``, so a program that catches that one goes on as before."""

    kind: Type[OSError]
    words: str

    def __str__(self) -> str:
        return self.words

    def __reduce__(self) -> Tuple[Any, ...]:
        return _file_error_again, (self.kind, self.args, self.filename, self.__dict__)

    filename: Any


@cache
def _file_error(kind: Type[OSError]) -> Type[FileError]:
    return cast(Type[FileError], type(kind.__name__, (FileError, kind), {"kind": kind, "__module__": __name__}))


def _file_error_again(kind: Type[OSError], args: Tuple[Any, ...], filename: Any, facts: Dict[str, Any]) -> FileError:
    error = _file_error(kind)(*args, *(() if filename is None else (filename,)))
    error.__dict__.update(facts)
    return error


def about_file(what: str, cause: OSError) -> FileError:
    """``what`` says which file, and what was to be done with it."""
    number = 0 if isinstance(cause, ssl.SSLError) else cause.errno or 0  # those have numbers of their own
    code = errno.errorcode.get(number)
    why = WHY.get(number)
    words = f"{what}: {f'{why} ({code})' if why else code or cause}."
    args = cause.args[:2]
    return _file_error_again(type(cause), args, cause.filename if len(args) == 2 else None, {"words": words})


def quoted(text: str) -> str:
    """How an answer begins that is none of the API's, for the text of an error. A page can hold a link that opens a
    file without a key, and broken JSON the secret of a webhook. An error ends up in a log, so it repeats neither."""
    if re.match(r"\s*[\[{]", text):
        return "JSON that cannot be used"
    words = re.sub(r"(?is)<(script|style)\b.*?(</\1>|$)|<[^>]*(>|$)", " ", text[:5000])
    said = " ".join("…" if re.search(r"[/=]|[\w-]{25}", word, re.ASCII) else word for word in words.split())
    return said[:200] or ("a page without words" if text else "nothing")


class APIError(NovitoraError):
    """The API answered with an error status, or with a redirect, which is never followed."""

    status: int
    """The HTTP status."""
    code: Optional[str]
    """For programs, such as ``unknown_option``. New codes can appear."""
    param: Optional[str]
    """The field the error is about."""
    retryable: bool
    """True only when the same request can work later."""
    docs_url: Optional[str]
    """The page that explains the code."""
    request_id: Optional[str]
    """Quote this when you write to us."""
    retry_after: Optional[float]
    """Seconds until a good moment to try again, when the API said so."""
    headers: Mapping[str, str]
    """Their names are in lower case."""
    body: Any
    """The whole answer: parsed JSON, or text when it was none."""

    def __init__(self, status: int, body: Any, headers: Mapping[str, str]) -> None:
        error = cast(Dict[str, Any], body).get("error") if isinstance(body, dict) else None
        detail = cast(Dict[str, Any], error) if isinstance(error, dict) else {}
        rest = f": {quoted(body)}" if isinstance(body, str) and body else ""
        super().__init__(text_in(detail.get("message")) or f"The API answered {status}{rest}")
        self.status = status
        self.body = body
        self.headers = headers
        self.code = text_in(detail.get("code"))
        self.param = text_in(detail.get("param"))
        retryable = detail.get("retryable")
        self.retryable = retryable if isinstance(retryable, bool) else did_nothing(status) or is_broken(status)
        self.docs_url = text_in(detail.get("docs_url"))
        self.request_id = text_in(detail.get("request_id")) or text_in(
            headers.get("request-id") or headers.get("cf-ray")
        )
        self.retry_after = retry_after_seconds(headers)


class InvalidRequestError(APIError):
    """400, 413, 415, 422: the request cannot work as it is. ``param`` names the field."""


class AuthenticationError(APIError):
    """401: the key is wrong or over, or the pass has ended."""


class PaymentRequiredError(APIError):
    """402: no credits, a cap is reached, or the tool costs more than your ``max_credits``. Nothing was charged."""


class PermissionDeniedError(APIError):
    """403: this key may not do that."""


class NotFoundError(APIError):
    """404: not there, or not yours."""


class ConflictError(APIError):
    """409: not now, or you have deleted what this repeat asks for (``already_deleted``)."""


class RateLimitError(APIError):
    """429: too much at once, or a limit of the day is used up. ``retry_after`` says when to come back."""


class ServerError(APIError):
    """5xx: our fault. The job can have started all the same: ``job`` or ``idempotency_key`` lead on."""


_STATUS_CLASSES: Dict[int, Type[APIError]] = {
    400: InvalidRequestError,
    401: AuthenticationError,
    402: PaymentRequiredError,
    403: PermissionDeniedError,
    404: NotFoundError,
    409: ConflictError,
    413: InvalidRequestError,
    415: InvalidRequestError,
    422: InvalidRequestError,
    429: RateLimitError,
}


def did_nothing(status: int) -> bool:
    """The API, or something before it, turned the request away and did nothing."""
    return status in (425, 429, 503)


def is_broken(status: int) -> bool:
    """Something went wrong on the way or on our side, also in Cloudflare's own codes (520 to 530). It may be done or
    not."""
    return status == 408 or (status >= 500 and status != 503)


def make_api_error(status: int, body: Any, headers: Mapping[str, str]) -> APIError:
    return _STATUS_CLASSES.get(status, ServerError if status >= 500 else APIError)(status, body, headers)


class APIConnectionError(NovitoraError):
    """No answer: a network failure, or the connection broke."""


class APITimeoutError(APIConnectionError):
    """The answer took longer than ``timeout``, or the whole call longer than ``max_total``."""


class JobFailedError(NovitoraError):
    """The job ended without a result: it failed, or somebody canceled it. It cost nothing."""

    job: Job
    code: str
    """Why, for programs, such as ``password_required``. New codes can appear."""
    param: Optional[str]
    retryable: bool
    """True only when the same request can work later."""

    def __init__(self, job: Job) -> None:
        given: Any = job.get("error")
        error = cast(Dict[str, Any], given) if isinstance(given, dict) else {}
        super().__init__(text_in(error.get("message")) or f"The job {job.get('id')} ended as {job.get('status')}.")
        self.job = job  # pyright: ignore[reportIncompatibleVariableOverride]
        self.code = text_in(error.get("code")) or ("job_canceled" if job.get("status") == "canceled" else "unknown")
        self.param = text_in(error.get("param"))
        self.retryable = bool(error.get("retryable"))


class JobWarningError(NovitoraError):
    """The job is done, but with a warning that ``fail_on_warnings`` names. It is paid as usual, and its result can be
    fetched: ``download(error.job)``."""

    job: Job
    warnings: List[JobWarning]
    """Those that made it an error. ``job["warnings"]`` has all of them."""

    def __init__(self, job: Job, warnings: List[JobWarning]) -> None:
        super().__init__(" ".join(f"{one.get('message')} ({one.get('code')})" for one in warnings))
        self.job = job  # pyright: ignore[reportIncompatibleVariableOverride]
        self.warnings = warnings


class WebhookVerificationError(NovitoraError):
    """``verify_webhook()`` refused a call. Answer it with 400 and do not act on it."""


def moment(text: str) -> Optional[float]:
    """An HTTP date in seconds since 1970."""
    try:
        return email.utils.parsedate_to_datetime(text).timestamp()
    except (TypeError, ValueError, IndexError, OverflowError):
        return None


def retry_after_seconds(headers: Mapping[str, str]) -> Optional[float]:
    """``Retry-After`` in seconds (a number or an HTTP date), or None when it is absent or unreadable."""
    value = (headers.get("retry-after") or "").strip()
    if re.fullmatch(r"[0-9]+(\.[0-9]+)?", value):
        return float(value)
    then = moment(value)
    # By the clock of whoever answered: the one here can be wrong.
    return None if then is None else max(0.0, then - (moment(headers.get("date") or "") or time.time()))
