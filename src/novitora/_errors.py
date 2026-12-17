# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501

from __future__ import annotations

import email.utils
import time
from typing import Any, Dict, Mapping, Optional, Type, Union, cast

import httpx

__all__ = [
    "NovitoraError",
    "APIError",
    "BadRequestError",
    "AuthenticationError",
    "PaymentRequiredError",
    "PermissionDeniedError",
    "NotFoundError",
    "ConflictError",
    "PayloadTooLargeError",
    "UnsupportedMediaTypeError",
    "UnprocessableEntityError",
    "RateLimitError",
    "InternalServerError",
    "FileImportError",
    "APIConnectionError",
    "APITimeoutError",
    "ConversionFailedError",
    "JobTimeoutError",
    "WebhookVerificationError",
]


class NovitoraError(Exception):
    """Base class of every error this library raises, so one ``except`` catches them all."""


class APIError(NovitoraError):
    """The API answered with an error status (4xx or 5xx) or a redirect, which is never followed.

    Subclasses name the common statuses.
    """

    status_code: int
    """HTTP status code."""
    code: Optional[str]
    """Machine-readable code when an endpoint sends one in ``code``. Most ``/v1`` refusals send ``reason`` instead."""
    reason: Optional[str]
    """Machine-readable reason when the API sends one (``WALLET_EMPTY``, ``KEY_HAS_NO_WALLET``,
    ``INSUFFICIENT_SCOPE``, ``TOO_MANY_JOBS_IN_FLIGHT``, ``MONTHLY_LIMIT_REACHED``, ``CREDITS_UNAVAILABLE``,
    ``UPLOAD_CHECKS_BUSY``, ``URL_UNREACHABLE``, ...)."""
    body: Union[Dict[str, Any], str, None]
    """The parsed JSON body, or the raw text when the body was not JSON."""
    response: httpx.Response
    request_id: Optional[str]
    """Identifies the request when you report a problem (Cloudflare's ``cf-ray``)."""

    def __init__(self, response: httpx.Response, body: Union[Dict[str, Any], str, None]) -> None:
        self.response = response
        self.status_code = response.status_code
        self.body = body
        self.code = body.get("code") if isinstance(body, dict) and isinstance(body.get("code"), str) else None
        self.reason = body.get("reason") if isinstance(body, dict) and isinstance(body.get("reason"), str) else None
        self.request_id = request_id_of(response.headers)
        super().__init__(_describe(response.status_code, body))

    @property
    def headers(self) -> httpx.Headers:
        return self.response.headers

    @property
    def retry_after(self) -> Optional[float]:
        """Seconds to wait before retrying, from ``Retry-After``, when the API sent one (429 and 503)."""
        return retry_after_seconds(self.response.headers)

    @property
    def limit(self) -> Optional[Dict[str, Any]]:
        """Structured limit or wallet details on refusals that name them, such as ``WALLET_EMPTY``
        (``{"wallet": "api", "needed": ..., "balance": ..., "topUpUrl": ...}``), ``KEY_HAS_NO_WALLET``
        (``{"wallet": "api", "topUpUrl": ...}``), ``INSUFFICIENT_SCOPE`` (``{"scope": ..., "granted": [...]}``) or
        ``TOO_MANY_JOBS_IN_FLIGHT``
        (``{"load": ..., "jobsInFlight": ..., "maxJobsInFlight": ...}``)."""
        limit = self.body.get("limit") if isinstance(self.body, dict) else None
        return dict(cast(Dict[str, Any], limit)) if isinstance(limit, dict) else None


def _describe(status: int, body: Union[Dict[str, Any], str, None]) -> str:
    if isinstance(body, dict) and isinstance(body.get("message"), str) and body["message"]:
        return f"{status} {body['message']}"
    if isinstance(body, str) and body.strip():
        return f"{status} {body.strip()[:200]}"
    return f"{status} status code (no body)"


class BadRequestError(APIError):
    """400: the request was malformed or an option is out of range."""


class AuthenticationError(APIError):
    """401: the API key is missing, wrong or revoked, or a signed URL expired."""


class PaymentRequiredError(APIError):
    """402: the job cannot be paid for, so it is refused before it starts and nothing is charged.

    - ``reason == "WALLET_EMPTY"``: the key's API wallet does not have enough credits left for the job. ``limit``
      carries ``{"wallet": "api", "needed": ..., "balance": ..., "topUpUrl": ...}``: ``needed`` is the fewest credits a
      job needs to start, ``balance`` is what is left, and ``topUpUrl`` is where an admin adds credits. Answered only
      while API jobs are paid for from the API wallet.
    """


class PermissionDeniedError(APIError):
    """403: the key may not make this call.

    - ``reason == "INSUFFICIENT_SCOPE"``: the key does not hold the scope the call needs (``read``, ``convert``,
      ``operations``, ``files:delete`` or ``webhooks``). ``limit`` carries ``{"scope": ..., "granted": [...]}``: a team
      member adds the scope to the key, or makes a key that has it, at https://novitora.com/account/api-keys. Nothing
      was charged; retrying with the same key gets the same answer.
    - ``reason == "KEY_HAS_NO_WALLET"``: the key spends no API wallet, because it was made before API wallets, its
      maker left the team, or the team was deleted. ``limit`` carries ``{"wallet": "api", "topUpUrl": ...}``: make a
      new key as a current member of a team with an API wallet at ``limit["topUpUrl"]``. Answered only while API jobs
      are paid for from the API wallet.
    """


class NotFoundError(APIError):
    """404: unknown job, expired result, a conversion pair the API does not offer, or a key with no API wallet
    on ``credits.retrieve()``."""


class ConflictError(APIError):
    """409: the job has not finished yet (deleting a running job's files)."""


class PayloadTooLargeError(APIError):
    """413: the file is larger than the key's size limit."""


class UnsupportedMediaTypeError(APIError):
    """415: the file's bytes are not the format its name or ``from_`` says."""


class UnprocessableEntityError(APIError):
    """422: the file was read but cannot be converted as asked."""


class RateLimitError(APIError):
    """429: too many calls. On a job-start request nothing was started; check ``reason`` to tell the refusals apart.
    Each sends ``Retry-After`` (``retry_after``, in seconds):

    - ``"TOO_MANY_JOBS_IN_FLIGHT"``: the account already has as many jobs queued or running as it may. ``limit``
      carries ``{"load": ..., "jobsInFlight": ..., "maxJobsInFlight": ...}``, where ``load`` is ``"all"``, ``"heavy"``
      or ``"gpu"``.
    - ``"MONTHLY_LIMIT_REACHED"``: the account has used its API calls for the month and may call again on the first of
      the next month (UTC). Answered only until API jobs are paid for from the API wallet.
    - ``None`` (no ``reason``): over the key's calls this minute.

    Starting a job retries a 429 automatically when ``Retry-After`` is 60 seconds or less, so this reaches you once
    those retries run out or immediately when ``Retry-After`` is longer.
    """


class InternalServerError(APIError):
    """5xx: something failed or was temporarily unavailable on Novitora's side.

    When a job-start request answers ``status_code == 503``, nothing was started and the client retries automatically
    (honouring ``Retry-After`` up to 60 seconds), so this reaches you once those retries run out or immediately when
    ``Retry-After`` is longer (a 503 during ``jobs.wait()`` polling arrives after the job was already accepted):

    - ``reason == "CREDITS_UNAVAILABLE"``: the key's API wallet could not be checked just then, so nothing was held or
      charged; retry after ``retry_after`` (60 seconds). Answered only while API jobs are paid for from the API wallet.
    - ``reason == "UPLOAD_CHECKS_BUSY"``: every reader that checks uploaded files is in use, so the file has not been
      checked yet; retry after ``retry_after`` seconds (it can be refused again while they stay busy).
    - Another reason or ``None`` (no ``reason``): a service the API needs was busy or could not be reached; try again
      shortly.
    """


class FileImportError(APIError):
    """The API could not fetch the file at ``file_url``, so nothing was converted.

    ``reason`` says why: ``URL_REFUSED`` (not a public https address), ``URL_UNREACHABLE``, ``URL_HTTP_ERROR``,
    ``URL_WRONG_TYPE``, ``URL_TIMEOUT``, ``URL_TOO_MANY_REDIRECTS``, ``URL_EMPTY``, ``URL_DRIVE_CONFIRMATION`` (a
    Google Drive file too large to share without a confirmation page), ``URL_TOO_LARGE`` (413) or ``IMPORT_FAILED``
    (500). The API may add reasons; ``str(error)`` carries its message. It is raised in place of the status's own
    class, because the same reasons come with 400, 413 and 500.
    """


def _is_import_reason(reason: object) -> bool:
    return isinstance(reason, str) and (reason.startswith("URL_") or reason == "IMPORT_FAILED")


_STATUS_CLASSES: Dict[int, Type[APIError]] = {
    400: BadRequestError,
    401: AuthenticationError,
    402: PaymentRequiredError,
    403: PermissionDeniedError,
    404: NotFoundError,
    409: ConflictError,
    413: PayloadTooLargeError,
    415: UnsupportedMediaTypeError,
    422: UnprocessableEntityError,
    429: RateLimitError,
}


def make_api_error(response: httpx.Response, body: Union[Dict[str, Any], str, None]) -> APIError:
    if isinstance(body, dict) and _is_import_reason(body.get("reason")):
        return FileImportError(response, body)
    cls = _STATUS_CLASSES.get(response.status_code)
    if cls is None:
        cls = InternalServerError if response.status_code >= 500 else APIError
    return cls(response, body)


class APIConnectionError(NovitoraError):
    """The request never got an answer: a network failure, DNS, TLS, or the connection dropped."""


class APITimeoutError(APIConnectionError):
    """The request took longer than the client's ``timeout``."""


class ConversionFailedError(NovitoraError):
    """The conversion ran and failed."""

    def __init__(self, job: Mapping[str, Any]) -> None:
        self.job = dict(job)
        self.file_id: Optional[str] = job.get("fileId")
        self.reason: Optional[str] = job.get("reason") if isinstance(job.get("reason"), str) else None
        """Machine-readable reason when the API gives one (``PDF_ENCRYPTED``, ``IMAGE_TOO_LARGE``, ...)."""
        message = job.get("message")
        super().__init__(f"Conversion failed: {message}" if message else "Conversion failed")


class WebhookVerificationError(NovitoraError):
    """A webhook request failed its signature check: answer it with 400 and do not act on it."""


class JobTimeoutError(NovitoraError):
    """The job was still running when the wait ran out. It keeps running: wait again with its ``file_id``."""

    def __init__(self, file_id: str, waited: float) -> None:
        self.file_id = file_id
        super().__init__(
            f'Job {file_id} was still processing after {round(waited)} s. Call jobs.wait("{file_id}") to keep waiting.'
        )


def request_id_of(headers: httpx.Headers) -> Optional[str]:
    return headers.get("x-request-id") or headers.get("cf-ray")


def retry_after_seconds(headers: httpx.Headers, now: Optional[float] = None) -> Optional[float]:
    """``Retry-After`` in seconds (delay-seconds or an HTTP date), or None when absent or unreadable."""
    value = headers.get("retry-after")
    if value is None or not value.strip():
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        parsed = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, parsed.timestamp() - (time.time() if now is None else now))
