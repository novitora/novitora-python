# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501

from __future__ import annotations

import asyncio
import os
import random
import re
import secrets
import time
from contextlib import ExitStack
from pathlib import Path
from typing import IO, Any, Dict, List, Literal, Mapping, Optional, Sequence, Tuple, Union, cast, overload
from urllib.parse import quote, urljoin, urlsplit

import httpx

from ._errors import (
    APIConnectionError,
    APITimeoutError,
    ConversionFailedError,
    JobTimeoutError,
    NovitoraError,
    make_api_error,
    request_id_of,
    retry_after_seconds,
)
from ._types import (
    ConversionOptions,
    ConvertAcceptedResponse,
    ConvertCompletedResponse,
    CreditsResponse,
    DeleteFilesResponse,
    FormatsResponse,
    JobStatusResponse,
    MetadataReport,
    Notice,
    OperationInfo,
    SignedUrlResponse,
    WebhookDelivery,
    WebhookEndpoint,
    WebhookEndpointWithSecret,
    WebhookResendResponse,
)
from ._version import __version__

__all__ = ["Novitora", "AsyncNovitora", "Conversion", "AsyncConversion", "PendingJob", "FileInput", "OperationFile"]

DEFAULT_BASE_URL = "https://api.novitora.com"
DEFAULT_TIMEOUT = 300.0
"""Seconds each HTTP request may take. A conversion's own wait is ``max_wait``."""
DEFAULT_MAX_RETRIES = 2
DEFAULT_MAX_WAIT = 1800.0
"""Seconds ``convert()`` and ``jobs.wait()`` wait for a job by default: 30 minutes."""
MAX_RETRY_AFTER = 60.0
INITIAL_RETRY_DELAY = 0.5
MAX_RETRY_DELAY = 8.0
FIRST_POLL = 1.0
MAX_POLL = 5.0

FileInput = Union[str, "os.PathLike[str]", bytes, bytearray, IO[bytes]]
"""A path on disk, the file's bytes, or a binary file object opened with ``open(path, "rb")``."""

OperationFile = Union[FileInput, Tuple[str, FileInput]]
"""One of an operation's files: a ``FileInput``, or ``(filename, FileInput)`` to name bytes or a stream."""

_FORMAT = re.compile(r"^[a-z0-9][a-z0-9+_-]*$")
_OPERATION = re.compile(r"[a-z0-9][a-z0-9-]*")


def _env(name: str) -> Optional[str]:
    value = os.environ.get(name, "").strip()
    return value or None


def _normalize_format(value: str, label: str) -> str:
    fmt = value.strip().lstrip(".").lower()
    if not _FORMAT.match(fmt):
        raise NovitoraError(f'"{value}" is not a format: pass an extension such as "pdf" for {label}.')
    return fmt


def _extension(filename: str) -> Optional[str]:
    name = re.split(r"[\\/]", filename)[-1]
    dot = name.rfind(".")
    return name[dot + 1 :].lower() if 0 < dot < len(name) - 1 else None


# What the WHATWG URL parser, and so the Node client, trims from both ends of an address: C0 controls and space.
_URL_TRIM = "".join(map(chr, range(0x21)))


def _address(value: str) -> str:
    address = str(value).strip(_URL_TRIM)
    parts = urlsplit(address)
    if not parts.scheme or not parts.netloc:
        # The address is left out of the message: it can carry a token, and messages end up in logs.
        raise NovitoraError("file_url is not an address: pass it as https://...")
    return address


_RESERVED_OPTION_NAMES = frozenset({"file", "files", "fileUrl", "outputFormat", "webhookUrl", "webhookSecret"})


def _form_fields(options: Optional[Mapping[str, Any]]) -> Dict[str, str]:
    form: Dict[str, str] = {}
    for name, value in dict(options or {}).items():
        if value is None:
            continue
        if name in _RESERVED_OPTION_NAMES:
            raise NovitoraError(f'"{name}" is not a conversion option; pass it as its own argument.')
        form[name] = ("true" if value else "false") if isinstance(value, bool) else str(value)
    return form


def _open_sibling_temp(target: Path) -> Tuple[Path, IO[bytes]]:
    """Creates a sibling temp file with the process umask (unlike mkstemp's 0600) and a short name."""
    for _ in range(16):
        tmp_path = target.parent / f".novitora-{secrets.token_hex(8)}.part"
        try:
            fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
        except FileExistsError:
            continue
        try:
            return tmp_path, os.fdopen(fd, "wb")
        except Exception:
            os.close(fd)
            tmp_path.unlink(missing_ok=True)
            raise
    raise NovitoraError(f"Could not create a temporary file next to {target}.")


class _Upload:
    """A file that can be sent more than once: a retried request reads it again from the start."""

    def __init__(self, file: FileInput, filename: Optional[str]) -> None:
        self._path: Optional[Path] = None
        self._bytes: Optional[bytes] = None
        self._stream: Optional[IO[bytes]] = None
        self._start = 0
        if isinstance(file, (str, os.PathLike)):
            self._path = Path(file)
            if not self._path.is_file():
                raise NovitoraError(f"No file at {self._path}")
            self.filename = filename or self._path.name
        elif isinstance(file, (bytes, bytearray)):
            self._bytes = bytes(file)
            self.filename = filename or "file"
        elif hasattr(file, "read"):
            stream = file
            name = getattr(stream, "name", None)
            self.filename = filename or (os.path.basename(name) if isinstance(name, str) else "file")
            if stream.seekable():
                self._stream = stream
                self._start = stream.tell()
            else:
                self._bytes = stream.read()
        else:
            raise NovitoraError("Unsupported file: pass a path, bytes, or a binary file object.")

    def open(self, stack: ExitStack) -> Union[bytes, IO[bytes]]:
        if self._path is not None:
            return stack.enter_context(self._path.open("rb"))
        if self._stream is not None:
            self._stream.seek(self._start)
            return self._stream
        return cast(bytes, self._bytes)


class _Request:
    def __init__(
        self,
        method: str,
        path: str,
        *,
        auth: bool,
        retry: str,
        params: Optional[Dict[str, Any]] = None,
        uploads: Sequence[Tuple[str, _Upload]] = (),
        form: Optional[Dict[str, str]] = None,
        json_body: Any = None,
        accept_status: Tuple[int, ...] = (),
    ) -> None:
        self.method = method
        self.path = path
        self.auth = auth
        # "idempotent": GET and DELETE retry after network errors, 408, 429 and 5xx.
        # "refusals-only": starting a job, or adding a webhook endpoint, retries only refusals made before
        # any work began (429 and 503). A network error or another 5xx may come after the job started, and
        # sending it again would run it twice.
        self.retry = retry
        self.params = {k: v for k, v in (params or {}).items() if v is not None}
        self.uploads = list(uploads)
        """Each file part as (form field, file). The other form fields go first: the API reads them before the file."""
        self.form = form or {}
        self.json_body = json_body
        self.accept_status = accept_status


def _parse_body(response: httpx.Response) -> Union[Dict[str, Any], str, None]:
    if not response.content:
        return None
    if "json" in response.headers.get("content-type", ""):
        try:
            return cast(Dict[str, Any], response.json())
        except ValueError:
            return response.text
    return response.text


class _Base:
    def __init__(
        self,
        api_key: Optional[str],
        base_url: Optional[str],
        timeout: float,
        max_retries: int,
        default_headers: Optional[Mapping[str, str]],
    ) -> None:
        self.api_key = api_key if api_key is not None else _env("NOVITORA_API_KEY")
        self.base_url = (base_url or _env("NOVITORA_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        self._default_headers = dict(default_headers or {})

    def _url(self, path: str) -> str:
        if re.match(r"^https?://", path, re.I):
            return path
        return urljoin(self.base_url + "/", path.lstrip("/"))

    def _headers(self, request: _Request, url: str) -> Dict[str, str]:
        if request.auth:
            api, target = httpx.URL(self.base_url), httpx.URL(url)
            if (target.scheme, target.host, target.port) != (api.scheme, api.host, api.port):
                raise NovitoraError(
                    f"The API key is only sent to {api.scheme}://{api.netloc.decode()}, not to {target.host}."
                )
        headers = {
            "accept": "application/json",
            "user-agent": f"novitora-python/{__version__}",
            **self._default_headers,
        }
        if request.auth:
            if not self.api_key:
                raise NovitoraError(
                    "No API key: pass api_key to Novitora() or set NOVITORA_API_KEY. "
                    "Create a key at https://novitora.com/account/api-keys."
                )
            headers["x-api-key"] = self.api_key
        return headers

    @staticmethod
    def _multipart(request: _Request, stack: ExitStack) -> Optional[List[Tuple[str, Tuple[Optional[str], Any]]]]:
        """The form as multipart parts, its fields before its files. Fields go as parts too: with no file part,
        a request to fetch ``file_url`` included, httpx would send them url-encoded, which the API does not read."""
        if not request.form and not request.uploads:
            return None
        parts: List[Tuple[str, Tuple[Optional[str], Any]]] = [
            (name, (None, value)) for name, value in request.form.items()
        ]
        parts += [(field, (upload.filename, upload.open(stack))) for field, upload in request.uploads]
        return parts

    @staticmethod
    def _retryable_status(policy: str, status: int) -> bool:
        if policy == "refusals-only":
            return status in (429, 503)
        return status in (408, 429) or (status >= 500 and status != 501)

    @staticmethod
    def _retry_delay(retries_so_far: int, headers: Optional[httpx.Headers] = None) -> Optional[float]:
        asked = retry_after_seconds(headers) if headers is not None else None
        if asked is not None:
            return asked if asked <= MAX_RETRY_AFTER else None
        backoff = min(INITIAL_RETRY_DELAY * 2**retries_so_far, MAX_RETRY_DELAY)
        return backoff * (1 - random.random() * 0.25)  # noqa: S311 - jitter, not a secret

    def _convert_request(
        self,
        file: Optional[FileInput],
        file_url: Optional[str],
        to: Optional[str],
        from_: Optional[str],
        filename: Optional[str],
        options: Optional[ConversionOptions],
        signed_url: Optional[str],
        webhook_url: Optional[str],
        webhook_secret: Optional[str],
    ) -> _Request:
        if file is not None and file_url is not None:
            raise NovitoraError("Pass a file or file_url, not both.")
        form = _form_fields(cast(Optional[Mapping[str, Any]], options))
        if webhook_url is not None:
            form["webhookUrl"] = webhook_url
        if webhook_secret is not None:
            form["webhookSecret"] = webhook_secret
        uploads: List[Tuple[str, _Upload]] = []
        if file_url is not None:
            if filename is not None:
                raise NovitoraError("filename= names an uploaded file; with file_url pass from_= for the format.")
            address = _address(file_url)
            form["fileUrl"] = address
            name, label = urlsplit(address).path, None
        elif file is not None:
            upload = _Upload(file, filename)
            uploads.append(("file", upload))
            name = label = upload.filename
        else:
            raise NovitoraError("Pass a file, or file_url for the API to fetch the file from its address.")
        if signed_url:
            path = signed_url
        else:
            if not to:
                raise NovitoraError('Pass to=, the format to convert to, such as "pdf".')
            extension = _extension(name)
            # Text after an address's last dot can be part of a token, so one that is no format counts as no
            # extension and is never quoted back in the message below.
            if label is None and extension is not None and not _FORMAT.match(extension):
                extension = None
            source = from_ or extension
            if not source:
                raise NovitoraError(
                    (
                        "Cannot tell the source format of the file at file_url: "
                        if label is None
                        else f'Cannot tell the source format of "{label}": '
                    )
                    + "pass from_=, or a filename or address that ends in an extension."
                )
            path = f"/v1/convert/{quote(_normalize_format(source, 'from_'))}/{quote(_normalize_format(to, 'to'))}"
        return _Request(
            "POST",
            path,
            auth=not signed_url,
            retry="refusals-only",
            uploads=uploads,
            form=form,
            accept_status=(422, 502),
        )

    @staticmethod
    def _operation_request(
        name: str,
        file: Optional[FileInput],
        files: Optional[Sequence[OperationFile]],
        filename: Optional[str],
        options: Optional[Mapping[str, Any]],
    ) -> _Request:
        given: object = cast(object, name)
        if not isinstance(given, str) or not _OPERATION.fullmatch(given):
            raise NovitoraError(f'"{name}" is not an operation: operations.list() names them.')
        uploads: List[Tuple[str, _Upload]] = []
        if files is not None:
            if file is not None or filename is not None:
                raise NovitoraError("Pass file= (and filename=) for one file, or files= for several, not both.")
            if isinstance(files, (str, bytes, bytearray, os.PathLike)) or hasattr(files, "read"):
                raise NovitoraError("files= takes a list of files; pass one file as file=.")
            for item in files:
                if isinstance(item, tuple):
                    parts = cast(Tuple[object, ...], item)
                    if len(parts) != 2 or not isinstance(parts[0], str):
                        raise NovitoraError("Name a file in files= as (filename, file).")
                    uploads.append(("files", _Upload(cast(FileInput, parts[1]), parts[0])))
                else:
                    uploads.append(("files", _Upload(item, None)))
            if not uploads:
                raise NovitoraError("Pass at least one file in files=.")
        elif file is not None:
            uploads.append(("file", _Upload(file, filename)))
        else:
            raise NovitoraError("Pass file= for one file, or files= for several.")
        return _Request(
            "POST",
            f"/v1/operations/{name}",
            auth=True,
            retry="refusals-only",
            uploads=uploads,
            form=_form_fields(options),
            accept_status=(422, 502),
        )

    @staticmethod
    def _raise_if_refused(response: httpx.Response, data: Union[Dict[str, Any], str, None]) -> None:
        """A file the API could not convert answers 422 with status "failed" (502 before api 4.90.1). Any other 422
        or 502, such as the edge's own plain-text 502, is an ordinary API error."""
        if response.status_code not in (422, 502):
            return
        if isinstance(data, dict) and data.get("status") == "failed":
            raise _failed(data)
        raise make_api_error(response, data)

    @staticmethod
    def _is_signed(url: Optional[str]) -> bool:
        return url is not None and "sig=" in urlsplit(url).query

    def _job_request(self, file_id: str, status_url: Optional[str]) -> _Request:
        return _Request(
            "GET",
            status_url or f"/v1/jobs/{quote(file_id, safe='')}",
            auth=not self._is_signed(status_url),
            retry="idempotent",
        )

    @staticmethod
    def _sign_params(from_: str, to: str, expires_in: Optional[int]) -> Dict[str, Any]:
        return {
            "source": _normalize_format(from_, "from_"),
            "target": _normalize_format(to, "to"),
            "expiresIn": expires_in,
        }


class PendingJob:
    """A job the API accepted but had not finished when it answered. Wait for it with ``jobs.wait()``."""

    status = "processing"

    def __init__(self, data: ConvertAcceptedResponse, request_id: Optional[str]) -> None:
        self.file_id: str = data.get("fileId") or ""
        self.status_url: str = data.get("statusUrl") or f"/v1/jobs/{self.file_id}"
        """Where the job's status is read; for a signed URL it is signed too."""
        self.notice: Optional[Notice] = data.get("notice")
        self.request_id = request_id

    def __repr__(self) -> str:
        return f"PendingJob(file_id={self.file_id!r})"


class _ConversionBase:
    status = "completed"

    def __init__(self, data: Mapping[str, Any], request_id: Optional[str]) -> None:
        if not data.get("downloadLink"):
            raise NovitoraError("The API reported a finished conversion without a download link.")
        self.file_id: str = data.get("fileId") or ""
        self.file_name: str = data.get("fileName") or "converted"
        """The converted file's name, as the API named it."""
        self.download_link: str = data["downloadLink"]
        """A time-limited (1 hour) link to the converted file. It needs no API key."""
        self.notice: Optional[Notice] = data.get("notice")
        """A warning about the input, such as a damaged slide the result is missing."""
        self.data: Optional[MetadataReport] = data.get("data")
        """What ``remove-metadata`` took out and what it left; other jobs have none."""
        self.request_id = request_id

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "status": self.status,
            "fileId": self.file_id,
            "fileName": self.file_name,
            "downloadLink": self.download_link,
        }
        if self.notice:
            out["notice"] = dict(self.notice)
        if self.data:
            out["data"] = dict(self.data)
        return out

    def __repr__(self) -> str:
        return f"{type(self).__name__}(file_id={self.file_id!r}, file_name={self.file_name!r})"

    @staticmethod
    def _check(response: httpx.Response) -> None:
        if response.status_code in (403, 404):
            raise NovitoraError(
                f"The download link answered {response.status_code}: it expires an hour after the conversion. "
                "Convert again for a new one."
            )
        if not response.is_success:
            raise NovitoraError(f"The download link answered {response.status_code}.")


class Conversion(_ConversionBase):
    """A finished conversion and its result."""

    def __init__(self, client: Novitora, data: Mapping[str, Any], request_id: Optional[str] = None) -> None:
        super().__init__(data, request_id)
        self._client = client

    def read(self) -> bytes:
        """The converted file's bytes."""
        try:
            response = self._client._http.get(self.download_link, timeout=self._client.timeout)
        except httpx.TimeoutException as error:
            raise APITimeoutError("Request timed out.") from error
        except httpx.TransportError as error:
            raise APIConnectionError(f"Connection error: {error}") from error
        self._check(response)
        return response.content

    def save(self, path: Union[str, os.PathLike[str]]) -> Path:
        """Streams the converted file to ``path`` and returns it. Large results never sit in memory."""
        target = Path(path)
        tmp_path: Optional[Path] = None
        try:
            with self._client._http.stream("GET", self.download_link, timeout=self._client.timeout) as response:
                self._check(response)
                tmp_path, out = _open_sibling_temp(target)
                with out:
                    for chunk in response.iter_bytes():
                        out.write(chunk)
            os.replace(tmp_path, target)
            tmp_path = None
        except httpx.TimeoutException as error:
            raise APITimeoutError("Request timed out.") from error
        except httpx.TransportError as error:
            raise APIConnectionError(f"Connection error: {error}") from error
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)
        return target


class AsyncConversion(_ConversionBase):
    """A finished conversion and its result (async client)."""

    def __init__(self, client: AsyncNovitora, data: Mapping[str, Any], request_id: Optional[str] = None) -> None:
        super().__init__(data, request_id)
        self._client = client

    async def read(self) -> bytes:
        try:
            response = await self._client._http.get(self.download_link, timeout=self._client.timeout)
        except httpx.TimeoutException as error:
            raise APITimeoutError("Request timed out.") from error
        except httpx.TransportError as error:
            raise APIConnectionError(f"Connection error: {error}") from error
        self._check(response)
        return response.content

    async def save(self, path: Union[str, os.PathLike[str]]) -> Path:
        target = Path(path)
        tmp_path: Optional[Path] = None
        try:
            async with self._client._http.stream("GET", self.download_link, timeout=self._client.timeout) as response:
                self._check(response)
                tmp_path, out = _open_sibling_temp(target)
                with out:
                    async for chunk in response.aiter_bytes():
                        out.write(chunk)
            os.replace(tmp_path, target)
            tmp_path = None
        except httpx.TimeoutException as error:
            raise APITimeoutError("Request timed out.") from error
        except httpx.TransportError as error:
            raise APIConnectionError(f"Connection error: {error}") from error
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)
        return target


def _failed(data: Mapping[str, Any], file_id: Optional[str] = None) -> ConversionFailedError:
    job = dict(data)
    job.setdefault("status", "failed")
    if file_id and not job.get("fileId"):
        job["fileId"] = file_id
    return ConversionFailedError(job)


class Jobs:
    def __init__(self, client: Novitora) -> None:
        self._client = client

    def retrieve(self, file_id: str, *, status_url: Optional[str] = None) -> JobStatusResponse:
        """A job's status: processing, completed (with a download link) or failed."""
        data, _ = self._client._request(self._client._job_request(file_id, status_url))
        job = cast(JobStatusResponse, data)
        job.setdefault("fileId", file_id)
        return job

    def wait(
        self,
        file_id: str,
        *,
        max_wait: float = DEFAULT_MAX_WAIT,
        poll_interval: Optional[float] = None,
        status_url: Optional[str] = None,
        notice: Optional[Notice] = None,
    ) -> Conversion:
        """Waits for a job and returns its result.

        Pass ``notice=job.notice`` when picking up a ``PendingJob`` to keep any damaged-input warning.
        Raises ``ConversionFailedError`` when the job failed, and ``JobTimeoutError`` when it is still
        running after ``max_wait`` seconds (the job keeps running).
        """
        started = time.monotonic()
        interval = poll_interval if poll_interval is not None else FIRST_POLL
        while True:
            job = cast(Dict[str, Any], self.retrieve(file_id, status_url=status_url))
            if job.get("status") == "completed":
                return Conversion(self._client, {**job, "fileId": file_id, "notice": notice})
            if job.get("status") == "failed":
                raise _failed(job, file_id)
            elapsed = time.monotonic() - started
            if elapsed >= max_wait:
                raise JobTimeoutError(file_id, elapsed)
            time.sleep(min(interval, max_wait - elapsed))
            if poll_interval is None:
                interval = min(interval * 1.5, MAX_POLL)

    def delete_files(self, file_id: str) -> DeleteFilesResponse:
        """Deletes a finished conversion's stored input and result now.

        Returns ``DELETED`` or ``ALREADY_GONE``; a job still running raises ``ConflictError``.
        """
        data, _ = self._client._request(
            _Request("DELETE", f"/v1/jobs/{quote(file_id, safe='')}/files", auth=True, retry="idempotent")
        )
        return cast(DeleteFilesResponse, data)


class Formats:
    def __init__(self, client: Novitora) -> None:
        self._client = client

    def list(self) -> FormatsResponse:
        """Every conversion the API offers, with the options each takes. Needs no API key."""
        data, _ = self._client._request(_Request("GET", "/v1/formats", auth=False, retry="idempotent"))
        return cast(FormatsResponse, data)


class Credits:
    """The API wallet that this key spends from."""

    def __init__(self, client: Novitora) -> None:
        self._client = client

    def retrieve(self) -> CreditsResponse:
        """Reads the credits left in the API wallet for this key's account.

        Returns ``{"wallet": "api", "balance": ..., "topUpUrl": ...}``. Raises ``NotFoundError`` (404)
        when the API wallet is not enabled or this key has no API wallet. Requires an API key; signed
        URLs cannot read the wallet.
        """
        data, _ = self._client._request(_Request("GET", "/v1/credits", auth=True, retry="idempotent"))
        return cast(CreditsResponse, data)


def _list_of(data: Any, key: str, what: str) -> List[Any]:
    items = cast(Dict[str, Any], data).get(key) if isinstance(data, dict) else None
    if not isinstance(items, list):
        raise NovitoraError(f"The API answered without a list of {what}.")
    return cast(List[Any], items)


def _webhook_body(url: str, events: Union[str, Sequence[str], None], description: Optional[str]) -> Dict[str, Any]:
    body: Dict[str, Any] = {"url": url}
    if events is not None:
        body["events"] = [events] if isinstance(events, str) else [str(event) for event in events]
    if description is not None:
        body["description"] = description
    return body


class Operations:
    """Merging, splitting, OCR, compressing, images to PDF, removing metadata.

    ``list()`` names them and their options.
    """

    def __init__(self, client: Novitora) -> None:
        self._client = client

    def list(self) -> List[OperationInfo]:
        """Every operation the API offers, the files it takes and its options. Needs no API key."""
        data, _ = self._client._request(_Request("GET", "/v1/operations", auth=False, retry="idempotent"))
        return cast(List[OperationInfo], _list_of(data, "operations", "operations"))

    @overload
    def run(
        self,
        name: str,
        *,
        file: Optional[FileInput] = ...,
        files: Optional[Sequence[OperationFile]] = ...,
        filename: Optional[str] = ...,
        options: Optional[Mapping[str, Any]] = ...,
        wait: Literal[True] = ...,
        max_wait: float = ...,
        poll_interval: Optional[float] = ...,
    ) -> Conversion: ...

    @overload
    def run(
        self,
        name: str,
        *,
        file: Optional[FileInput] = ...,
        files: Optional[Sequence[OperationFile]] = ...,
        filename: Optional[str] = ...,
        options: Optional[Mapping[str, Any]] = ...,
        wait: bool,
        max_wait: float = ...,
        poll_interval: Optional[float] = ...,
    ) -> Union[Conversion, PendingJob]: ...

    def run(
        self,
        name: str,
        *,
        file: Optional[FileInput] = None,
        files: Optional[Sequence[OperationFile]] = None,
        filename: Optional[str] = None,
        options: Optional[Mapping[str, Any]] = None,
        wait: bool = True,
        max_wait: float = DEFAULT_MAX_WAIT,
        poll_interval: Optional[float] = None,
    ) -> Union[Conversion, PendingJob]:
        """Runs an operation (``"merge"``, ``"split"``, ``"ocr"``, ...) on ``file``, or on ``files`` in order, and
        by default waits for the result. It answers, waits and raises exactly like ``convert()``."""
        request = self._client._operation_request(name, file, files, filename, options)
        return self._client._start(request, wait=wait, max_wait=max_wait, poll_interval=poll_interval)


class Webhooks:
    """Webhook endpoints: every job of this API key that ends is POSTed to each active endpoint."""

    def __init__(self, client: Novitora) -> None:
        self._client = client

    def create(
        self, url: str, *, events: Union[str, Sequence[str], None] = None, description: Optional[str] = None
    ) -> WebhookEndpointWithSecret:
        """Adds an endpoint (https, public addresses only; at most 5 a key). ``events`` defaults to every event.

        The answer's ``secret`` signs its requests and is shown only this once: store it where
        ``verify_webhook()`` can read it.
        """
        # Sending it twice would add two endpoints, so only refusals made before anything was stored retry.
        request = _Request(
            "POST", "/v1/webhooks", auth=True, retry="refusals-only", json_body=_webhook_body(url, events, description)
        )
        data, _ = self._client._request(request)
        return cast(WebhookEndpointWithSecret, data)

    def list(self) -> List[WebhookEndpoint]:
        """This key's endpoints, active and disabled. Secrets are never listed."""
        data, _ = self._client._request(_Request("GET", "/v1/webhooks", auth=True, retry="idempotent"))
        return cast(List[WebhookEndpoint], _list_of(data, "data", "webhook endpoints"))

    def delete(self, endpoint_id: str) -> None:
        """Deletes an endpoint (``we_...``). It gets no more events, retries still due included."""
        self._client._request(
            _Request("DELETE", f"/v1/webhooks/{quote(endpoint_id, safe='')}", auth=True, retry="idempotent")
        )

    def deliveries(self, *, limit: Optional[int] = None) -> List[WebhookDelivery]:
        """The latest delivery attempts, newest first, kept 30 days: what each endpoint answered."""
        data, _ = self._client._request(
            _Request("GET", "/v1/webhooks/deliveries", auth=True, retry="idempotent", params={"limit": limit})
        )
        return cast(List[WebhookDelivery], _list_of(data, "data", "webhook deliveries"))

    def resend_delivery(self, delivery_id: str) -> WebhookResendResponse:
        """Queues one immediate retry of a dead-letter delivery whose job's files are still available."""
        data, _ = self._client._request(
            _Request(
                "POST",
                f"/v1/webhooks/deliveries/{quote(delivery_id, safe='')}/resend",
                auth=True,
                retry="refusals-only",
            )
        )
        return cast(WebhookResendResponse, data)


class Novitora(_Base):
    """The Novitora API client.

    >>> from novitora import Novitora
    >>> client = Novitora()  # reads NOVITORA_API_KEY
    >>> client.convert("report.docx", to="pdf").save("report.pdf")
    """

    def __init__(
        self,
        *,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        default_headers: Optional[Mapping[str, str]] = None,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        super().__init__(api_key, base_url, timeout, max_retries, default_headers)
        self._owns_http = http_client is None
        self._http = http_client or httpx.Client(follow_redirects=False)
        self.credits = Credits(self)
        self.jobs = Jobs(self)
        self.formats = Formats(self)
        self.operations = Operations(self)
        self.webhooks = Webhooks(self)

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> Novitora:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _send(self, request: _Request, url: str, headers: Dict[str, str]) -> httpx.Response:
        with ExitStack() as stack:
            files = self._multipart(request, stack)
            try:
                return self._http.request(
                    request.method,
                    url,
                    params=request.params or None,
                    headers=headers,
                    files=files,
                    json=request.json_body,
                    timeout=httpx.Timeout(self.timeout, connect=min(self.timeout, 30.0)),
                    # Never followed, even on a caller's client that follows them: httpx would send x-api-key on.
                    follow_redirects=False,
                )
            except httpx.TimeoutException as error:
                raise APITimeoutError("Request timed out.") from error
            except httpx.TransportError as error:
                raise APIConnectionError(f"Connection error: {error}") from error

    def _request(self, request: _Request) -> Tuple[Any, httpx.Response]:
        url = self._url(request.path)
        headers = self._headers(request, url)
        attempt = 0
        while True:
            try:
                response = self._send(request, url, headers)
            except APIConnectionError:
                if request.retry == "idempotent" and attempt < self.max_retries:
                    time.sleep(self._retry_delay(attempt) or 0)
                    attempt += 1
                    continue
                raise
            body = _parse_body(response)
            if response.is_success or response.status_code in request.accept_status:
                return body, response
            if attempt < self.max_retries and self._retryable_status(request.retry, response.status_code):
                delay = self._retry_delay(attempt, response.headers)
                if delay is not None:
                    time.sleep(delay)
                    attempt += 1
                    continue
            raise make_api_error(response, body)

    @overload
    def convert(
        self,
        file: Optional[FileInput] = ...,
        *,
        file_url: Optional[str] = ...,
        to: Optional[str] = ...,
        from_: Optional[str] = ...,
        filename: Optional[str] = ...,
        options: Optional[ConversionOptions] = ...,
        signed_url: Optional[str] = ...,
        webhook_url: Optional[str] = ...,
        webhook_secret: Optional[str] = ...,
        wait: Literal[True] = ...,
        max_wait: float = ...,
        poll_interval: Optional[float] = ...,
    ) -> Conversion: ...

    @overload
    def convert(
        self,
        file: Optional[FileInput] = ...,
        *,
        file_url: Optional[str] = ...,
        to: Optional[str] = ...,
        from_: Optional[str] = ...,
        filename: Optional[str] = ...,
        options: Optional[ConversionOptions] = ...,
        signed_url: Optional[str] = ...,
        webhook_url: Optional[str] = ...,
        webhook_secret: Optional[str] = ...,
        wait: bool,
        max_wait: float = ...,
        poll_interval: Optional[float] = ...,
    ) -> Union[Conversion, PendingJob]: ...

    def convert(
        self,
        file: Optional[FileInput] = None,
        *,
        file_url: Optional[str] = None,
        to: Optional[str] = None,
        from_: Optional[str] = None,
        filename: Optional[str] = None,
        options: Optional[ConversionOptions] = None,
        signed_url: Optional[str] = None,
        webhook_url: Optional[str] = None,
        webhook_secret: Optional[str] = None,
        wait: bool = True,
        max_wait: float = DEFAULT_MAX_WAIT,
        poll_interval: Optional[float] = None,
    ) -> Union[Conversion, PendingJob]:
        """Converts a file and, by default, waits for the result.

        ``to`` is the target format as an extension ("pdf", "webp"); ``from_`` defaults to the file
        name's extension. Pass ``file_url`` instead of ``file`` to have the API fetch the file from its
        address (``from_`` then defaults to the address's extension); a failed fetch raises
        ``FileImportError``. With ``signed_url`` (from ``sign()``) no API key is sent and no formats are
        needed. ``webhook_url`` gets a POST when the job ends, signed with ``webhook_secret`` (check it
        with ``verify_webhook()``). ``wait=False`` returns as soon as the API answers: a ``Conversion``,
        or a ``PendingJob``.
        """
        request = self._convert_request(
            file, file_url, to, from_, filename, options, signed_url, webhook_url, webhook_secret
        )
        return self._start(request, wait=wait, max_wait=max_wait, poll_interval=poll_interval)

    def _start(
        self, request: _Request, *, wait: bool, max_wait: float, poll_interval: Optional[float]
    ) -> Union[Conversion, PendingJob]:
        data, response = self._request(request)
        request_id = request_id_of(response.headers)
        self._raise_if_refused(response, data)
        if response.status_code == 200:
            return Conversion(self, cast(ConvertCompletedResponse, data), request_id)
        accepted = cast(ConvertAcceptedResponse, data if isinstance(data, dict) else {})
        if not accepted.get("fileId"):
            raise NovitoraError(f"The API answered {response.status_code} without a job id.")
        pending = PendingJob(accepted, request_id)
        if not wait:
            return pending
        return self.jobs.wait(
            pending.file_id,
            max_wait=max_wait,
            poll_interval=poll_interval,
            status_url=pending.status_url,
            notice=pending.notice,
        )

    def sign(self, *, from_: str, to: str, expires_in: Optional[int] = None) -> SignedUrlResponse:
        """Mints a pre-signed conversion URL that works without an API key until it expires.

        Hand it to a script, an agent or a third party instead of the key. Calls made with it count
        against this key's limits.
        """
        data, _ = self._request(
            _Request("GET", "/v1/sign", auth=True, retry="idempotent", params=self._sign_params(from_, to, expires_in))
        )
        return cast(SignedUrlResponse, data)


class AsyncJobs:
    def __init__(self, client: AsyncNovitora) -> None:
        self._client = client

    async def retrieve(self, file_id: str, *, status_url: Optional[str] = None) -> JobStatusResponse:
        data, _ = await self._client._request(self._client._job_request(file_id, status_url))
        job = cast(JobStatusResponse, data)
        job.setdefault("fileId", file_id)
        return job

    async def wait(
        self,
        file_id: str,
        *,
        max_wait: float = DEFAULT_MAX_WAIT,
        poll_interval: Optional[float] = None,
        status_url: Optional[str] = None,
        notice: Optional[Notice] = None,
    ) -> AsyncConversion:
        started = time.monotonic()
        interval = poll_interval if poll_interval is not None else FIRST_POLL
        while True:
            job = cast(Dict[str, Any], await self.retrieve(file_id, status_url=status_url))
            if job.get("status") == "completed":
                return AsyncConversion(self._client, {**job, "fileId": file_id, "notice": notice})
            if job.get("status") == "failed":
                raise _failed(job, file_id)
            elapsed = time.monotonic() - started
            if elapsed >= max_wait:
                raise JobTimeoutError(file_id, elapsed)
            await asyncio.sleep(min(interval, max_wait - elapsed))
            if poll_interval is None:
                interval = min(interval * 1.5, MAX_POLL)

    async def delete_files(self, file_id: str) -> DeleteFilesResponse:
        data, _ = await self._client._request(
            _Request("DELETE", f"/v1/jobs/{quote(file_id, safe='')}/files", auth=True, retry="idempotent")
        )
        return cast(DeleteFilesResponse, data)


class AsyncFormats:
    def __init__(self, client: AsyncNovitora) -> None:
        self._client = client

    async def list(self) -> FormatsResponse:
        data, _ = await self._client._request(_Request("GET", "/v1/formats", auth=False, retry="idempotent"))
        return cast(FormatsResponse, data)


class AsyncCredits:
    """The API wallet that this key spends from (async client)."""

    def __init__(self, client: AsyncNovitora) -> None:
        self._client = client

    async def retrieve(self) -> CreditsResponse:
        """Reads the credits left in the API wallet. See ``Novitora.credits.retrieve``."""
        data, _ = await self._client._request(_Request("GET", "/v1/credits", auth=True, retry="idempotent"))
        return cast(CreditsResponse, data)


class AsyncOperations:
    def __init__(self, client: AsyncNovitora) -> None:
        self._client = client

    async def list(self) -> List[OperationInfo]:
        data, _ = await self._client._request(_Request("GET", "/v1/operations", auth=False, retry="idempotent"))
        return cast(List[OperationInfo], _list_of(data, "operations", "operations"))

    @overload
    async def run(
        self,
        name: str,
        *,
        file: Optional[FileInput] = ...,
        files: Optional[Sequence[OperationFile]] = ...,
        filename: Optional[str] = ...,
        options: Optional[Mapping[str, Any]] = ...,
        wait: Literal[True] = ...,
        max_wait: float = ...,
        poll_interval: Optional[float] = ...,
    ) -> AsyncConversion: ...

    @overload
    async def run(
        self,
        name: str,
        *,
        file: Optional[FileInput] = ...,
        files: Optional[Sequence[OperationFile]] = ...,
        filename: Optional[str] = ...,
        options: Optional[Mapping[str, Any]] = ...,
        wait: bool,
        max_wait: float = ...,
        poll_interval: Optional[float] = ...,
    ) -> Union[AsyncConversion, PendingJob]: ...

    async def run(
        self,
        name: str,
        *,
        file: Optional[FileInput] = None,
        files: Optional[Sequence[OperationFile]] = None,
        filename: Optional[str] = None,
        options: Optional[Mapping[str, Any]] = None,
        wait: bool = True,
        max_wait: float = DEFAULT_MAX_WAIT,
        poll_interval: Optional[float] = None,
    ) -> Union[AsyncConversion, PendingJob]:
        """Runs an operation. See ``Novitora.operations.run``."""
        request = self._client._operation_request(name, file, files, filename, options)
        return await self._client._start(request, wait=wait, max_wait=max_wait, poll_interval=poll_interval)


class AsyncWebhooks:
    def __init__(self, client: AsyncNovitora) -> None:
        self._client = client

    async def create(
        self, url: str, *, events: Union[str, Sequence[str], None] = None, description: Optional[str] = None
    ) -> WebhookEndpointWithSecret:
        request = _Request(
            "POST", "/v1/webhooks", auth=True, retry="refusals-only", json_body=_webhook_body(url, events, description)
        )
        data, _ = await self._client._request(request)
        return cast(WebhookEndpointWithSecret, data)

    async def list(self) -> List[WebhookEndpoint]:
        data, _ = await self._client._request(_Request("GET", "/v1/webhooks", auth=True, retry="idempotent"))
        return cast(List[WebhookEndpoint], _list_of(data, "data", "webhook endpoints"))

    async def delete(self, endpoint_id: str) -> None:
        await self._client._request(
            _Request("DELETE", f"/v1/webhooks/{quote(endpoint_id, safe='')}", auth=True, retry="idempotent")
        )

    async def deliveries(self, *, limit: Optional[int] = None) -> List[WebhookDelivery]:
        data, _ = await self._client._request(
            _Request("GET", "/v1/webhooks/deliveries", auth=True, retry="idempotent", params={"limit": limit})
        )
        return cast(List[WebhookDelivery], _list_of(data, "data", "webhook deliveries"))

    async def resend_delivery(self, delivery_id: str) -> WebhookResendResponse:
        data, _ = await self._client._request(
            _Request(
                "POST",
                f"/v1/webhooks/deliveries/{quote(delivery_id, safe='')}/resend",
                auth=True,
                retry="refusals-only",
            )
        )
        return cast(WebhookResendResponse, data)


class AsyncNovitora(_Base):
    """The Novitora API client for asyncio.

    >>> from novitora import AsyncNovitora
    >>> async with AsyncNovitora() as client:
    ...     result = await client.convert("report.docx", to="pdf")
    ...     await result.save("report.pdf")
    """

    def __init__(
        self,
        *,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        default_headers: Optional[Mapping[str, str]] = None,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        super().__init__(api_key, base_url, timeout, max_retries, default_headers)
        self._owns_http = http_client is None
        self._http = http_client or httpx.AsyncClient(follow_redirects=False)
        self.credits = AsyncCredits(self)
        self.jobs = AsyncJobs(self)
        self.formats = AsyncFormats(self)
        self.operations = AsyncOperations(self)
        self.webhooks = AsyncWebhooks(self)

    async def close(self) -> None:
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> AsyncNovitora:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def _send(self, request: _Request, url: str, headers: Dict[str, str]) -> httpx.Response:
        with ExitStack() as stack:
            files = self._multipart(request, stack)
            try:
                return await self._http.request(
                    request.method,
                    url,
                    params=request.params or None,
                    headers=headers,
                    files=files,
                    json=request.json_body,
                    timeout=httpx.Timeout(self.timeout, connect=min(self.timeout, 30.0)),
                    # Never followed, even on a caller's client that follows them: httpx would send x-api-key on.
                    follow_redirects=False,
                )
            except httpx.TimeoutException as error:
                raise APITimeoutError("Request timed out.") from error
            except httpx.TransportError as error:
                raise APIConnectionError(f"Connection error: {error}") from error

    async def _request(self, request: _Request) -> Tuple[Any, httpx.Response]:
        url = self._url(request.path)
        headers = self._headers(request, url)
        attempt = 0
        while True:
            try:
                response = await self._send(request, url, headers)
            except APIConnectionError:
                if request.retry == "idempotent" and attempt < self.max_retries:
                    await asyncio.sleep(self._retry_delay(attempt) or 0)
                    attempt += 1
                    continue
                raise
            body = _parse_body(response)
            if response.is_success or response.status_code in request.accept_status:
                return body, response
            if attempt < self.max_retries and self._retryable_status(request.retry, response.status_code):
                delay = self._retry_delay(attempt, response.headers)
                if delay is not None:
                    await asyncio.sleep(delay)
                    attempt += 1
                    continue
            raise make_api_error(response, body)

    @overload
    async def convert(
        self,
        file: Optional[FileInput] = ...,
        *,
        file_url: Optional[str] = ...,
        to: Optional[str] = ...,
        from_: Optional[str] = ...,
        filename: Optional[str] = ...,
        options: Optional[ConversionOptions] = ...,
        signed_url: Optional[str] = ...,
        webhook_url: Optional[str] = ...,
        webhook_secret: Optional[str] = ...,
        wait: Literal[True] = ...,
        max_wait: float = ...,
        poll_interval: Optional[float] = ...,
    ) -> AsyncConversion: ...

    @overload
    async def convert(
        self,
        file: Optional[FileInput] = ...,
        *,
        file_url: Optional[str] = ...,
        to: Optional[str] = ...,
        from_: Optional[str] = ...,
        filename: Optional[str] = ...,
        options: Optional[ConversionOptions] = ...,
        signed_url: Optional[str] = ...,
        webhook_url: Optional[str] = ...,
        webhook_secret: Optional[str] = ...,
        wait: bool,
        max_wait: float = ...,
        poll_interval: Optional[float] = ...,
    ) -> Union[AsyncConversion, PendingJob]: ...

    async def convert(
        self,
        file: Optional[FileInput] = None,
        *,
        file_url: Optional[str] = None,
        to: Optional[str] = None,
        from_: Optional[str] = None,
        filename: Optional[str] = None,
        options: Optional[ConversionOptions] = None,
        signed_url: Optional[str] = None,
        webhook_url: Optional[str] = None,
        webhook_secret: Optional[str] = None,
        wait: bool = True,
        max_wait: float = DEFAULT_MAX_WAIT,
        poll_interval: Optional[float] = None,
    ) -> Union[AsyncConversion, PendingJob]:
        """Converts a file and, by default, waits for the result. See ``Novitora.convert``."""
        request = self._convert_request(
            file, file_url, to, from_, filename, options, signed_url, webhook_url, webhook_secret
        )
        return await self._start(request, wait=wait, max_wait=max_wait, poll_interval=poll_interval)

    async def _start(
        self, request: _Request, *, wait: bool, max_wait: float, poll_interval: Optional[float]
    ) -> Union[AsyncConversion, PendingJob]:
        data, response = await self._request(request)
        request_id = request_id_of(response.headers)
        self._raise_if_refused(response, data)
        if response.status_code == 200:
            return AsyncConversion(self, cast(ConvertCompletedResponse, data), request_id)
        accepted = cast(ConvertAcceptedResponse, data if isinstance(data, dict) else {})
        if not accepted.get("fileId"):
            raise NovitoraError(f"The API answered {response.status_code} without a job id.")
        pending = PendingJob(accepted, request_id)
        if not wait:
            return pending
        return await self.jobs.wait(
            pending.file_id,
            max_wait=max_wait,
            poll_interval=poll_interval,
            status_url=pending.status_url,
            notice=pending.notice,
        )

    async def sign(self, *, from_: str, to: str, expires_in: Optional[int] = None) -> SignedUrlResponse:
        data, _ = await self._request(
            _Request("GET", "/v1/sign", auth=True, retry="idempotent", params=self._sign_params(from_, to, expires_in))
        )
        return cast(SignedUrlResponse, data)
