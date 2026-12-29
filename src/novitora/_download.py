# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Results on their way to the caller."""

from __future__ import annotations

import os
import re
import secrets
import struct
from collections import deque
from contextlib import suppress
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Awaitable,
    BinaryIO,
    Deque,
    Iterator,
    Mapping,
    Optional,
    Tuple,
    Union,
    cast,
    overload,
)
from urllib.parse import unquote

import anyio.to_thread

from ._clean import safe_name
from ._errors import APIConnectionError, APIError, NovitoraError, about_file
from ._last_calls import Ending
from ._steps import (
    TRIES,
    Answer,
    Broken,
    Call,
    Close,
    Flow,
    NextChunk,
    RequestOptions,
    Settings,
    Sleep,
    pause_before,
    segment,
    send,
    send_json,
)

if TYPE_CHECKING:
    from ._runners import AsyncRunner, Runner

PROGRESS = 64 * 1024
"""After this many bytes from one connection its break is a new one, with three tries of its own."""
DownloadSource = Union[str, Mapping[str, object]]
"""A job, a batch or a file, as the API gave it, or its id."""

Bytes = bytes  # the results have a method with that name


def name_in(header: str) -> Optional[str]:
    if found := re.search(r"filename\*\s*=\s*utf-8''([^;]+)", header, re.IGNORECASE):
        return unquote(found[1].strip())
    found = re.search(r'filename\s*=\s*(?:"([^"]*)"|([^;"]+))', header, re.IGNORECASE)
    return (found[1] or found[2] or "").strip() if found else None


def about(thing: Mapping[str, Any], error: NovitoraError) -> None:
    """Names the job or the batch on an error, so whoever catches it goes on with that and does not pay for it again."""
    kind = str(thing["id"]).partition("_")[0]
    if kind in ("job", "batch") and getattr(error, kind) is None:
        setattr(error, kind, thing)


def place_of(settings: Settings, thing: Mapping[str, Any]) -> Tuple[Call, Optional[Mapping[str, Any]]]:
    """Where the bytes are: the link, or the API itself when there is none. And what the API knows of the file, when it
    is a single one: nobody knows the name and the size of a ZIP before it comes."""
    if "counts" in thing:
        # Without a link the API says why: the batch has not ended, or it has no ZIP.
        if thing["download_url"]:
            return Call("GET", settings.link(thing["download_url"]), auth=False), None
        return Call("GET", f"/v1/batches/{segment(thing['id'])}/content"), None
    if "outputs" not in thing:
        if thing.get("url"):
            return Call("GET", settings.link(thing["url"]), auth=False), thing
        return Call("GET", f"/v1/files/{segment(thing['id'])}/content"), thing
    if thing["status"] == "succeeded" and thing["output_count"] == 0:
        raise NovitoraError(f"The job {thing['id']} made no file. What it found is in `data`.")
    results = [file for file in thing["outputs"] if file.get("label") is None]
    file = results[0] if len(results) == 1 else None
    if thing["download_url"]:
        return Call("GET", settings.link(thing["download_url"]), auth=False), file
    return Call("GET", f"/v1/jobs/{segment(thing['id'])}/content"), file


def not_the_result(why: str) -> NovitoraError:
    """A network can answer with a page of its own, to sign in or to say no. Saved as ``report.pdf`` it would pass for
    the result."""
    return NovitoraError(f"This is not the result: {why}.")


ZIP_END = 20 + 22 + 0xFFFF
"""The most that can stand in a ZIP behind the list of its files: two short records, with a remark."""


def is_whole_zip(end: Bytes, length: int) -> bool:
    """Whether a ZIP of ``length`` bytes with this ``end`` is whole. Its last record says where the list of its files
    stands."""
    at = len(end)
    while (at := end.rfind(b"PK\x05\x06", 0, at)) >= 0:
        if at + 22 > len(end):
            continue
        size, start, remark = struct.unpack_from("<IIH", end, at + 12)
        if at + 22 + remark != len(end):
            continue
        # When the places do not fit, it is the end of a ZIP that stands inside this one.
        place = length - len(end) + at
        if size + start == place:
            return True
        # A big one (ZIP64) has two more records in between, of 56 and 20 bytes. The second says where the first is.
        if at >= 20 and struct.unpack_from("<4s4xQ", end, at - 20) == (b"PK\x06\x07", place - 76):
            return True
    return False


class Reading:
    """A download that goes on where it stopped when the connection breaks."""

    answer: Answer
    """The one that is being read now."""

    def __init__(
        self,
        settings: Settings,
        call: Call,
        options: RequestOptions,
        file: Optional[Mapping[str, Any]],
        thing: Mapping[str, Any],
        end: Ending,
    ) -> None:
        self.thing = thing
        self.settings = settings
        self.call = call
        self.options = options
        self.file = file
        self.end = end
        """Hears how the whole download ended: with the last of its bytes, not with the first."""
        self.size: Optional[int] = file.get("size") if file else None
        self.tag: Optional[str] = None
        self.packed = False
        self.received = 0
        self.since = 0
        """Where the connection that is open now began."""
        self.tried = 1
        self.skip = 0
        self.is_zip = False
        self.last: Deque[Bytes] = deque()
        """Pieces of a ZIP, whose end says whether it is whole."""
        self.kept = 0

    def check(self, answer: Answer) -> None:
        """Looks at an answer before any of its bytes count: is it the result, or the rest of what is here already?"""
        if answer.status == 204:
            raise not_the_result("an empty answer came")
        headers = answer.headers
        tag = headers.get("etag")
        if self.received:
            if tag != self.tag:
                raise NovitoraError("The file changed while it was being downloaded.")
            self.skip = 0 if answer.status == 206 else self.received
        # Some send a part also to a request that asked for no part.
        if answer.status == 206:
            part = re.match(r"bytes (\d+)-\d+/(\d+)?", headers.get("content-range", ""))
            if not part or int(part[1]) != self.received:
                raise NovitoraError("The server sent another part of the file than asked for.")
            # It may send less than was asked for, and end as if that were all. Only the whole length tells.
            if self.size is None and part[2]:
                self.size = int(part[2])
            if self.size is None:
                raise NovitoraError("The server does not say how much of the file is missing.")
        codings = {one.strip() for one in headers.get("content-encoding", "").lower().split(",")} - {"", "identity"}
        self.packed = bool(codings)
        if codings - {"gzip", "deflate"}:  # httpx unpacks others only with more packages
            raise not_the_result(f"it came packed as {headers['content-encoding']!r}")
        if self.received:
            return
        length = headers.get("content-length", "")
        told = int(length) if length.isdecimal() and not self.packed and answer.status != 206 else None
        if self.size is None:
            self.size = told
        if self.file is None and headers.get("content-type", "").lower().startswith("text/html"):
            raise not_the_result("a web page came instead of the files")
        if told is not None and told != self.size:
            raise not_the_result(f"{told} bytes came, and it has {self.size}")
        self.is_zip = self.file is None and headers.get("content-type", "").lower().startswith("application/zip")
        # Without a strong mark nobody can tell whether the rest still belongs to the same file.
        self.tag = tag if tag and not tag.startswith("W/") else None

    def has_end(self) -> bool:
        return self.is_zip

    def take(self, answer: Answer) -> Flow[None]:
        try:
            self.check(answer)
        except NovitoraError:
            self.end("damaged")
            yield Close(answer.response)
            raise
        self.answer = answer
        self.since = self.received
        self.tried = max(self.tried, answer.tried)  # the tries before the first byte count as well

    def next(self) -> Flow[Optional[Bytes]]:
        try:
            chunk = yield from self.next_chunk()
        except BaseException as error:
            self.end(error)
            if isinstance(error, NovitoraError):
                about(self.thing, error)
            raise
        if chunk is None:
            self.end("ok")
        return chunk

    def next_chunk(self) -> Flow[Optional[Bytes]]:
        while True:
            try:
                chunk: Optional[Bytes] = yield NextChunk(self.answer.chunks)
                missing = max(self.skip, (self.size or 0) - self.received)
                if chunk is None and missing > 0:
                    raise Broken(f"{missing} bytes are missing")
                if chunk is None and self.has_end() and not is_whole_zip(b"".join(self.last), self.received):
                    self.size = None  # whoever cut it named the size of what was left
                    raise Broken("the end of the ZIP is missing")
            except Broken as cause:
                yield Close(self.answer.response)
                yield from self.take((yield from self.ask_again(cause)))
                continue
            if chunk is None:
                return None
            cut = min(self.skip, len(chunk))
            self.skip -= cut
            chunk = chunk[cut:]
            if chunk:
                self.received += len(chunk)
                if self.size is not None and self.received > self.size:
                    self.end("damaged")
                    raise not_the_result(f"more than its {self.size} bytes came")
                if self.received - self.since >= PROGRESS:
                    self.tried = 1
                if self.has_end():
                    self.last.append(chunk[-ZIP_END:])
                    self.kept += len(self.last[-1])
                    while self.kept - len(self.last[0]) >= ZIP_END:
                        self.kept -= len(self.last.popleft())
                return chunk

    def ask_again(self, cause: Exception) -> Flow[Answer]:
        # Counts the tries itself, so the request below it is sent once each time.
        lost = self.packed or (self.received > 0 and not self.tag) or not self.settings.repeats(self.options)
        headers = self.call.headers
        if self.received and self.tag:
            headers = {**headers, "range": f"bytes={self.received}-", "if-range": self.tag}
        call = Call("GET", self.call.path, headers=headers, auth=self.call.auth)
        call.is_step = True
        once = cast(RequestOptions, {**self.options, "retries": False})
        while True:
            if isinstance(cause, APIError):
                pause = pause_before(self.tried, cause.headers) if cause.retryable else None
            else:
                pause = pause_before(self.tried)
            if lost or self.tried >= TRIES or pause is None:
                if isinstance(cause, NovitoraError):
                    raise cause
                raise APIConnectionError(f"The download broke off: {cause}") from cause
            yield Sleep(pause)
            self.tried += 1
            call.attempt = self.tried
            try:
                return (yield from send(self.settings, call, once, lambda answer: answer, stream=True))
            except (APIError, APIConnectionError) as error:
                cause = error


def open_download(settings: Settings, source: DownloadSource, options: RequestOptions) -> Flow[Reading]:
    end = settings.calls.begin("download")
    try:
        return (yield from begin_download(settings, source, options, end))
    except BaseException as error:
        end(error)
        raise


def begin_download(settings: Settings, source: DownloadSource, options: RequestOptions, end: Ending) -> Flow[Reading]:
    if not isinstance(cast(object, source), str) and not (isinstance(cast(object, source), Mapping) and "id" in source):
        raise NovitoraError("download() takes a job, a batch or a file, or the id of one.")
    # Until it was read, only its id is known, and that is enough to wait for it.
    thing: Mapping[str, Any] = {"id": source} if isinstance(source, str) else cast(Any, source)
    try:
        kind = {"job": "jobs", "batch": "batches"}.get(str(thing["id"]).partition("_")[0], "files")
        # An error can name a job of which only the id is known.
        if isinstance(source, str) or (kind != "files" and "status" not in thing):
            look = Call("GET", f"/v1/{kind}/{segment(thing['id'])}", is_step=True)
            thing = yield from send_json(settings, look, options)
        call, file = place_of(settings, thing)
        call.is_step = True
        # Packed bytes would have other places than those a broken download asks for again.
        call.headers = {"accept-encoding": "identity"}
        reading = Reading(settings, call, options, file, thing, end)
        yield from reading.take((yield from send(settings, call, options, lambda answer: answer, stream=True)))
    except NovitoraError as error:
        about(thing, error)
        raise
    return reading


class _Facts:
    def __init__(self, reading: Reading) -> None:
        self._reading = reading
        headers = reading.answer.headers
        name = reading.file.get("name") if reading.file else None
        self.content_type: Optional[str] = headers.get("content-type")
        self.is_zip: bool = reading.is_zip
        """True for a ZIP with all files of a job that has several, or with all results of a batch."""
        self.name: str = safe_name(
            name or name_in(headers.get("content-disposition", "")), "result.zip" if self.is_zip else "result"
        )
        """A plain file name, safe to save as it is."""
        self.size: Optional[int] = reading.size
        """Bytes, or None when the server did not say."""


class Download(_Facts):
    """A result on its way to you. Read it once: in a loop, as bytes or as text."""

    def __init__(self, client: Runner, reading: Reading) -> None:
        super().__init__(reading)
        self._client = client

    def __iter__(self) -> Iterator[Bytes]:
        """The bytes as they come. When the connection breaks it goes on where it stopped."""
        try:
            while (chunk := self._client.run(self._reading.next())) is not None:
                yield chunk
        finally:
            self.close()

    def bytes(self) -> Bytes:
        return b"".join(self)

    def text(self) -> str:
        return self.bytes().decode(errors="replace")

    def close(self) -> None:
        """Lets go of a result that you do not read to its end."""
        self._reading.end("stopped")
        self._reading.answer.response.close()


class AsyncDownload(_Facts):
    """A result on its way to you. Read it once: with ``async for``, as bytes or as text."""

    def __init__(self, client: AsyncRunner, reading: Reading) -> None:
        super().__init__(reading)
        self._client = client

    async def __aiter__(self) -> AsyncIterator[Bytes]:
        """The bytes as they come. When the connection breaks it goes on where it stopped."""
        try:
            while (chunk := await self._client.run(self._reading.next())) is not None:
                yield chunk
        finally:
            await self.close()

    async def bytes(self) -> Bytes:
        return b"".join([chunk async for chunk in self])

    async def text(self) -> str:
        return (await self.bytes()).decode(errors="replace")

    async def close(self) -> None:
        """Lets go of a result that you do not read to its end."""
        self._reading.end("stopped")
        await self._reading.answer.response.aclose()


def places(name: str, path: Union[str, os.PathLike[str]]) -> Tuple[Path, Path]:
    """Where the result goes, and where its bytes wait until all of them are here."""
    target = Path(path)
    if os.fspath(path).endswith(("/", os.sep)) or target.is_dir():
        target = target / name
    target = target.absolute()
    # Not the file's own name with something added: that could be longer than a disk allows.
    return target, target.with_name(f".novitora-{secrets.token_hex(6)}.part")


def _make_ready(target: Path, partial: Path, result: _Facts) -> BinaryIO:
    if result.is_zip and target.suffix.lower() != ".zip":
        raise NovitoraError(
            "The result is several files, so it comes as a ZIP. End the path with .zip, or take the files one by one: "
            "`jobs.outputs(id)` has those of a job, and `jobs.list(batch_id=…)` the jobs of a batch."
        )
    # As root, the result would take the place of a device, such as /dev/null. A link to a file is replaced, never
    # followed: in a folder that others can write to, it could lead to any file of this user.
    if target.exists() and not target.is_file():
        raise NovitoraError(f'"{target}" is not a file, perhaps a folder.')
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        return open(partial, "xb")
    # What only its owner could read stays so, from the first byte on.
    mode = target.stat().st_mode & 0o777
    file = open(partial, "xb", opener=lambda path, flags: os.open(path, flags, mode))  # noqa: SIM115
    try:
        os.chmod(partial, mode)
    except BaseException:
        file.close()  # an open file cannot be removed on Windows
        raise
    return file


def _tell(target: Union[str, os.PathLike[str]], error: BaseException) -> None:
    """Makes an error of the disk one of ours."""
    if isinstance(error, OSError) and not isinstance(error, NovitoraError):
        raise about_file(f"The result cannot be saved as {os.fspath(target)}", error) from error


@overload
def save(download: Download, path: Union[str, os.PathLike[str]]) -> Path: ...
@overload
def save(
    download: Union[AsyncDownload, Awaitable[AsyncDownload]], path: Union[str, os.PathLike[str]]
) -> Awaitable[Path]: ...
def save(
    download: Union[Download, AsyncDownload, Awaitable[AsyncDownload]], path: Union[str, os.PathLike[str]]
) -> Union[Path, Awaitable[Path]]:
    """Saves a result, and gives the path it was saved to.

    ``path`` is a file, or a folder when it ends with ``/`` or is one already: there the result keeps its own name.
    Missing folders are made, and a file of the same name is replaced. Until the last byte is here nothing stands at
    that path, so a broken download leaves no half a file. With ``AsyncNovitora`` you ``await`` it.
    """
    if not isinstance(download, Download):
        return _save_async(download, path)
    target: Optional[Path] = None
    partial: Optional[Path] = None
    try:
        target, partial = places(download.name, path)
        with _make_ready(target, partial, download) as file:
            for chunk in download:
                file.write(chunk)
        os.replace(partial, target)
    except BaseException as error:
        if partial:
            with suppress(OSError):
                partial.unlink()
        download.close()
        _tell(target or path, error)
        raise
    return target


async def _save_async(
    download: Union[AsyncDownload, Awaitable[AsyncDownload]], path: Union[str, os.PathLike[str]]
) -> Path:
    result = download if isinstance(download, AsyncDownload) else await download
    target: Optional[Path] = None
    partial: Optional[Path] = None
    try:
        target, partial = places(result.name, path)
        with _make_ready(target, partial, result) as file:
            async for chunk in result:
                await anyio.to_thread.run_sync(file.write, chunk)
        os.replace(partial, target)
    except BaseException as error:
        if partial:
            with suppress(OSError):
                partial.unlink()
        await result.close()  # in a task that was stopped nothing after an `await` may run
        _tell(target or path, error)
        raise
    return target
