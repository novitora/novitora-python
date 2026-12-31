# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Results on their way to the caller."""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import struct
from collections import deque
from contextlib import suppress
from contextvars import ContextVar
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

import anyio
import anyio.to_thread

from ._checksum import hex_sha256, repr_digest
from ._clean import safe_name
from ._errors import APIConnectionError, APIError, NovitoraError, about_file
from ._events import Watch
from ._last_calls import Ending, ends_as, time_over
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
    TimeOver,
    Total,
    Within,
    checked,
    pause_before,
    segment,
    send,
    send_json,
)
from ._then_delete import Thing, about, delete_saved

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


class _RestartDownload(Exception):
    """Internal signal to discard partial bytes and restart the download from byte 0."""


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
        thing: Thing,
        total: Optional[Total],
        end: Ending,
    ) -> None:
        self.watch = Watch(settings.told)
        call.watch = self.watch
        self.settings = settings
        self.call = call
        self.options = options
        self.file = file
        self.thing = thing
        self.total = total
        """The clock of ``download()`` or of ``save()``, whichever is over first."""
        self.end = end
        """Hears how the whole download ended: with the last of its bytes, not with the first."""
        self.size: Optional[int] = file.get("size") if file else None
        self.expected_sha256: Optional[str] = hex_sha256(file.get("sha256")) if file else None
        self.hash = hashlib.sha256()
        self.full_tries = 1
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
        header_sha = repr_digest(headers.get("repr-digest"))
        if self.received:
            if tag != self.tag:
                raise NovitoraError("The file changed while it was being downloaded.")
            if self.expected_sha256 is not None and header_sha is not None and header_sha != self.expected_sha256:
                raise NovitoraError("The file changed while it was being downloaded.")
            self.skip = 0 if answer.status == 206 else self.received
        elif header_sha is not None:
            if self.expected_sha256 is not None and header_sha != self.expected_sha256:
                raise not_the_result("the server sent a file with a different checksum")
            self.expected_sha256 = header_sha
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

    def next(self, *, can_restart: bool = False) -> Flow[Optional[Bytes]]:
        try:
            if self.total is None:
                chunk = yield from self.next_chunk(can_restart=can_restart)
            else:
                chunk = yield Within(self.total, self.next_chunk(can_restart=can_restart))
        except _RestartDownload:
            raise
        except BaseException as error:
            self.end(error)
            self.watch.end(error=error)
            if isinstance(error, NovitoraError):
                about(self.thing, error)
            raise
        if chunk is None:
            self.end("ok")
        return chunk

    def tell(self, is_end: bool = False) -> None:
        if self.settings.told:
            self.settings.told.progress("download", self.received, self.size, is_end=is_end or None)

    def next_chunk(self, *, can_restart: bool = False) -> Flow[Optional[Bytes]]:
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
                if self.expected_sha256 is not None and self.hash.hexdigest() != self.expected_sha256:
                    yield Close(self.answer.response)
                    if can_restart and self.settings.repeats(self.options) and self.full_tries < TRIES:
                        raise _RestartDownload()
                    raise ends_as("damaged", NovitoraError("The downloaded file did not match its checksum."))
                self.tell(is_end=True)
                self.watch.end(self.answer)
                return None
            cut = min(self.skip, len(chunk))
            self.skip -= cut
            chunk = chunk[cut:]
            if chunk:
                self.received += len(chunk)
                if self.size is not None and self.received > self.size:
                    self.end("damaged")
                    raise not_the_result(f"more than its {self.size} bytes came")
                if self.expected_sha256 is not None:
                    self.hash.update(chunk)
                if self.received - self.since >= PROGRESS:
                    self.tried = 1
                if self.has_end():
                    self.last.append(chunk[-ZIP_END:])
                    self.kept += len(self.last[-1])
                    while self.kept - len(self.last[0]) >= ZIP_END:
                        self.kept -= len(self.last.popleft())
                self.tell()
                return chunk

    def restart(self) -> Flow[None]:
        """Discards what arrived and starts the download again from byte 0."""

        def work() -> Flow[None]:
            problem = ends_as("damaged", NovitoraError("The downloaded file did not match its checksum."))
            pause = cast(float, pause_before(self.full_tries))
            self.watch.again(problem, pause)
            yield Sleep(pause)
            self.full_tries += 1
            self.received = 0
            self.since = 0
            self.tried = 1
            self.skip = 0
            self.packed = False
            self.tag = None
            self.size = self.file.get("size") if self.file else None
            self.expected_sha256 = hex_sha256(self.file.get("sha256")) if self.file else None
            self.last.clear()
            self.kept = 0
            self.hash = hashlib.sha256()
            call = Call(
                "GET",
                self.call.path,
                headers=self.call.headers,
                auth=self.call.auth,
                attempt=self.full_tries,
                is_step=True,
                watch=self.watch,
            )
            answer = yield from send(self.settings, call, self.options, lambda answer: answer, stream=True)
            yield from self.take(answer)

        try:
            if self.total is None:
                yield from work()
            else:
                yield Within(self.total, work())
        except BaseException as error:
            self.end(error)
            self.watch.end(error=error)
            if isinstance(error, NovitoraError):
                about(self.thing, error)
            raise

    def ask_again(self, cause: Exception) -> Flow[Answer]:
        # Counts the tries itself, so the request below it is sent once each time.
        lost = self.packed or (self.received > 0 and not self.tag) or not self.settings.repeats(self.options)
        headers = self.call.headers
        if self.received and self.tag:
            headers = {**headers, "range": f"bytes={self.received}-", "if-range": self.tag}
        call = Call("GET", self.call.path, headers=headers, auth=self.call.auth, watch=self.watch)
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
            self.watch.again(cause, pause)
            yield Sleep(pause)
            self.tried += 1
            call.attempt = self.tried
            try:
                return (yield from send(self.settings, call, once, lambda answer: answer, stream=True))
            except (APIError, APIConnectionError) as error:
                cause = error


wanted: ContextVar[Optional[Thing]] = ContextVar("novitora_wanted", default=None)
"""What the last download of this task is about. ``save()`` waits for one, and has to say so when its time is over."""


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
    given = checked(options)
    seconds = given.get("max_total")
    total = None if seconds is None else Total(seconds)
    own = cast(RequestOptions, {name: value for name, value in given.items() if name != "max_total"})
    # Until it was read, only its id is known, and that is enough to wait for it.
    thing: Thing = {"id": source} if isinstance(source, str) else cast(Any, source)
    wanted.set(thing)
    settings = settings.begin()

    def work() -> Flow[Reading]:
        nonlocal thing
        kind = {"job": "jobs", "batch": "batches"}.get(str(thing["id"]).partition("_")[0], "files")
        # An error can name a job of which only the id is known.
        if isinstance(source, str) or (kind != "files" and "status" not in thing):
            look = Call("GET", f"/v1/{kind}/{segment(thing['id'])}", is_step=True)
            thing = yield from send_json(settings, look, own)
            wanted.set(thing)
        call, file = place_of(settings, thing)
        call.is_step = True
        # Packed bytes would have other places than those a broken download asks for again.
        call.headers = {"accept-encoding": "identity"}
        reading = Reading(settings, call, own, file, thing, total, end)
        try:
            yield from reading.take((yield from send(settings, call, own, lambda answer: answer, stream=True)))
        except BaseException as error:
            reading.watch.end(error=error)
            raise
        reading.tell()
        return reading

    try:
        if total is None:
            return (yield from work())
        return (yield Within(total, work()))
    except NovitoraError as error:
        about(thing, error)
        raise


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
        self._rest = bytearray()
        """What ``read()`` got and did not give yet."""
        self._is_over = False

    def _taken(self, size: int) -> Bytes:
        end = len(self._rest) if size < 0 else size
        taken = Bytes(self._rest[:end])
        del self._rest[:end]
        return taken


class Download(_Facts):
    """A result on its way to you. Read it once: in a loop, as bytes or as text."""

    def __init__(self, client: Runner, reading: Reading) -> None:
        super().__init__(reading)
        self._client = client

    def _chunks(self, *, can_restart: bool = False) -> Iterator[Bytes]:
        restarting = False
        try:
            if self._rest:
                yield self._taken(-1)
            while (chunk := self._client.run(self._reading.next(can_restart=can_restart))) is not None:
                yield chunk
        except _RestartDownload:
            restarting = True
            raise
        finally:
            if not restarting:
                self.close()

    def __iter__(self) -> Iterator[Bytes]:
        """The bytes as they come. When the connection breaks it goes on where it stopped."""
        yield from self._chunks()

    def read(self, size: Optional[int] = -1, /) -> Bytes:
        """The next bytes, or all that are left. Nothing at the end. For what wants a file that it can read."""
        count = -1 if size is None else size
        while not self._is_over and (count < 0 or len(self._rest) < count):
            self._is_over = True  # unless there is more
            try:
                if (chunk := self._client.run(self._reading.next())) is not None:
                    self._rest += chunk
                    self._is_over = False
            finally:
                if self._is_over:
                    self.close()
        return self._taken(count)

    def bytes(self) -> Bytes:
        can_restart = not self._rest and self._reading.received == 0
        while True:
            try:
                return b"".join(self._chunks(can_restart=can_restart))
            except _RestartDownload:
                self._client.run(self._reading.restart())
                self.size = self._reading.size

    def text(self) -> str:
        return self.bytes().decode(errors="replace")

    def close(self) -> None:
        """Lets go of a result that you do not read to its end."""
        self._reading.end("stopped")
        self._reading.watch.end()
        self._reading.answer.response.close()


class AsyncDownload(_Facts):
    """A result on its way to you. Read it once: with ``async for``, as bytes or as text."""

    def __init__(self, client: AsyncRunner, reading: Reading) -> None:
        super().__init__(reading)
        self._client = client

    async def _chunks(self, *, can_restart: bool = False) -> AsyncIterator[Bytes]:
        restarting = False
        try:
            if self._rest:
                yield self._taken(-1)
            while (chunk := await self._client.run(self._reading.next(can_restart=can_restart))) is not None:
                yield chunk
        except _RestartDownload:
            restarting = True
            raise
        finally:
            if not restarting:
                await self.close()

    async def __aiter__(self) -> AsyncIterator[Bytes]:
        """The bytes as they come. When the connection breaks it goes on where it stopped."""
        async for chunk in self._chunks():
            yield chunk

    async def read(self, size: Optional[int] = -1, /) -> Bytes:
        """The next bytes, or all that are left. Nothing at the end. For what wants a file that it can read."""
        count = -1 if size is None else size
        while not self._is_over and (count < 0 or len(self._rest) < count):
            self._is_over = True  # unless there is more
            try:
                if (chunk := await self._client.run(self._reading.next())) is not None:
                    self._rest += chunk
                    self._is_over = False
            finally:
                if self._is_over:
                    await self.close()
        return self._taken(count)

    async def bytes(self) -> Bytes:
        can_restart = not self._rest and self._reading.received == 0
        while True:
            try:
                return b"".join([chunk async for chunk in self._chunks(can_restart=can_restart)])
            except _RestartDownload:
                await self._client.run(self._reading.restart())
                self.size = self._reading.size

    async def text(self) -> str:
        return (await self.bytes()).decode(errors="replace")

    async def close(self) -> None:
        """Lets go of a result that you do not read to its end."""
        self._reading.end("stopped")
        self._reading.watch.end()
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
    # On Windows a mode says only whether a file can be written, and the system lets nobody replace one that cannot.
    if not target.exists() or os.name == "nt":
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


def _tell(target: Union[str, os.PathLike[str]], thing: Thing, error: BaseException) -> None:
    """Names the job, and makes an error of the disk one of ours."""
    if isinstance(error, OSError) and not isinstance(error, NovitoraError):
        raise about(thing, about_file(f"The result cannot be saved as {os.fspath(target)}", error)) from error
    about(thing, error)


def _to_disk(path: Path) -> None:
    """Waits until the bytes are on the disk itself, and not only in the memory of the system."""
    # Windows wants the right to write for this. Elsewhere it is not needed, and a file can be there only to be read.
    place = os.open(path, os.O_RDWR if os.name == "nt" else os.O_RDONLY)
    try:
        os.fsync(place)
    finally:
        os.close(place)


def _put(partial: Path, target: Path, is_last_copy: bool, size: Optional[int]) -> None:
    """Gives the whole file its name."""
    if is_last_copy:
        # `size` as it is known at the end: after a break the server may have said it for the first time.
        there = partial.stat().st_size
        if size is not None and there != size:
            raise NovitoraError(
                f"Only {there} of its {size} bytes were left, because the result was read before. "
                "Nothing is saved or deleted."
            )
        _to_disk(partial)
    os.replace(partial, target)
    if is_last_copy:
        # The new name as well. Windows cannot do that for a folder.
        with suppress(OSError):
            _to_disk(target.parent)


def _limit(result: _Facts, total: Optional[Total]) -> None:
    reading = result._reading
    if total and (reading.total is None or total.end < reading.total.end):
        reading.total = total


def _delete(result: _Facts, target: Path, total: Optional[Total]) -> Flow[None]:
    reading = result._reading
    thing = reading.thing
    words = f"The result is saved as {target}, but what our servers have of {thing.get('id')} is not deleted"

    def work() -> Flow[None]:
        try:
            # Without a length nobody can tell whether the last byte is here.
            if reading.size is None:
                raise NovitoraError("the server did not say how long the result is.")
            yield from delete_saved(reading.settings, thing, {})
        except TimeOver as over:
            over.args = (f"{words}, or not all of it.",)
            raise
        except Exception as error:
            raise about(thing, NovitoraError(f"{words}: {error}")) from error

    try:
        if total is None:
            yield from work()
        else:
            yield Within(total, work())
    except NovitoraError as error:
        about(thing, error)
        raise


PathOf = Union[str, os.PathLike[str]]


@overload
def save(download: Download, path: PathOf, *, max_total: Optional[float] = None, then_delete: bool = False) -> Path: ...
@overload
def save(
    download: Union[AsyncDownload, Awaitable[AsyncDownload]],
    path: PathOf,
    *,
    max_total: Optional[float] = None,
    then_delete: bool = False,
) -> Awaitable[Path]: ...
def save(
    download: Union[Download, AsyncDownload, Awaitable[AsyncDownload]],
    path: PathOf,
    *,
    max_total: Optional[float] = None,
    then_delete: bool = False,
) -> Union[Path, Awaitable[Path]]:
    """Saves a result, and gives the path it was saved to.

    ``path`` is a file, or a folder when it ends with ``/`` or is one already: there the result keeps its own name.
    Missing folders are made, and a file of the same name is replaced. Until the last byte is here nothing stands at
    that path, so a broken download leaves no half a file. With ``AsyncNovitora`` you ``await`` it.

    ``max_total`` is the most seconds that fetching and saving may take.

    ``then_delete`` deletes the job from our servers as soon as its result is whole and on the disk, and with it the
    files that the library sent for it. Files that you sent or named by their id stay. When the job has a file that this
    did not save, such as the text of ``ocr-pdf``, only what was saved is deleted, and a line in the log says so. When
    the result is saved and cannot be deleted, you get an error that says so.
    """
    total = None if max_total is None else Total(max_total)
    if not isinstance(download, Download):
        return _save_async(download, path, total, then_delete)
    _limit(download, total)
    target: Optional[Path] = None
    partial: Optional[Path] = None
    can_restart = not download._rest and download._reading.received == 0
    try:
        target, partial = places(download.name, path)
        while True:
            try:
                with _make_ready(target, partial, download) as file:
                    for chunk in download._chunks(can_restart=can_restart):
                        file.write(chunk)
                break
            except _RestartDownload:
                with suppress(OSError):
                    partial.unlink()
                download._client.run(download._reading.restart())
                download.size = download._reading.size
        _put(partial, target, then_delete, download._reading.size)
    except BaseException as error:
        if partial:
            with suppress(OSError):
                partial.unlink()
        download.close()
        _tell(target or path, download._reading.thing, error)
        raise
    if then_delete:
        download._client.run(_delete(download, target, total))
    return target


async def _in_time(total: Optional[Total], coming: Awaitable[AsyncDownload]) -> AsyncDownload:
    if total is None:
        return await coming
    wanted.set(None)
    before = time_over.set(total)
    try:
        with anyio.move_on_after(total.left()):
            return await coming
    finally:
        time_over.reset(before)
    raise about(wanted.get(), total.error(TimeOver()))


async def _save_async(
    download: Union[AsyncDownload, Awaitable[AsyncDownload]], path: PathOf, total: Optional[Total], then_delete: bool
) -> Path:
    if isinstance(download, AsyncDownload):
        result = download
    else:
        result = await _in_time(total, download)
    _limit(result, total)
    target: Optional[Path] = None
    partial: Optional[Path] = None
    can_restart = not result._rest and result._reading.received == 0
    try:
        target, partial = places(result.name, path)
        while True:
            try:
                with _make_ready(target, partial, result) as file:
                    async for chunk in result._chunks(can_restart=can_restart):
                        await anyio.to_thread.run_sync(file.write, chunk)
                break
            except _RestartDownload:
                with suppress(OSError):
                    partial.unlink()
                await result._client.run(result._reading.restart())
                result.size = result._reading.size
        await anyio.to_thread.run_sync(_put, partial, target, then_delete, result._reading.size)
    except BaseException as error:
        if partial:
            with suppress(OSError):
                partial.unlink()
        await result.close()  # in a task that was stopped nothing after an `await` may run
        _tell(target or path, result._reading.thing, error)
        raise
    if then_delete:
        await result._client.run(_delete(result, target, total))
    return target
