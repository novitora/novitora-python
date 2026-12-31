# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""What a field takes that wants a file, and how files are sent."""

from __future__ import annotations

import base64
import binascii
import errno
import hashlib
import io
import math
import os
import re
import stat
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Generator,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
    Union,
    cast,
)

from ._clean import one_line
from ._errors import APIError, InvalidRequestError, NotFoundError, NovitoraError, about_file
from ._last_calls import ends_as
from ._steps import (
    TRIES,
    All,
    Broken,
    Call,
    Flow,
    Gated,
    Locked,
    RequestOptions,
    Settings,
    Sleep,
    Work,
    json_of,
    lower,
    new_repeat_key,
    pause_before,
    plain,
    segment,
    send,
    send_json,
    upload_key,
)
from ._streams import StreamFile

if TYPE_CHECKING:
    from .types import FileObject

REFERENCE = re.compile(r"https?://|data:|[a-z]+_[A-Za-z0-9]+\Z", re.IGNORECASE)
ID = re.compile(r"[a-z]+_[A-Za-z0-9]+")
FILE_FIELDS = ("file", "files", "subtitles")
ONE_REQUEST = 20 * 1024 * 1024
"""Files up to this size go through the API in one request, bigger ones in parts. It never changes: a repeat with the
same key has to be the same request, also from a newer version of this library."""
PART = 8 * 1024 * 1024
PARTS = 40
BIG_PART = 4 * PART
MOST_PARTS = 1000
"""A stream goes out in parts of 8 MB, in bigger ones when that would make more than 40 of them. The same in every
language, and like ``ONE_REQUEST`` none of the four ever changes: a repeat with the same key has to ask for the same
parts."""
HELD = 64 * 1024 * 1024
"""Bytes of a stream that are held at the same time. A part is held until the API has it, because no stream can be read
twice."""
MOST_JOBS = 1000
"""What a batch takes. It only keeps somebody from sending thousands of files for a batch that is then refused."""
EMPTY = "data:application/octet-stream;base64,"
"""The bytes themselves, inside the call. An empty file cannot be sent on its own; so only its own job fails."""
CHUNK = 256 * 1024
ROUNDS = 5


class File:
    """A file with a name: ``File(data, "photo.heic")``. ``data`` is bytes, or a file that was opened with ``"rb"``."""

    def __init__(self, data: Union[bytes, bytearray, memoryview, IO[bytes], Path], name: str) -> None:
        self.data = data
        self.name = name


def from_path(path: Union[str, os.PathLike[str]], *, name: Optional[str] = None) -> File:
    """A file on this machine, for any field that takes a file. It is read piece by piece while it is sent."""
    place = Path(path)
    return File(place, name or place.name)


LocalFile = Union[File, StreamFile, bytes, bytearray, memoryview, IO[bytes]]
FileInput = Union[str, Mapping[str, object], LocalFile]
"""What a field takes that wants a file:

- **text:** a link (``https://…``), the id of a file (``file_…``) or of a job (``job_…``), or ``data:…;base64,…``;
- **a job or a file** as the API gave it, so the result of one tool goes straight into the next;
- **the file itself:** ``from_path("invoice.docx")``, ``File(data, "photo.heic")``, bytes, or a file opened
  with ``"rb"``;
- **a file that is still on its way:** ``from_stream(stream, name="film.mov", size=…)``.

Text is never a path on the disk. So an address that somebody else gives you can never make your server send one of its
own files."""


class Source:
    """The bytes of a file, which can be read from any place, and more than once."""

    def __init__(self, data: Union[bytes, bytearray, memoryview, IO[bytes], Path], field: str) -> None:
        self.path: Optional[Path] = None
        self.stream: Optional[IO[bytes]] = None
        self.bytes: Union[bytes, bytearray] = b""
        self.start = 0
        self.lock = threading.Lock()
        if isinstance(data, Path):
            self.path = data
            try:
                found = os.stat(data)
                # Opening it always would take one of the few files that a program may have open.
                if stat.S_ISREG(found.st_mode) and not os.access(data, os.R_OK):
                    open(data, "rb").close()
            except OSError as error:
                raise about_file(f"The file {os.path.abspath(data)} cannot be read", error) from error
            if not stat.S_ISREG(found.st_mode):
                raise NovitoraError(f'"{data}" is not a file, perhaps a folder.')
            self.size = found.st_size
        elif isinstance(data, (bytes, bytearray, memoryview)):
            self.bytes = bytes(data)
            self.size = len(self.bytes)
        elif isinstance(data, io.TextIOBase):
            raise NovitoraError(f'`{field}` is a file that was opened as text: open it with "rb".')
        elif callable(getattr(data, "seekable", None)) and data.seekable():
            self.stream = data
            self.start = data.tell()
            self.size = data.seek(0, os.SEEK_END) - self.start
            data.seek(self.start)
        else:
            self.bytes = data.read()
            self.size = len(self.bytes)

    def read(self, offset: int, length: int) -> Iterator[bytes]:
        if self.path is not None:
            return self.read_path(self.path, offset, length)
        return self.read_given(offset, length)

    def read_path(self, path: Path, offset: int, length: int) -> Iterator[bytes]:
        file: Optional[IO[bytes]] = None
        try:
            file = open(path, "rb")  # noqa: SIM115
            file.seek(offset)
            while length > 0:
                chunk = file.read(min(CHUNK, length))
                if not chunk:
                    raise NovitoraError("The file became shorter while it was being sent.")
                length -= len(chunk)
                if not length:
                    file.close()  # before the last bytes go: many small files at once need no place of their own
                yield chunk
        except OSError as error:
            if error.errno in (errno.EMFILE, errno.ENFILE):
                # Others end soon, and then there is a place again. So it is tried again like a broken connection.
                raise Broken("this program has too many files open") from error
            raise about_file(f"The file {os.path.abspath(path)} cannot be read", error) from error
        finally:
            if file is not None:
                file.close()

    def read_given(self, offset: int, length: int) -> Iterator[bytes]:
        while length > 0:
            wanted = min(CHUNK, length)
            if self.stream is not None:
                with self.lock:
                    self.stream.seek(self.start + offset)
                    chunk = self.stream.read(wanted)
            else:
                chunk = bytes(memoryview(self.bytes)[offset : offset + wanted])
            if not chunk:
                raise NovitoraError("The file became shorter while it was being sent.")
            offset += len(chunk)
            length -= len(chunk)
            yield chunk


Piece = Union[bytes, Tuple[Source, int, int], Tuple[Source, int, int, List[bytes]]]


class Body:
    """What a request sends: its length is known before it goes, and it can go again."""

    def __init__(self, pieces: List[Piece]) -> None:
        self.pieces = pieces
        self.size = sum(len(piece) if isinstance(piece, bytes) else piece[2] for piece in pieces)

    def __iter__(self) -> Iterator[bytes]:
        for piece in self.pieces:
            if isinstance(piece, bytes):
                yield piece
            elif len(piece) == 3:
                source, offset, length = piece
                yield from source.read(offset, length)
            else:
                source, offset, length, sink = piece
                digest = hashlib.sha256()
                for chunk in source.read(offset, length):
                    digest.update(chunk)
                    yield chunk
                sink[:] = [digest.digest()]


class Opened(NamedTuple):
    source: Source
    name: str


def held(body: bytearray) -> Source:
    """Bytes of our own, which nobody changes any more. So they are not copied."""
    source = Source(b"", "file")
    source.bytes = body
    source.size = len(body)
    return source


def last_part(name: str) -> str:
    # On Linux a name can be any bytes. What is no text in it cannot be sent.
    return re.sub(r"[\ud800-\udfff]", "\ufffd", re.split(r"[\\/]", name)[-1]) or "file"


def open_file(value: object, field: str) -> Opened:
    name: object = "file"
    if isinstance(value, File):
        value, name = value.data, value.name
    elif not isinstance(value, (bytes, bytearray, memoryview)):
        name = getattr(value, "name", None)
    source = Source(cast(Any, value), field)
    # An open file that has no name on the disk gives a number.
    return Opened(source, last_part(name) if isinstance(name, str) else "file")


def reference_of(value: object, field: str) -> Optional[str]:
    """The text for a field, or None when the bytes have to be sent."""
    if isinstance(value, str):
        if REFERENCE.match(value):
            return value
        # Without the text itself: it can be a link with a secret in it, or what stands in somebody's file.
        raise NovitoraError(
            f"`{field}` is a text, but neither a link nor an id. A link starts with https://. "
            'For a file on your disk use from_path("…").'
        )
    if isinstance(value, Mapping):
        found = cast(Mapping[str, object], value).get("id")
        return found if isinstance(found, str) and ID.fullmatch(found) else None
    return None


def is_file(value: object) -> bool:
    return isinstance(value, (File, StreamFile, bytes, bytearray, memoryview)) or callable(getattr(value, "read", None))


def quoted(text: str) -> str:
    return text.replace('"', "%22").replace("\r", "%0D").replace("\n", "%0A")


def form_of(fields: List[Tuple[str, Union[str, Opened]]], digest: Optional[List[bytes]] = None) -> Dict[str, Any]:
    """A form, as the part of a ``Call`` that sends it."""
    boundary = f"novitora-{uuid.uuid4()}"
    pieces: List[Piece] = []
    for field, value in fields:
        head = f'--{boundary}\r\nContent-Disposition: form-data; name="{quoted(field)}"'
        if isinstance(value, str):
            pieces.append(f"{head}\r\n\r\n{value}\r\n".encode(errors="replace"))
            continue
        kind = "Content-Type: application/octet-stream"
        pieces.append(f'{head}; filename="{quoted(value.name)}"\r\n{kind}\r\n\r\n'.encode(errors="replace"))
        if digest is None:
            pieces.append((value.source, 0, value.source.size))
        else:
            pieces.append((value.source, 0, value.source.size, digest))
        pieces.append(b"\r\n")
    pieces.append(f"--{boundary}--\r\n".encode())
    return {"body": Body(pieces), "headers": {"content-type": f"multipart/form-data; boundary={boundary}"}}


REPR_DIGEST = re.compile(r"(?:^|,)\s*sha-256=:([A-Za-z0-9+/]{43}=):\s*(?=,|$)")


def hex_sha256(value: object) -> Optional[str]:
    return value.strip().lower() or None if isinstance(value, str) else None


def content_digest(digest: bytes) -> str:
    return f"sha-256=:{base64.b64encode(digest).decode('ascii')}:"


def repr_digest(header: Optional[str]) -> Optional[str]:
    found = REPR_DIGEST.search(header) if header else None
    if not found:
        return None
    try:
        raw = base64.b64decode(found[1], validate=True)
    except (binascii.Error, ValueError):
        return None
    return raw.hex() if len(raw) == 32 else None


def has_checksum(uploaded: Mapping[str, Any]) -> bool:
    return hex_sha256(uploaded.get("sha256")) is not None or hex_sha256(uploaded.get("sha256_parts")) is not None


def matches_file(
    uploaded: Mapping[str, Any],
    whole: Optional[bytes],
    parts: Optional[Sequence[bytes]],
    size: Optional[int] = None,
) -> bool:
    server_sha = hex_sha256(uploaded.get("sha256"))
    server_parts = hex_sha256(uploaded.get("sha256_parts"))
    if server_sha is not None and whole is not None:
        return server_sha == whole.hex()
    if server_parts is not None and parts is not None:
        return server_parts == hashlib.sha256(b"".join(parts)).hexdigest()
    if size is not None and isinstance(uploaded.get("size"), int):
        return uploaded["size"] == size
    return True


def hash_source(source: Source, offset: int, length: int) -> bytes:
    digest = hashlib.sha256()
    for chunk in source.read(offset, length):
        digest.update(chunk)
    return digest.digest()


def digest_of(
    source: Source,
    offset: int,
    length: int,
    patient: Optional[Callable[[], bool]] = None,
) -> Flow[bytes]:
    for tried in range(1, TRIES + 1):
        try:
            return (yield Work(lambda: hash_source(source, offset, length)))
        except Broken as error:
            if tried >= TRIES:
                raise NovitoraError(f"The file cannot be read: {error}") from error
            pause = cast(float, pause_before(tried))
            yield Sleep(pause)
            if patient and not patient():
                raise NovitoraError("Another file could not be sent, so this one is not sent either.") from None
    raise AssertionError("unreachable")


def wait_pause(pause: float, patient: Optional[Callable[[], bool]]) -> Flow[None]:
    left = pause
    while left > 0:
        if patient and not patient():
            raise NovitoraError("Another file could not be sent, so this one is not sent either.")
        step = min(left, 1.0) if patient else left
        yield Sleep(step)
        left -= step


def send_small(
    settings: Settings,
    file: Opened,
    own: RequestOptions,
    patient: Optional[Callable[[], bool]],
) -> Flow[Tuple[FileObject, bool]]:
    sent_digest: List[bytes] = []
    call = Call(
        "POST",
        "/v1/files",
        takes_key=True,
        patient=patient,
        is_step=True,
        **form_of([("file", file)], sent_digest),
    )
    uploaded: FileObject = yield Gated(send_json(settings, call, own))
    whole = sent_digest[0] if sent_digest else None
    return uploaded, matches_file(uploaded, whole, None, file.source.size)


def check_uploaded(
    uploaded: FileObject,
    source: Source,
    all_parts: Optional[List[Any]],
    digests: Dict[int, bytes],
    patient: Optional[Callable[[], bool]],
) -> Flow[bool]:
    if not has_checksum(uploaded):
        return matches_file(uploaded, None, None, source.size)
    if all_parts is None:
        if hex_sha256(uploaded.get("sha256")) is None:
            return matches_file(uploaded, None, None, source.size)
        whole = yield from digest_of(source, 0, source.size, patient)
        return matches_file(uploaded, whole, None, source.size)
    sorted_parts = sorted(all_parts, key=lambda part: part["offset"])
    for part in sorted_parts:
        offset = part["offset"]
        if offset not in digests:
            digests[offset] = yield from digest_of(source, offset, part["size"], patient)
    ordered = [digests[part["offset"]] for part in sorted_parts]
    return matches_file(uploaded, ordered[0] if len(ordered) == 1 else None, ordered, source.size)


def send_file(
    settings: Settings,
    file: Opened,
    key: str,
    options: RequestOptions,
    patient: Optional[Callable[[], bool]] = None,
) -> Flow[FileObject]:
    """Sends a file and gives it back as the API sees it. With the same key a repeat goes on where the first stopped."""
    settings = settings.begin()
    tries = TRIES if settings.repeats(options) else 1

    def upload() -> Flow[FileObject]:
        current_key = key
        for tried in range(1, tries + 1):
            own = cast(RequestOptions, {**options, "idempotency_key": current_key})
            if file.source.size <= ONE_REQUEST:
                uploaded, matched = yield from send_small(settings, file, own, patient)
            else:
                uploaded, matched = yield from send_parts(settings, file, own, options, patient)
            if matched:
                return uploaded
            if tried >= tries:
                raise ends_as("damaged", NovitoraError("The uploaded file did not match its checksum."))
            yield from wait_pause(cast(float, pause_before(tried)), patient)
            current_key = new_repeat_key()
        raise AssertionError("unreachable")

    return (yield from settings.calls.follow("upload", upload()))


def too_slow() -> NovitoraError:
    """The addresses of an upload ended ``ROUNDS`` times before all of it had gone."""
    problem = NovitoraError("The addresses for this upload ran out again and again: the connection is too slow.")
    return ends_as("late", problem)


def arriving(settings: Settings, size: int, id: str) -> Callable[[int], None]:
    """Hears of each part that arrived, and tells how much is there."""
    there = 0
    lock = threading.Lock()

    def arrived(count: int) -> None:
        nonlocal there
        with lock:  # or two threads could tell it in the wrong order
            there += count
            if settings.told:
                settings.told.progress("upload", there, size, id)

    return arrived


def send_parts(
    settings: Settings,
    file: Opened,
    own: RequestOptions,
    options: RequestOptions,
    patient: Optional[Callable[[], bool]],
) -> Flow[Tuple[FileObject, bool]]:
    """Sends a big file in parts, straight to where it is stored. ``own`` are the options with the file's key."""
    source, name = file
    start = {"name": name, "size": source.size}
    ask = Call("POST", "/v1/files/start-upload", json=start, takes_key=True, patient=patient, is_step=True)
    uploaded: FileObject = yield from send_json(settings, ask, own)
    digests: Dict[int, bytes] = {}
    all_parts: Optional[List[Any]] = None
    # The addresses work for about an hour. On a slow line they can end before the last part went: then ask again.
    for _ in range(ROUNDS):
        upload = uploaded.get("upload")
        if not upload:
            return uploaded, (yield from check_uploaded(uploaded, source, all_parts, digests, patient))
        all_parts = list(upload["parts"])
        failures: List[Exception] = []
        missing = [part for part in all_parts if not part["received"]]
        arrived = arriving(settings, source.size, uploaded["id"])
        arrived(source.size - sum(part["size"] for part in missing))  # an earlier try can have sent some of them
        yield All(
            [
                send_part(settings, source, part, upload["headers"], options, failures, patient, arrived, digests)
                for part in missing
            ]
        )
        expired = any(isinstance(error, APIError) and error.status == 404 for error in failures)
        if failures and not expired:
            raise failures[0]
        if not expired:
            look = Call("GET", f"/v1/files/{segment(uploaded['id'])}", patient=patient, is_step=True)
            ready: FileObject = yield from send_json(settings, look, options)
            return ready, (yield from check_uploaded(ready, source, all_parts, digests, patient))
        uploaded = yield from send_json(settings, ask, own)
    raise too_slow()


def send_part(
    settings: Settings,
    source: Source,
    part: Any,
    headers: Any,
    options: RequestOptions,
    failures: List[Exception],
    patient: Optional[Callable[[], bool]],
    arrived: Callable[[int], None],
    digests: Dict[int, bytes],
) -> Flow[None]:
    # What waits stops when another part failed, not only when another file did.
    waits = None if patient is None else lambda: not failures and patient()

    def put() -> Flow[None]:
        if not failures:
            digest = yield from digest_of(source, part["offset"], part["size"], waits)
            digests[part["offset"]] = digest
            body = Body([(source, part["offset"], part["size"])])
            url = settings.link(part["url"])
            part_headers = {**lower(headers), "content-digest": content_digest(digest)}
            call = Call("PUT", url, body=body, headers=part_headers, auth=False, patient=waits, is_step=True)
            # A storage takes it, whose answer has nothing for us.
            yield from send(settings, call, options, lambda answer: None)
            arrived(part["size"])

    try:
        if not failures:
            yield Gated(put())
    except Exception as error:
        failures.append(error)


class Upload:
    """An upload in parts, as the API sees it now."""

    def __init__(self, uploaded: FileObject) -> None:
        self.uploaded = uploaded
        self.round = 1
        self.lock: Any = None
        self.guard = threading.Lock()

    def missing(self, number: int) -> Any:
        parts = (self.uploaded.get("upload") or {}).get("parts") or []
        return next((part for part in parts if part["number"] == number and not part["received"]), None)


def part_size_of(size: int) -> int:
    return max(PART, min(BIG_PART, math.ceil(size / PARTS)), math.ceil(size / MOST_PARTS))


def send_stream(
    settings: Settings,
    file: StreamFile,
    key: str,
    options: RequestOptions,
    patient: Optional[Callable[[], bool]] = None,
) -> Flow[FileObject]:
    """Sends a stream while it arrives, and gives the file back as the API sees it. A part stays in memory until the API
    has it, so a connection that breaks costs one part. What nobody knows the size of is collected first."""
    settings = settings.begin()
    file.check()
    try:
        if file.size is not None and file.size > ONE_REQUEST:
            parts = send_stream_parts(settings, file, file.size, key, options, patient)
            return (yield from settings.calls.follow("upload", parts))
        whole = yield from file.collect()
        return (yield from send_file(settings, Opened(held(whole), last_part(file.name)), key, options, patient))
    finally:
        file.close()  # now, and not when all others of this job are sent as well


def _stream_damaged() -> NovitoraError:
    return ends_as(
        "damaged",
        NovitoraError(
            "The uploaded file did not match its checksum. Make a new stream and try again with a new idempotency_key."
        ),
    )


def send_stream_parts(
    settings: Settings,
    file: StreamFile,
    size: int,
    key: str,
    options: RequestOptions,
    patient: Optional[Callable[[], bool]],
) -> Flow[FileObject]:
    part_size = part_size_of(size)
    start = {"name": last_part(file.name), "size": size, "part_size": part_size}
    failures: List[Exception] = []
    # What waits stops when another part failed, not only when another file did.
    waits = None if patient is None else lambda: not failures and patient()
    ask = Call("POST", "/v1/files/start-upload", json=start, takes_key=True, patient=waits, is_step=True)
    own = cast(RequestOptions, {**options, "idempotency_key": key})
    upload = Upload((yield from send_json(settings, ask, own)))
    now = upload.uploaded.get("upload")
    if not now:
        if has_checksum(upload.uploaded):
            replayed: List[bytes] = []
            left = size
            while left > 0:
                piece = yield from file.take(min(part_size, left))
                replayed.append((yield Work(lambda data=piece: hashlib.sha256(data).digest())))
                left -= len(piece)
            yield from file.end()
            if not matches_file(upload.uploaded, None, replayed, size):
                raise _stream_damaged()
        elif not matches_file(upload.uploaded, None, None, size):
            raise _stream_damaged()
        return upload.uploaded  # an earlier call with this key has sent it all
    arrived = arriving(settings, size, upload.uploaded["id"])
    all_parts = list(now["parts"])
    digests: Dict[int, bytes] = {}
    todo = sorted(all_parts, key=lambda part: part["offset"], reverse=True)

    def renew(old: int) -> Flow[None]:
        # New addresses, once for all parts that found the old ones over.
        if old == upload.round:
            upload.uploaded = yield from send_json(settings, ask, own)
            upload.round += 1

    def next_part() -> Flow[List[Tuple[int, int, bytearray]]]:
        if failures or not todo:
            return []
        part = todo.pop()
        body = yield from file.take(part["size"])
        if not todo:
            # Before the last part goes: with that one the file would be complete, whatever else is in the stream.
            yield from file.end()
        return [(part["number"], part["offset"], body)]

    def put(number: int, offset: int, body: bytearray) -> Flow[None]:
        digest: bytes = yield Work(lambda: hashlib.sha256(body).digest())
        digests[offset] = digest
        for _ in range(ROUNDS):
            old = upload.round
            part = upload.missing(number)
            if part is None:
                arrived(len(body))  # sent by an earlier call with this key
                return
            upload_headers = (upload.uploaded.get("upload") or {}).get("headers") or {}
            headers = {**lower(upload_headers), "content-digest": content_digest(digest)}
            data = Body([(held(body), 0, len(body))])
            url = settings.link(part["url"])
            call = Call("PUT", url, body=data, headers=headers, auth=False, patient=waits, is_step=True)
            try:
                yield Gated(send(settings, call, options, lambda answer: None))
                arrived(len(body))
                return
            except NotFoundError:
                pass
            yield Locked(upload, renew(old))
        raise too_slow()

    def work() -> Flow[None]:
        try:
            while part := (yield Locked(file, next_part())):
                yield from put(*part.pop())
        except Exception as error:
            failures.append(error)

    yield All([work() for _ in range(max(1, min(4, HELD // part_size)))])
    if failures:
        raise failures[0]
    look = Call("GET", f"/v1/files/{segment(upload.uploaded['id'])}", patient=patient, is_step=True)
    ready: FileObject = yield from send_json(settings, look, options)
    ordered = [digests[part["offset"]] for part in sorted(all_parts, key=lambda part: part["offset"])]
    if not matches_file(ready, None, ordered, size):
        raise _stream_damaged()
    return ready


class Turn:
    """One stream after the other, so that all of them together need no more memory than one."""

    def __init__(self) -> None:
        self.lock: Any = None
        self.guard = threading.Lock()


Sent = Dict[str, float]
"""The ids of the files that were sent for a job on their own, each with the number of jobs that take it."""


class Local(NamedTuple):
    """A file of the caller's, and where its id goes: ``holder[at]``."""

    field: str
    value: object
    holder: Any
    at: Union[int, str]

    @property
    def place(self) -> int:
        return self.at if isinstance(self.at, int) else 0

    @property
    def spot(self) -> str:
        """Where it stands, for an error: ``files[17]``."""
        return f"{self.field}[{self.at}]" if isinstance(self.at, int) else self.field


def look_at(input: Mapping[str, Any], entry: str = "") -> Tuple[Dict[str, Any], List[Local], int]:
    """Finds the files in a tool's input: the fields, the files that have to be sent, and how many are named already.

    Everything is looked at before anything is sent, so a slip fails at once and costs nothing. ``entry`` says which one
    of a batch's ``jobs`` it is: ``jobs[3].``.
    """
    fields: Dict[str, Any] = {}
    local: List[Local] = []
    named = 0

    def look(value: object, name: str, holder: Any, place: Any) -> None:
        nonlocal named
        holder[place] = value
        wants_file = name in FILE_FIELDS
        if value is None or (isinstance(value, (str, int, float)) and not (wants_file and value)):
            return
        one = Local(f"{entry}{name}", value, holder, place)
        reference = reference_of(value, one.spot)
        if reference is not None:
            named += 1
            holder[place] = reference
        elif is_file(value):
            local.append(one)
        elif wants_file:
            raise NovitoraError(
                f'`{one.spot}` is no file: give a link, an id, a job, bytes, an open file, or from_path("…").'
            )
        # Anything else is an option that is an object, of a tool newer than this library.

    for name, value in input.items():
        if isinstance(value, (list, tuple)):
            items = list(cast(List[object], value))
            fields[name] = items
            for place, one in enumerate(items):
                look(one, name, items, place)
        else:
            look(value, name, fields, name)
    return fields, local, named


def send_all(flows: List[Flow[None]], failures: List[Exception]) -> Flow[None]:
    """Runs them, a few at a time and in their order. The first one that fails stops the others: they look into
    ``failures``, which is empty at first."""

    def guarded(flow: Flow[None]) -> Flow[None]:
        if failures:
            return
        try:
            yield from flow
        except Exception as error:
            failures.append(error)

    yield All([guarded(flow) for flow in flows])
    if failures:
        raise failures[0]


def prepare_input(
    settings: Settings, input: Mapping[str, Any], key: str, options: RequestOptions
) -> Flow[Tuple[Dict[str, Any], Sent]]:
    """Turns a tool's input into the part of a ``Call`` that sends it, and says what was sent for it before.

    Small files travel in the start itself, so deleting the job deletes them too. Bigger ones, and files that stand
    beside links or ids, are sent first and named by their id.
    """
    fields, local, named = look_at(input)
    if not local:
        return {"json": fields}, {}
    with own_streams(local):
        return (yield from prepare_files(settings, fields, local, named, key, options))


@contextmanager
def own_streams(local: List[Local]) -> Generator[None, None, None]:
    """Takes the streams for this call alone, and lets go of them at its end: what is left of them, and what was
    collected."""
    call = object()  # not `local`: a stream that the caller keeps would keep all other files as well
    streams = [one.value for one in local if isinstance(one.value, StreamFile)]
    try:
        for one in streams:
            one.claim(call)
        yield
    finally:
        for one in streams:
            if one.owner is call:
                one.close()


def open_all(all: List[Local]) -> Flow[List[Union[StreamFile, Opened]]]:
    """Finds the one that is not there before anything is sent. That reads nothing yet."""

    def opened(one: Local) -> Union[StreamFile, Opened]:
        if isinstance(one.value, StreamFile):
            one.value.check()
            return one.value
        return open_file(one.value, one.spot)

    return (yield Work(lambda: [opened(one) for one in all]))


def prepare_files(
    settings: Settings, fields: Dict[str, Any], local: List[Local], named: int, key: str, options: RequestOptions
) -> Flow[Tuple[Dict[str, Any], Sent]]:
    files = list(zip(local, (yield from open_all(local)), strict=True))
    # What has a size counts first, so that no stream is read for nothing.
    size: float = sum((one.size or 0) if isinstance(one, StreamFile) else one.source.size for _, one in files)
    for _, one in files:
        if named or size > ONE_REQUEST:
            break
        if isinstance(one, StreamFile) and one.size is None:
            fits = yield from one.fits(ONE_REQUEST - int(size))
            size += len((yield from one.collect())) if fits else math.inf
    if not named and size <= ONE_REQUEST:
        form: List[Tuple[str, Union[str, Opened]]] = []
        for field, value in fields.items():
            here = [one for place, one in files if place.field == field]
            if here:
                for one in here:
                    if isinstance(one, StreamFile):
                        one = Opened(held((yield from one.collect())), last_part(one.name))
                    form.append((field, one))
            elif isinstance(value, (list, tuple, Mapping, set, frozenset)):
                form.append((field, json_of(value)))
            elif value is not None:
                form.append((field, plain(value)))
        return form_of(form), {}

    sent: Sent = {}
    turn = Turn()
    streams: Dict[int, FileObject] = {}
    """The same stream can stand in two places, and can be read only once."""
    names = {id(one): upload_key(key, place.field, place.place) for place, one in reversed(files)}
    """It has the key of its first place, whichever of them comes first here."""

    def stream(one: StreamFile, name: str) -> Flow[FileObject]:
        if id(one) not in streams:
            streams[id(one)] = yield from send_stream(settings, one, name, options)
        return streams[id(one)]

    def upload(place: Local, one: Union[StreamFile, Opened]) -> Flow[None]:
        name = names[id(one)]
        if isinstance(one, StreamFile):
            file = yield Locked(turn, stream(one, name))
        else:
            file = yield from send_file(settings, one, name, options)
        sent[file["id"]] = 1
        place.holder[place.at] = file["id"]

    yield from send_all([upload(place, one) for place, one in files], [])
    return {"json": fields}, sent


def prepare_batch(
    settings: Settings, input: Mapping[str, Any], key: str, options: RequestOptions
) -> Flow[Tuple[Dict[str, Any], Sent]]:
    """Turns the input of a batch into the JSON that starts it, and says what was sent for it. A batch takes no form, so
    every file of this side is sent first and named by its id."""
    fields, local, _ = look_at({name: value for name, value in input.items() if name != "jobs"})
    jobs = input.get("jobs")
    if isinstance(jobs, (list, tuple)):
        fields["jobs"] = entries = []
        for place, job in enumerate(cast(List[object], jobs)):
            if not isinstance(job, Mapping):
                raise NovitoraError(
                    f'`jobs[{place}]` is not what one job takes, such as {{"file": …, "to": "pdf"}}. '
                    "A list of files is `files`."
                )
            entry, files, _ = look_at(cast(Mapping[str, Any], job), f"jobs[{place}].")
            entries.append(entry)
            local += files
    elif jobs is not None:
        fields["jobs"] = jobs
    if not local:
        return fields, {}
    with own_streams(local):
        return (yield from prepare_many(settings, fields, local, key, options))


def jobs_of(places: List[Local]) -> float:
    """How many jobs of a batch take a file. One that stands beside ``files`` and ``jobs`` is for all of them."""
    jobs = {found and found[0] for found in (re.match(r"(files|jobs)\[\d+\]", one.spot) for one in places)}
    return math.inf if None in jobs else len(jobs)


def prepare_many(
    settings: Settings, fields: Dict[str, Any], local: List[Local], key: str, options: RequestOptions
) -> Flow[Tuple[Dict[str, Any], Sent]]:
    # Both are lists by now, or something that the API refuses.
    lists = [cast(List[object], one) for one in (fields.get("files"), fields.get("jobs")) if isinstance(one, list)]
    most = max(map(len, lists), default=0)
    if most > MOST_JOBS:
        raise NovitoraError(f"A batch takes {MOST_JOBS} files or jobs, and this one has {most}.")
    # One file can stand in many places, such as a film that becomes ten sizes. It is sent once.
    same: Dict[int, List[Local]] = {}
    for one in local:
        same.setdefault(id(one.value), []).append(one)

    failures: List[Exception] = []
    all_sent: Sent = {}
    turn = Turn()

    def upload(places: List[Local], opened: Union[StreamFile, Opened]) -> Flow[None]:
        if isinstance(opened, StreamFile):
            yield Locked(turn, upload_one(places, opened))
        else:
            yield from upload_one(places, opened)

    def upload_one(places: List[Local], opened: Union[StreamFile, Opened]) -> Flow[None]:
        one = places[0]
        sent = EMPTY
        if failures:
            return
        is_empty = (yield from opened.fits(0)) if isinstance(opened, StreamFile) else not opened.source.size
        if not is_empty:
            own = upload_key(key, one.field, one.place)
            try:
                if isinstance(opened, StreamFile):
                    file = yield from send_stream(settings, opened, own, options, lambda: not failures)
                else:
                    file = yield from send_file(settings, opened, own, options, lambda: not failures)
            except InvalidRequestError as error:
                # Says which of a thousand files it was.
                error.args = (one_line(f"{one.spot} ({opened.name}): {error}"),)
                error.param = one.spot
                raise
            sent = file["id"]
            all_sent[sent] = jobs_of(places)
        for place in places:
            place.holder[place.at] = sent

    # All are opened before the first one is sent.
    opened = yield from open_all([places[0] for places in same.values()])
    yield from send_all([upload(places, one) for places, one in zip(same.values(), opened, strict=True)], failures)
    return fields, all_sent
