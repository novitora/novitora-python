# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""What a field takes that wants a file, and how files are sent."""

from __future__ import annotations

import errno
import io
import os
import re
import stat
import threading
import uuid
from pathlib import Path
from typing import (
    IO,
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Tuple,
    Union,
    cast,
)

from ._clean import one_line
from ._errors import APIError, InvalidRequestError, NovitoraError, about_file
from ._last_calls import ends_as
from ._steps import (
    All,
    Broken,
    Call,
    Flow,
    Gated,
    RequestOptions,
    Settings,
    Work,
    json_of,
    plain,
    segment,
    send,
    send_json,
    upload_key,
)

if TYPE_CHECKING:
    from .types import FileObject

REFERENCE = re.compile(r"https?://|data:|[a-z]+_[A-Za-z0-9]+\Z", re.IGNORECASE)
ID = re.compile(r"[a-z]+_[A-Za-z0-9]+")
FILE_FIELDS = ("file", "files", "subtitles")
ONE_REQUEST = 20 * 1024 * 1024
"""Files up to this size go through the API in one request, bigger ones in parts. It never changes: a repeat with the
same key has to be the same request, also from a newer version of this library."""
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


LocalFile = Union[File, bytes, bytearray, memoryview, IO[bytes]]
FileInput = Union[str, Mapping[str, object], LocalFile]
"""What a field takes that wants a file:

- **text:** a link (``https://…``), the id of a file (``file_…``) or of a job (``job_…``), or ``data:…;base64,…``;
- **a job or a file** as the API gave it, so the result of one tool goes straight into the next;
- **the file itself:** ``from_path("invoice.docx")``, ``File(data, "photo.heic")``, bytes, or a file opened
  with ``"rb"``.

Text is never a path on the disk. So an address that somebody else gives you can never make your server send one of its
own files."""


class Source:
    """The bytes of a file, which can be read from any place, and more than once."""

    def __init__(self, data: Union[bytes, bytearray, memoryview, IO[bytes], Path], field: str) -> None:
        self.path: Optional[Path] = None
        self.stream: Optional[IO[bytes]] = None
        self.bytes = b""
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
                chunk = self.bytes[offset : offset + wanted]
            if not chunk:
                raise NovitoraError("The file became shorter while it was being sent.")
            offset += len(chunk)
            length -= len(chunk)
            yield chunk


Piece = Union[bytes, Tuple[Source, int, int]]


class Body:
    """What a request sends: its length is known before it goes, and it can go again."""

    def __init__(self, pieces: List[Piece]) -> None:
        self.pieces = pieces
        self.size = sum(len(piece) if isinstance(piece, bytes) else piece[2] for piece in pieces)

    def __iter__(self) -> Iterator[bytes]:
        for piece in self.pieces:
            if isinstance(piece, bytes):
                yield piece
            else:
                source, offset, length = piece
                yield from source.read(offset, length)


class Opened(NamedTuple):
    source: Source
    name: str


def open_file(value: object, field: str) -> Opened:
    name: object = "file"
    if isinstance(value, File):
        value, name = value.data, value.name
    elif not isinstance(value, (bytes, bytearray, memoryview)):
        name = getattr(value, "name", None)
    source = Source(cast(Any, value), field)
    # An open file that has no name on the disk gives a number.
    last = re.split(r"[\\/]", name)[-1] if isinstance(name, str) else ""
    # On Linux a name can be any bytes. What is no text in it cannot be sent.
    return Opened(source, re.sub(r"[\ud800-\udfff]", "\ufffd", last) or "file")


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
    return isinstance(value, (File, bytes, bytearray, memoryview)) or callable(getattr(value, "read", None))


def quoted(text: str) -> str:
    return text.replace('"', "%22").replace("\r", "%0D").replace("\n", "%0A")


def form_of(fields: List[Tuple[str, Union[str, Opened]]]) -> Dict[str, Any]:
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
        pieces.append((value.source, 0, value.source.size))
        pieces.append(b"\r\n")
    pieces.append(f"--{boundary}--\r\n".encode())
    return {"body": Body(pieces), "headers": {"content-type": f"multipart/form-data; boundary={boundary}"}}


def send_file(
    settings: Settings,
    file: Opened,
    key: str,
    options: RequestOptions,
    patient: Optional[Callable[[], bool]] = None,
) -> Flow[FileObject]:
    """Sends a file and gives it back as the API sees it. With the same key a repeat goes on where the first stopped."""
    own = cast(RequestOptions, {**options, "idempotency_key": key})
    if file.source.size <= ONE_REQUEST:
        call = Call("POST", "/v1/files", takes_key=True, patient=patient, is_step=True, **form_of([("file", file)]))
        return (yield Gated(settings.calls.follow("upload", send_json(settings, call, own))))
    return (yield from settings.calls.follow("upload", send_parts(settings, file, own, options, patient)))


def send_parts(
    settings: Settings,
    file: Opened,
    own: RequestOptions,
    options: RequestOptions,
    patient: Optional[Callable[[], bool]],
) -> Flow[FileObject]:
    """Sends a big file in parts, straight to where it is stored. ``own`` are the options with the file's key."""
    source, name = file
    start = {"name": name, "size": source.size}
    ask = Call("POST", "/v1/files/start-upload", json=start, takes_key=True, patient=patient, is_step=True)
    uploaded: FileObject = yield from send_json(settings, ask, own)
    # The addresses work for about an hour. On a slow line they can end before the last part went: then ask again.
    for _ in range(ROUNDS):
        upload = uploaded.get("upload")
        if not upload:
            return uploaded
        failures: List[Exception] = []
        missing = [part for part in upload["parts"] if not part["received"]]
        yield All(
            [send_part(settings, source, part, upload["headers"], options, failures, patient) for part in missing]
        )
        expired = any(isinstance(error, APIError) and error.status == 404 for error in failures)
        if failures and not expired:
            raise failures[0]
        if not expired:
            look = Call("GET", f"/v1/files/{segment(uploaded['id'])}", patient=patient, is_step=True)
            return (yield from send_json(settings, look, options))
        uploaded = yield from send_json(settings, ask, own)
    problem = NovitoraError("The addresses for this upload ran out again and again: the connection is too slow.")
    raise ends_as("late", problem)


def send_part(
    settings: Settings,
    source: Source,
    part: Any,
    headers: Any,
    options: RequestOptions,
    failures: List[Exception],
    patient: Optional[Callable[[], bool]],
) -> Flow[None]:
    # What waits stops when another part failed, not only when another file did.
    waits = None if patient is None else lambda: not failures and patient()

    def put() -> Flow[None]:
        if not failures:
            body = Body([(source, part["offset"], part["size"])])
            url = settings.link(part["url"])
            call = Call("PUT", url, body=body, headers=headers, auth=False, patient=waits, is_step=True)
            # A storage takes it, whose answer has nothing for us.
            yield from send(settings, call, options, lambda answer: None)

    try:
        if not failures:
            yield Gated(put())
    except Exception as error:
        failures.append(error)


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
) -> Flow[Dict[str, Any]]:
    """Turns a tool's input into the part of a ``Call`` that sends it.

    Small files travel in the start itself, so deleting the job deletes them too. Bigger ones, and files that stand
    beside links or ids, are sent first and named by their id.
    """
    fields, local, named = look_at(input)
    if not local:
        return {"json": fields}

    files: List[Tuple[Local, Opened]] = yield Work(lambda: [(one, open_file(one.value, one.field)) for one in local])
    if not named and sum(opened.source.size for _, opened in files) <= ONE_REQUEST:
        form: List[Tuple[str, Union[str, Opened]]] = []
        for field, value in fields.items():
            here = [opened for one, opened in files if one.field == field]
            if here:
                form.extend((field, opened) for opened in here)
            elif isinstance(value, (list, tuple, Mapping, set, frozenset)):
                form.append((field, json_of(value)))
            elif value is not None:
                form.append((field, plain(value)))
        return form_of(form)

    def upload(one: Local, opened: Opened) -> Flow[None]:
        sent = yield from send_file(settings, opened, upload_key(key, one.field, one.place), options)
        one.holder[one.at] = sent["id"]

    yield from send_all([upload(one, opened) for one, opened in files], [])
    return {"json": fields}


def prepare_batch(
    settings: Settings, input: Mapping[str, Any], key: str, options: RequestOptions
) -> Flow[Dict[str, Any]]:
    """Turns the input of a batch into the JSON that starts it. A batch takes no form, so every file of this side is
    sent first and named by its id."""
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
        return fields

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

    def upload(places: List[Local], opened: Opened) -> Flow[None]:
        one = places[0]
        sent = EMPTY
        if opened.source.size:
            try:
                own = upload_key(key, one.field, one.place)
                file = yield from send_file(settings, opened, own, options, lambda: not failures)
            except InvalidRequestError as error:
                # Says which of a thousand files it was.
                error.args = (one_line(f"{one.spot} ({opened.name}): {error}"),)
                error.param = one.spot
                raise
            sent = file["id"]
        for place in places:
            place.holder[place.at] = sent

    # All are opened before the first one is sent. That reads nothing yet, and finds the one that is not there.
    opened: List[Opened] = yield Work(lambda: [open_file(places[0].value, places[0].spot) for places in same.values()])
    yield from send_all([upload(places, one) for places, one in zip(same.values(), opened, strict=True)], failures)
    return fields
