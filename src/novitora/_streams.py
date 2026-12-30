# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Files that are still on their way."""

from __future__ import annotations

import inspect
import threading
from contextlib import suppress
from typing import Any, AsyncIterable, Iterable, Optional, Protocol, Tuple, Union, cast

from ._errors import NovitoraError
from ._steps import Flow, Read, TimeOver

MB = 1024 * 1024
MOST_IN_MEMORY = 95 * MB
CHUNK = MB
"""Bytes that are asked for at once, from what can be asked for a number of them."""
END: Any = object()
"""What a loop gives when it is over. An empty piece is not its end."""


class Reads(Protocol):
    """Everything with a ``read(size)``, which may be ``async`` with ``AsyncNovitora``."""

    def read(self, size: int, /) -> Any: ...


Piece = Union[bytes, bytearray, memoryview]
ByteStream = Union[Reads, Iterable[Piece], AsyncIterable[Piece]]
"""What gives the bytes of a file one after the other: something with a ``read(size)``, or something to go through in a
loop, with ``AsyncNovitora`` also in an ``async for``."""


class StreamFile:
    """A stream as a file. It can be read once only."""

    def __init__(self, stream: ByteStream, name: str, size: Optional[int], max_in_memory: Optional[int]) -> None:
        given = cast(Any, stream)
        self.can_read = callable(getattr(given, "read", None))
        gives = self.can_read or hasattr(given, "__iter__") or hasattr(given, "__aiter__")
        if not gives or isinstance(stream, (str, bytes, bytearray, memoryview)):
            got = "nothing" if given is None else type(given).__name__
            raise NovitoraError(
                f"from_stream() takes something with a read(size), or something that gives bytes in a loop, not {got}."
            )
        if not isinstance(cast(object, name), str) or not name:
            raise NovitoraError('from_stream() needs a name, such as "film.mov".')
        for what, count in (("size", size), ("max_in_memory", max_in_memory)):
            if count is not None and (not isinstance(cast(object, count), int) or isinstance(count, bool) or count < 0):
                raise NovitoraError(f"`{what}` is a whole number of bytes.")
        self.stream = given
        self.name = name
        self.size = size
        self.most = MOST_IN_MEMORY if max_in_memory is None else max_in_memory
        self.is_async = inspect.iscoroutinefunction(given.read) if self.can_read else not hasattr(given, "__iter__")
        """Read on the event loop, not in a thread."""
        self.steps: Any = None
        self.rest = memoryview(b"")
        """What came and was not taken yet."""
        self.first = bytearray()
        """Its first bytes, when they were read to find out how big it is."""
        self.came = 0
        self.is_over = False
        self.is_closed = False
        self.whole: Optional[bytearray] = None
        """All of it, once it was collected."""
        self.lock: Any = None
        """Held by whoever reads the next part. The runner makes it."""
        self.guard = threading.Lock()
        self.owner: Optional[object] = None
        """The call that takes it. Two that read the same stream would share its bytes between them."""

    def claim(self, call: object) -> None:
        """From now on it belongs to this call."""
        with self.guard:
            if self.owner is not None and self.owner is not call:
                raise self.used()
            self.owner = call

    def check(self) -> None:
        """Fails when it cannot be read any more."""
        if self.is_closed or (not self.came and getattr(self.stream, "closed", False) is True):
            raise self.used()

    def used(self) -> NovitoraError:
        return NovitoraError(f'The stream of "{self.name}" was read already, and it can be read only once.')

    def ask(self, count: int) -> Any:
        """The next bytes, or something to wait for. Nothing at the end."""
        if self.can_read:
            return self.stream.read(min(count, CHUNK))
        if self.is_async:
            self.steps = self.steps or aiter(self.stream)
            return anext(self.steps, END)
        self.steps = self.steps or iter(self.stream)
        return next(self.steps, END)

    def more(self, count: int = 1) -> Flow[bool]:
        """True when there are bytes in ``rest``, False at the end. The size is compared with each piece that comes."""
        while not self.rest:
            if self.is_closed:
                raise self.used()
            if self.is_over:
                return False
            try:
                piece = yield Read(lambda: self.ask(count), self.is_async)
            except TimeOver:
                raise
            except NovitoraError:
                self.close()
                raise
            except Exception as error:
                self.close()
                words = (
                    f'The stream of "{self.name}" broke off after {self.came} bytes: {error or type(error).__name__}'
                )
                raise NovitoraError(words) from error
            if piece is END or (self.can_read and piece == b""):
                self.is_over = True
                if self.size is not None and self.came != self.size:
                    self.close()
                    raise NovitoraError(
                        f'The stream of "{self.name}" ended after {self.came} bytes, but `size` says {self.size}.'
                    )
                return False
            try:
                self.rest = memoryview(piece).cast("B")
            except TypeError:
                self.close()
                raise NovitoraError(
                    "The stream gives text, and a file is bytes: open it for bytes, or encode it."
                    if isinstance(piece, str)
                    else f"The stream gives {type(piece).__name__} instead of bytes."
                ) from None
            self.came += len(self.rest)
            if self.size is not None and self.came > self.size:
                self.close()
                raise NovitoraError(
                    f'The stream of "{self.name}" has at least {self.came} bytes, but `size` says {self.size}.'
                )
        return True

    def take(self, count: int, into: Optional[bytearray] = None) -> Flow[bytearray]:
        """The next bytes, fewer only at the end of the stream."""
        got = bytearray() if into is None else into
        missing = count
        while missing > 0 and (yield from self.more(missing)):
            piece = self.rest[:missing]
            got += piece
            missing -= len(piece)
            self.rest = self.rest[len(piece) :]
        return got

    def end(self) -> Flow[None]:
        """Makes sure that nothing comes after what was taken."""
        while (yield from self.more()):
            self.rest = memoryview(b"")

    def fits(self, count: int) -> Flow[bool]:
        """True when all of it has no more than so many bytes. It stops reading as soon as it knows."""
        if self.whole is not None:
            return len(self.whole) <= count
        if self.size == 0:
            yield from self.end()  # nothing else would find out that it is wrong
        if self.size is not None:
            return self.size <= count
        most = min(count, self.most)
        if len(self.first) <= most:
            yield from self.take(most - len(self.first), self.first)
        if (yield from self.more()):
            return False
        self.whole = self.first
        return len(self.whole) <= count

    def collect(self) -> Flow[bytearray]:
        """All of it, in memory."""
        if self.whole is None and self.size is not None:
            whole = yield from self.take(self.size)
            yield from self.end()
            self.whole = whole
        elif self.whole is None and not (yield from self.fits(self.most)):
            self.close()
            raise NovitoraError(
                f'The stream of "{self.name}" has more than {self.most} bytes, and without its size no more are '
                "collected. Give `size`, the exact number of bytes, and it goes out in parts while it arrives."
            )
        return cast(bytearray, self.whole)

    def close(self) -> None:
        """Lets go of the stream and of what was collected."""
        if self.is_closed:
            return
        self.is_closed = True
        self.whole = None
        self.first = bytearray()
        self.rest = memoryview(b"")
        if self.is_over:
            return
        # Whoever opened an async one closes it: that would have to be waited for. A generator can be busy in a thread.
        close = getattr(self.steps if self.steps is not None else self.stream, "close", None)
        if not self.is_async and callable(close):
            with suppress(Exception):
                left = close()
                if inspect.iscoroutine(left):
                    left.close()


def from_stream(
    stream: ByteStream, *, name: str, size: Optional[int] = None, max_in_memory: Optional[int] = None
) -> StreamFile:
    """A file that is still on its way, for any field that takes a file: from a store, from a visitor's upload, from
    another program.

    ``stream`` is something with a ``read(size)``, or something that gives bytes in a loop. With ``AsyncNovitora`` both
    may be ``async``. With ``size``, the exact number of bytes, it goes out in parts while it arrives: of a film of many
    gigabytes the library holds at most 64 MB at a time. Without it the library has to collect all of it first, up to
    ``max_in_memory`` bytes (95 MB); a stream with more is refused, and nothing starts.

    A stream can be read only once, so make a new one before you make the same call again.

    >>> film = s3.get_object(Bucket="films", Key="talk.mov")
    >>> file = from_stream(film["Body"], name="talk.mov", size=film["ContentLength"])
    """
    return StreamFile(stream, name, size, max_in_memory)


__all__: Tuple[str, ...] = ("ByteStream", "StreamFile", "from_stream")
