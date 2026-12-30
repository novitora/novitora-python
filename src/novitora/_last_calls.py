# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""How the calls before a request ended, for its header ``Novitora-Last-Call``.

The API sees only what reaches it: a request that ran out of time or a download that broke off is known here alone, and
so is a version of this library in which that happens more often.

The header holds words from the two lists below, milliseconds, and the API's own request id. Never a file's name, an
address, a text or a key: whatever is added here has to stay like that, because people were told so.
"""

from __future__ import annotations

import os
import re
from collections import deque
from contextvars import ContextVar
from time import monotonic
from typing import Any, Deque, Generator, List, Literal, Mapping, Optional, Protocol, TypeVar, Union
from weakref import WeakKeyDictionary

from ._errors import APIConnectionError, APIError, APITimeoutError, NovitoraError

T = TypeVar("T")
Kind = Literal["start", "upload", "wait", "download", "other"]
End = Literal["ok", "refused", "late", "broken", "damaged", "stopped"]
"""``refused``: the API said no. ``late``: no answer in time. ``broken``: the connection. ``stopped``: by the caller."""

REQUEST_ID = re.compile(r"req_[A-Za-z0-9]{1,60}")
KEPT = 20
"""So many are kept while no request goes out. The oldest go first."""
TOLD = 5
"""So many go with one request."""
LONGEST_MS = 999_999_999


ends: WeakKeyDictionary[NovitoraError, End] = WeakKeyDictionary()


class Limit(Protocol):
    """The clock of a call with ``max_total``."""

    end: float
    request: Optional[Mapping[str, Any]]


time_over: ContextVar[Optional[Limit]] = ContextVar("novitora_time_over", default=None)
"""That of the call at work. When it is over an async call is cancelled, as when its caller stops it."""


def ends_as(end: End, error: NovitoraError) -> NovitoraError:
    """Says of an error what its class does not tell."""
    ends[error] = end
    return error


class Ending(Protocol):
    """Hears how a call ended. Only the first word counts."""

    def __call__(self, how: Union[End, BaseException], request_id: Optional[str] = None) -> None: ...


def end_of(error: BaseException) -> Optional[End]:
    """None for a slip in the caller's own code, which was no call at all."""
    if isinstance(error, GeneratorExit):  # a flow ends with it when what ran it was stopped
        limit = time_over.get()
        return "late" if limit and monotonic() >= limit.end - 0.01 else "stopped"
    if isinstance(error, APITimeoutError):
        return "late"
    if isinstance(error, APIConnectionError):
        return "broken"
    if isinstance(error, APIError):
        return "refused"
    return ends.get(error) if isinstance(error, NovitoraError) else None


class LastCalls:
    """Each client has its own, so that nobody's calls are told with somebody else's key.

    Threads share it without a lock, which could stay locked in a process that was forked: what is done here with
    ``kept`` is one step of Python's own each time.
    """

    def __init__(self, is_on: bool) -> None:
        self.is_on = is_on
        self.kept: Deque[str] = deque(maxlen=KEPT)
        self.process = os.getpid()

    def begin(self, kind: Kind) -> Ending:
        if self.process != os.getpid():
            # After a fork the other process tells of those that are kept.
            self.kept = deque(maxlen=KEPT)
            self.process = os.getpid()
        began = monotonic()
        is_over = not self.is_on

        def end(how: Union[End, BaseException], request_id: Optional[str] = None) -> None:
            nonlocal is_over
            if is_over:
                return
            is_over = True
            word = end_of(how) if isinstance(how, BaseException) else how
            # The API knows by itself of any other request that it answered.
            if word is None or (kind == "other" and word in ("ok", "refused")):
                return
            known = (how.request_id if isinstance(how, APIError) else None) or request_id or ""
            ms = min(round((monotonic() - began) * 1000), LONGEST_MS)
            self.kept.append(f"{kind};end={word};ms={ms}" + (f";id={known}" if REQUEST_ID.fullmatch(known) else ""))

        return end

    def follow(self, kind: Kind, flow: Generator[Any, Any, T]) -> Generator[Any, Any, T]:
        """Does a call, and keeps how it ended."""
        end = self.begin(kind)
        try:
            result = yield from flow
        except BaseException as error:
            end(error)
            raise
        end("ok")
        return result

    def take(self) -> List[str]:
        """What the next request tells. Each call is told once."""
        told: List[str] = []
        while len(told) < TOLD:
            try:
                told.append(self.kept.popleft())
            except IndexError:
                break
        return told

    def give_back(self, told: List[str]) -> None:
        """The request that should have told it never arrived."""
        for one in reversed(told[max(0, len(told) + len(self.kept) - KEPT) :]):
            self.kept.appendleft(one)
