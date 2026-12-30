# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Generator,
    Generic,
    Iterator,
    List,
    Optional,
    Set,
    TypedDict,
    TypeVar,
)

from ._errors import NovitoraError
from ._steps import Call, RequestOptions

if TYPE_CHECKING:
    from ._runners import AsyncRunner, Runner

T = TypeVar("T")


class Page(TypedDict, Generic[T]):
    """One page of a list, as the API sends it."""

    data: List[T]
    next_cursor: Optional[str]
    """Leads to the next page; None on the last one."""


def listed(page: Any) -> Any:
    if isinstance(page.get("data"), list):
        return page
    del page  # see `without_our_way`: who knows what a strange answer holds?
    raise NovitoraError("This came instead of a list: an answer without `data`.")


def turned(call: Call, cursor: object, seen: Set[str]) -> Call:
    if str(cursor) in seen:
        raise NovitoraError("The list leads to the same page again.")  # it would go on for ever
    seen.add(str(cursor))
    return Call(call.method, call.path, query={**call.query, "cursor": cursor}, auth=call.auth)


class Pages(Generic[T]):
    """A list. A loop goes through everything, ``page()`` gives the first page.

    >>> for job in client.jobs.list(status="failed"):
    ...     print(job["id"])
    >>> page = client.jobs.list(limit=20).page()
    """

    def __init__(self, client: Runner, call: Call, options: RequestOptions) -> None:
        self._client = client
        self._call = call
        self._options = options

    def page(self) -> Page[T]:
        return listed(self._client.json(self._call, self._options))

    def __iter__(self) -> Iterator[T]:
        own = self._client.settings.begin()  # all pages are one piece of work
        page: Page[T] = listed(self._client.json(self._call, self._options, own))
        seen: Set[str] = set()
        while True:
            yield from page["data"]
            cursor = page.get("next_cursor")
            if not cursor:
                return
            del page  # see `without_our_way`: an error of the next one would show its links
            page = listed(self._client.json(turned(self._call, cursor, seen), self._options, own))


class AsyncPages(Generic[T]):
    """A list. ``async for`` goes through everything, ``await`` gives the first page.

    >>> async for job in client.jobs.list(status="failed"):
    ...     print(job["id"])
    >>> page = await client.jobs.list(limit=20)
    """

    def __init__(self, client: AsyncRunner, call: Call, options: RequestOptions) -> None:
        self._client = client
        self._call = call
        self._options = options

    async def page(self) -> Page[T]:
        return listed(await self._client.json(self._call, self._options))

    def __await__(self) -> Generator[Any, Any, Page[T]]:
        return self.page().__await__()

    async def __aiter__(self) -> AsyncIterator[T]:
        own = self._client.settings.begin()
        page: Page[T] = listed(await self._client.json(self._call, self._options, own))
        seen: Set[str] = set()
        while True:
            for one in page["data"]:
                yield one
                del one
            cursor = page.get("next_cursor")
            if not cursor:
                return
            del page
            page = listed(await self._client.json(turned(self._call, cursor, seen), self._options, own))
