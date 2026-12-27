# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any, AsyncIterator, Generator, Generic, Iterator, List, Optional, TypeVar

from ._steps import Call, RequestOptions

if sys.version_info >= (3, 11):
    from typing import TypedDict
else:
    from typing_extensions import TypedDict

if TYPE_CHECKING:
    from ._runners import AsyncRunner, Runner

T = TypeVar("T")


class Page(TypedDict, Generic[T]):
    """One page of a list, as the API sends it."""

    data: List[T]
    next_cursor: Optional[str]
    """Leads to the next page; None on the last one."""


def turned(call: Call, cursor: str) -> Call:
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
        return self._client.json(self._call, self._options)

    def __iter__(self) -> Iterator[T]:
        page = self.page()
        while True:
            yield from page["data"]
            cursor = page["next_cursor"]
            if not cursor:
                return
            page = self._client.json(turned(self._call, cursor), self._options)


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
        return await self._client.json(self._call, self._options)

    def __await__(self) -> Generator[Any, Any, Page[T]]:
        return self.page().__await__()

    async def __aiter__(self) -> AsyncIterator[T]:
        page = await self.page()
        while True:
            for one in page["data"]:
                yield one
            cursor = page["next_cursor"]
            if not cursor:
                return
            page = await self._client.json(turned(self._call, cursor), self._options)
