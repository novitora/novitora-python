# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""What a request says about itself and about the calls before it."""

from __future__ import annotations

import io
import re
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List

import pytest
from conftest import Do, Reply, Seen, Serve, Server, failure, job

from novitora import (
    APIConnectionError,
    APIError,
    APITimeoutError,
    AsyncNovitora,
    Novitora,
    NovitoraError,
    from_stream,
    save,
)

LAST = "novitora-last-call"
SHAPE = re.compile(
    r"(start|upload|wait|download|other);end=(ok|refused|late|broken|damaged|stopped);ms=\d{1,9}(;id=req_[A-Za-z0-9]{1,60})?"
)
"""Everything that one told call may be made of."""


def account(reply: Reply) -> None:
    reply.json(200, {}, {"request-id": "req_account"})


def told(server: Server) -> List[str]:
    return [re.sub(r"ms=\d+", "ms=_", one.headers.get(LAST, "")) for one in server.seen]


def ours(seen: List[Seen]) -> List[str]:
    return [name for one in seen for name in one.headers if name.startswith("novitora")]


def both(plain: Callable[[Any], Any], with_async: Callable[[Any], Any]) -> Callable[[Any], Any]:
    return lambda client: with_async(client) if isinstance(client, AsyncNovitora) else plain(client)


def test_a_late_start_and_a_broken_download_are_told_once(do: Do, serve: Serve) -> None:
    def half(_: Seen, reply: Reply, __: int) -> None:
        reply.send(200, b"half of it", {"content-length": "100", "etag": '"a"'})
        reply.hang_up()

    def api(seen: Seen, reply: Reply, _: int) -> None:
        if seen.method == "POST":
            time.sleep(0.4)
            return reply.hang_up()
        return account(reply)

    files, server = serve(half), serve(api)
    link = f"{files.url}/secret-name.pdf?token=secret"
    fields = {"file": "https://example.com/secret-name.pdf?token=secret", "to": "pdf"}
    done = job("succeeded", download_url=link, output_count=1)

    def plain(client: Novitora) -> None:
        with pytest.raises(APITimeoutError):
            client.start("convert", fields, timeout=0.1, retries=False)
        with pytest.raises(APIConnectionError):
            client.download(done, retries=False).bytes()
        client.account.get()
        client.account.get()

    async def with_async(client: AsyncNovitora) -> None:
        with pytest.raises(APITimeoutError):
            await client.start("convert", fields, timeout=0.1, retries=False)
        with pytest.raises(APIConnectionError):
            await (await client.download(done, retries=False)).bytes()
        await client.account.get()
        await client.account.get()

    do(server, both(plain, with_async))
    assert told(server) == ["", "start;end=late;ms=_, download;end=broken;ms=_", ""]
    assert len(files.seen) == 1 and not ours(files.seen)  # no other address hears of it


def test_nothing_of_the_customers_is_in_it(do: Do, serve: Serve) -> None:
    size = 21 * 1024 * 1024
    storage = serve(lambda _, reply, __: reply.send(200))

    def api(seen: Seen, reply: Reply, _: int) -> None:
        if seen.path.startswith("/v1/files"):
            part = {"url": f"{storage.url}/secret-part?sig=secret", "offset": 0, "size": size, "received": False}
            upload: Any = {"parts": [part], "headers": {}} if seen.method == "POST" else None
            return reply.json(200, {"id": "file_1", "status": "ready", "upload": upload}, {"request-id": "req_file"})
        if seen.path.startswith("/v1/tools/"):
            strange = seen.path.endswith("/protect-pdf")
            return reply.json(201, job("queued"), {"request-id": "secret id" if strange else "req_start"})
        if seen.path.startswith("/v1/jobs/"):
            return reply.json(200, job("succeeded"))
        if seen.path == "/v1/batches/convert":
            return reply.json(422, failure("secret_code"))
        return account(reply)

    server = serve(api)
    fields: Dict[str, Any] = {"file": bytes(size), "to": "pdf", "password": "secret"}
    many = {"files": ["https://example.com/secret"], "to": "pdf"}

    def plain(client: Novitora) -> None:
        client.run("convert", fields, idempotency_key="secret-key")
        with pytest.raises(APIError):
            client.batches.start("convert", many)
        client.start("protect-pdf", {"file": "file_1", "password": "secret"})
        client.account.get()

    async def with_async(client: AsyncNovitora) -> None:
        await client.run("convert", fields, idempotency_key="secret-key")
        with pytest.raises(APIError):
            await client.batches.start("convert", many)
        await client.start("protect-pdf", {"file": "file_1", "password": "secret"})
        await client.account.get()

    do(server, both(plain, with_async))
    every = [one for seen in server.seen for one in seen.headers.get(LAST, "").split(", ") if one]
    assert [re.sub(r"ms=\d+", "ms=_", one) for one in every] == [
        "upload;end=ok;ms=_",
        "start;end=ok;ms=_;id=req_start",
        "wait;end=ok;ms=_",
        "start;end=refused;ms=_;id=req_1",
        "start;end=ok;ms=_",
    ]
    assert all(SHAPE.fullmatch(one) for one in every)
    assert len(storage.seen) == 1 and not ours(storage.seen)


def test_a_damaged_result_and_a_reader_that_stopped(do: Do, serve: Serve) -> None:
    files = serve(lambda _, reply, __: reply.send(200, b"not as long as promised"))
    server = serve(lambda _, reply, __: account(reply))
    wrong = {"id": "file_1", "name": "a.pdf", "size": 5, "url": files.url}
    right = {**wrong, "size": 23}

    def plain(client: Novitora) -> None:
        with pytest.raises(NovitoraError, match="This is not the result"):
            client.download(wrong)
        client.download(right).close()
        client.download(right).bytes()
        client.account.get()

    async def with_async(client: AsyncNovitora) -> None:
        with pytest.raises(NovitoraError, match="This is not the result"):
            await client.download(wrong)
        await (await client.download(right)).close()
        await (await client.download(right)).bytes()
        await client.account.get()

    do(server, both(plain, with_async))
    assert told(server) == ["download;end=damaged;ms=_, download;end=stopped;ms=_, download;end=ok;ms=_"]


def test_slips_and_other_answered_calls_are_not_told(do: Do, serve: Serve) -> None:
    server = serve(
        lambda seen, reply, _: reply.json(404, failure("not_found")) if seen.path == "/v1/tools" else account(reply)
    )

    done: Any = job("succeeded")
    nothing: Any = None

    def plain(client: Novitora) -> None:
        with pytest.raises(NovitoraError, match="is no file"):
            client.run("convert", {"file": {}})
        with pytest.raises(NovitoraError, match="takes a job"):
            client.wait(nothing)
        with pytest.raises(APIError):
            client.request("GET", "/v1/tools")
        client.wait(done)
        client.account.get()
        client.account.get()

    async def with_async(client: AsyncNovitora) -> None:
        with pytest.raises(NovitoraError, match="is no file"):
            await client.run("convert", {"file": {}})
        with pytest.raises(NovitoraError, match="takes a job"):
            await client.wait(nothing)
        with pytest.raises(APIError):
            await client.request("GET", "/v1/tools")
        await client.wait(done)
        await client.account.get()
        await client.account.get()

    do(server, both(plain, with_async))
    assert set(told(server)) == {""}


def test_what_never_arrived_takes_nothing_with_it(do: Do, serve: Serve) -> None:
    def api(seen: Seen, reply: Reply, count: int) -> None:
        if seen.path != "/v1/account":
            return reply.json(422, failure("unknown_option"))
        return reply.hang_up() if count == 2 else account(reply)

    server = serve(api)
    fields = {"file": "file_1", "to": "pdf"}

    def plain(client: Novitora) -> None:
        with pytest.raises(APIError):
            client.start("convert", fields)
        with pytest.raises(NovitoraError, match="cannot be sent as JSON"):
            client.request("POST", "/v1/tools/convert", json={"to": {1}})
        with pytest.raises(APIConnectionError):
            client.account.get(retries=False)
        client.account.get()

    async def with_async(client: AsyncNovitora) -> None:
        with pytest.raises(APIError):
            await client.start("convert", fields)
        with pytest.raises(NovitoraError, match="cannot be sent as JSON"):
            await client.request("POST", "/v1/tools/convert", json={"to": {1}})
        with pytest.raises(APIConnectionError):
            await client.account.get(retries=False)
        await client.account.get()

    do(server, both(plain, with_async))
    start = "start;end=refused;ms=_;id=req_1"
    assert told(server) == ["", start, f"{start}, other;end=broken;ms=_"]


def test_five_with_one_request_and_each_once_with_many_threads(serve: Serve) -> None:
    server = serve(
        lambda seen, reply, _: account(reply) if seen.method == "GET" else reply.json(422, failure("unknown_option"))
    )
    with Novitora(api_key="nvt_live_eu_x", base_url=server.url) as client:

        def start() -> None:
            with pytest.raises(APIError):
                client.start("convert", {"file": "file_1", "to": "pdf"})

        threads = [threading.Thread(target=start) for _ in range(18)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        for _ in range(5):
            client.account.get()
    counts = [one.count("start;") for one in told(server)]
    assert max(counts) <= 5 and sum(counts) == 18 and counts[-1] == 0


def test_telemetry_switches_it_off_but_not_the_number_of_a_try(do: Do, serve: Serve, pauses: List[float]) -> None:
    def api(seen: Seen, reply: Reply, count: int) -> None:
        if seen.method == "GET":
            return account(reply)
        return reply.json(503, failure("busy", True)) if count < 3 else reply.json(201, job("queued"))

    server = serve(api)

    def plain(client: Novitora) -> None:
        client.start("convert", {"file": "file_1", "to": "pdf"})
        client.account.get()

    async def with_async(client: AsyncNovitora) -> None:
        await client.start("convert", {"file": "file_1", "to": "pdf"})
        await client.account.get()

    do(server, both(plain, with_async), telemetry=False)
    assert set(told(server)) == {""}
    assert [one.headers.get("novitora-attempt") for one in server.seen] == [None, "2", "3", None]


def test_a_wait_counts_its_own_tries(do: Do, serve: Serve, pauses: List[float]) -> None:
    server = serve(
        lambda _, reply, count: (
            reply.json(502, "away")
            if count in (2, 3)
            else reply.json(200, job("running" if count < 5 else "succeeded"))
        )
    )
    do(server, lambda client: client.wait("job_1"))
    assert [one.headers.get("novitora-attempt") for one in server.seen] == [None, None, "2", "3", None]


def test_a_stream_of_many_parts_is_told_as_one_upload(do: Do, serve: Serve) -> None:
    storage = serve(lambda _, reply, __: reply.send(200, b""))
    part, size = 8 * 1024 * 1024, 20 * 1024 * 1024 + 1

    def api(seen: Seen, reply: Reply, _: int) -> None:
        if seen.path == "/v1/account":
            return account(reply)
        parts = [
            {
                "number": n + 1,
                "url": storage.url,
                "offset": n * part,
                "size": min(part, size - n * part),
                "received": False,
            }
            for n in range(3)
        ]
        upload: Any = {"parts": parts, "headers": {}} if seen.method == "POST" else None
        return reply.json(200, {"id": "file_1", "status": "ready", "upload": upload})

    server = serve(api)

    def plain(client: Novitora) -> None:
        client.files.upload(from_stream(io.BytesIO(bytes(size)), name="a.mov", size=size))
        client.account.get()

    async def with_async(client: AsyncNovitora) -> None:
        await client.files.upload(from_stream(io.BytesIO(bytes(size)), name="a.mov", size=size))
        await client.account.get()

    do(server, both(plain, with_async))
    assert [one for one in told(server) if one] == ["upload;end=ok;ms=_"]


def test_a_call_whose_max_total_was_over_is_told_as_late(do: Do, serve: Serve, tmp_path: Path) -> None:
    def slow(seen: Seen, reply: Reply, _: int) -> None:
        if seen.path == "/begins":
            reply.send(200, b"the beginning", {"content-length": "50"})
        time.sleep(0.6)
        reply.hang_up()

    def api(seen: Seen, reply: Reply, _: int) -> None:
        if seen.path == "/v1/account":
            return account(reply)
        time.sleep(0.6)
        return reply.hang_up()

    files, server = serve(slow), serve(api)
    begins = {"id": "file_1", "name": "a.pdf", "size": 50, "url": f"{files.url}/begins"}
    silent = {**begins, "url": f"{files.url}/silent"}
    folder = f"{tmp_path}/"

    def plain(client: Novitora) -> None:
        with pytest.raises(APITimeoutError):
            client.start("convert", {"file": "file_1", "to": "pdf"}, max_total=0.2)
        with pytest.raises(APITimeoutError):
            client.start("convert", {"file": b"small", "to": "pdf"}, max_total=0.2)
        with pytest.raises(APITimeoutError):
            client.files.upload(b"small", max_total=0.2)
        with pytest.raises(APITimeoutError):
            client.wait("job_1", max_total=0.2)
        client.account.get()
        with pytest.raises(APITimeoutError):
            client.download(begins, max_total=0.2).bytes()
        with pytest.raises(APITimeoutError):
            client.download(silent, max_total=0.2)
        with pytest.raises(APITimeoutError):
            save(client.download(begins), folder, max_total=0.2)
        client.account.get()

    async def with_async(client: AsyncNovitora) -> None:
        with pytest.raises(APITimeoutError):
            await client.start("convert", {"file": "file_1", "to": "pdf"}, max_total=0.2)
        with pytest.raises(APITimeoutError):
            await client.start("convert", {"file": b"small", "to": "pdf"}, max_total=0.2)
        with pytest.raises(APITimeoutError):
            await client.files.upload(b"small", max_total=0.2)
        with pytest.raises(APITimeoutError):
            await client.wait("job_1", max_total=0.2)
        await client.account.get()
        with pytest.raises(APITimeoutError):
            await (await client.download(begins, max_total=0.2)).bytes()
        with pytest.raises(APITimeoutError):
            await save(client.download(silent), folder, max_total=0.2)
        with pytest.raises(APITimeoutError):
            await save(await client.download(begins), folder, max_total=0.2)
        await client.account.get()

    do(server, both(plain, with_async))
    all_told = ", ".join(one for one in told(server) if one).split(", ")
    assert all_told == [
        "start;end=late;ms=_",
        "start;end=late;ms=_",
        "upload;end=late;ms=_",
        "wait;end=late;ms=_",
        *["download;end=late;ms=_"] * 3,
    ]
