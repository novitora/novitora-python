# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import os
import threading
import time
from pathlib import Path
from typing import Any, AsyncIterator, Dict, Iterator, List, Optional, cast

import pytest
from conftest import REAL_SLEEP, Do, Reply, Seen, Serve, Store, failure, job

from novitora import (
    APITimeoutError,
    AsyncNovitora,
    JobWarningError,
    Novitora,
    NovitoraError,
    from_path,
    from_stream,
    save,
)
from novitora._then_delete import sent_for

MB = 1024 * 1024
pytestmark = pytest.mark.usefixtures("pauses")


def some(size: int) -> bytes:
    return b"".join(place.to_bytes(4096, "big") for place in range(size // 4096 + 1))[:size]


def pieces(all: bytes, size: int = 700_001) -> Iterator[memoryview]:
    """Of an awkward size, so that no part begins where a piece does. They come in one and the same buffer."""
    same = bytearray(size)
    for place in range(0, len(all), size):
        piece = all[place : place + size]
        same[: len(piece)] = piece
        yield memoryview(same)[: len(piece)]


class OnlyReads:
    """Such as the body that a store gives: it cannot go back, and gives less than it was asked for."""

    def __init__(self, all: bytes) -> None:
        self.file = io.BytesIO(all)

    def read(self, size: int) -> bytes:
        return self.file.read(min(size, 300_007))


class ReadsAsync(OnlyReads):
    async def read(self, size: int) -> bytes:  # type: ignore[override]
        await asyncio.sleep(0)
        return super().read(size)


async def gives_async(all: bytes) -> AsyncIterator[bytes]:
    for piece in pieces(all):
        await asyncio.sleep(0)
        yield b""
        yield bytes(piece)


def test_a_stream_goes_out_in_parts_while_it_arrives_a_few_at_a_time(serve: Serve, do: Do) -> None:
    now: List[int] = []
    most: List[int] = []

    def slow(request: Seen, reply: Reply) -> bool:
        if request.method == "PUT":
            now.append(1)
            most.append(len(now))
            REAL_SLEEP(0.02)
            now.pop()
        return False

    all = some(50 * MB + 7)
    for make in (pieces, OnlyReads, io.BytesIO):
        store = Store(serve, slow)
        file = from_stream(cast(Any, make)(all), name="talk.mov", size=len(all))
        do(store.server, lambda client, file=file: client.run("convert", {"file": file, "to": "mp4"}))
        assert store.files["file_1"].content() == all
        assert json.loads(store.starts[0].body) == {"file": "file_1", "to": "mp4"}
    assert 1 < max(most) <= 4


@pytest.mark.parametrize("make", [ReadsAsync, gives_async])
def test_with_asyncio_a_stream_may_be_async_too(serve: Serve, make: Any) -> None:
    all = some(30 * MB)
    store = Store(serve)

    async def work() -> None:
        async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
            await client.run("convert", {"file": from_stream(make(all), name="a.mov", size=len(all)), "to": "mp4"})
            await client.files.upload(from_stream(make(all), name="b.mov"))

    asyncio.run(work())
    assert [file.content() == all for file in store.files.values()] == [True, True]
    client = Novitora(api_key="nvt_live_eu_x", base_url=store.url)
    with pytest.raises(NovitoraError, match="needs AsyncNovitora"):
        client.files.upload(from_stream(make(all), name="a.mov", size=len(all)))


def test_a_break_costs_one_part_an_address_that_ran_out_is_asked_for_again_and_the_job_is_paid_once(
    serve: Serve, do: Do
) -> None:
    puts: List[str] = []

    def before(request: Seen, reply: Reply) -> bool:
        if request.method != "PUT":
            return False
        _, _, round, _, _ = request.path.split("/")
        puts.append(round)
        if len(puts) == 2:
            reply.hang_up()
            return True
        # All addresses of the first round are over from here on.
        if round == "1" and len(puts) > 4:
            reply.json(404, failure("not_found"))
            return True
        return False

    all = some(60 * MB)
    store = Store(serve, before)
    file = from_stream(pieces(all), name="talk.mov", size=len(all))
    do(store.server, lambda client: client.run("convert", {"file": file, "to": "mp4"}))
    assert store.files["file_1"].content() == all
    assert store.round == 2
    # Eight parts, one that broke, and those that were on their way when the addresses ran out.
    assert len(puts) <= 8 + 1 + 4
    assert (len(store.jobs), len(store.starts)) == (1, 1)


def test_a_size_that_is_wrong_starts_nothing_and_the_error_names_both_numbers(serve: Serve, do: Do) -> None:
    store = Store(serve)
    all = some(30 * MB)
    for size, words in (
        (len(all) + 5, f"ended after {len(all)} bytes, but `size` says {len(all) + 5}"),
        (len(all) - 5, f"at least {len(all)} bytes, but `size` says {len(all) - 5}"),
        (10, "bytes, but `size` says 10"),
    ):
        file = from_stream(pieces(all), name="talk.mov", size=size)
        with pytest.raises(NovitoraError, match=words):
            do(store.server, lambda client, file=file: client.run("convert", {"file": file, "to": "mp4"}))
    assert store.starts == []
    # The last part never went, so no file is complete.
    assert all and [one for one in store.files.values() if len(one.parts) * one.part >= one.size] == []


def test_without_a_size_it_is_collected_up_to_a_limit_that_the_caller_can_set_lower(serve: Serve, do: Do) -> None:
    store = Store(serve)
    small, big = some(3 * MB), some(24 * MB)
    read: List[int] = []

    def endless() -> Iterator[bytes]:
        while True:
            read.append(1)
            yield bytes(MB)

    def send(**given: Any) -> None:
        file = from_stream(given.pop("stream"), name="a.mov", **given)
        do(store.server, lambda client: client.run("convert", {"file": file, "to": "mp4"}))

    send(stream=pieces(small))
    assert store.files == {} and small in store.starts[0].body
    send(stream=pieces(big))
    assert store.files["file_1"].content() == big
    with pytest.raises(NovitoraError, match="Give `size`"):
        send(stream=endless(), max_in_memory=5 * MB)
    assert (len(read), len(store.starts)) == (6, 2)


def test_several_streams_come_in_their_order_and_a_batch_takes_them_too(serve: Serve, do: Do) -> None:
    def before(request: Seen, reply: Reply) -> bool:
        if not request.path.startswith("/v1/batches/"):
            return False
        store.starts.append(request)
        reply.json(201, {"id": "batch_1", "status": "finished", "counts": {}})
        return True

    store = Store(serve, before)
    all = [some(25 * MB), b"small", bytes(21 * MB)]

    def files() -> List[Any]:
        return [from_stream(pieces(one), name=f"{place}.pdf", size=len(one)) for place, one in enumerate(all)]

    do(store.server, lambda client: client.run("merge-pdf", {"files": files()}))
    many = [*files(), from_stream(io.BytesIO(), name="empty")]
    do(store.server, lambda client: client.batches.run("compress-pdf", {"files": many}))
    for start in store.starts:
        first, second, third, *rest = json.loads(start.body)["files"]
        assert store.files[first].content() == all[0]
        assert b"small" in store.files[second].content()
        assert store.files[third].content() == all[2]
        assert [one[:5] for one in rest] == ["data:"][: len(rest)]


def test_a_result_can_be_read_like_a_file(serve: Serve) -> None:
    store = Store(serve)

    async def with_async() -> List[bytes]:
        async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
            result = await client.download(done)
            return [await result.read(4), await result.read(4), await result.read(), await result.read(4)]

    with Novitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
        done = client.run("convert", {"file": b"a", "to": "pdf"})
        result = client.download(done)
        assert [result.read(4), result.read(4), result.read(), result.read(4)] == [b"the ", b"resu", b"lt", b""]
    assert asyncio.run(with_async()) == [b"the ", b"resu", b"lt", b""]


def test_what_was_collected_is_let_go_as_soon_as_it_is_sent(serve: Serve, do: Do) -> None:
    held: List[int] = []

    def gives(place: int) -> Iterator[bytes]:
        held.append(sum(one.whole is not None for one in files[:place]))
        yield bytes(9 * MB)

    files: List[Any] = [from_stream(gives(place), name=f"{place}.pdf") for place in range(4)]
    do(Store(serve).server, lambda client: client.run("merge-pdf", {"files": files}))
    # The first three are read to see whether all of them fit into one request. From there on it is one at a time.
    assert held[3] == 0


def test_what_is_no_stream_gives_no_bytes_was_read_already_or_breaks_off_is_said_in_words(serve: Serve, do: Do) -> None:
    store = Store(serve)
    wrong: Any
    for wrong, words in (
        ({"stream": None}, "not nothing"),
        ({"stream": "a.mov"}, "not str"),
        ({"stream": b"bytes"}, "not bytes"),
        ({"stream": io.BytesIO(), "name": ""}, "needs a name"),
        ({"stream": io.BytesIO(), "size": -1}, "`size` is a whole number"),
    ):
        with pytest.raises(NovitoraError, match=words):
            cast(Any, from_stream)(**{"name": "a", **wrong})

    def start(stream: Any, **more: Any) -> Any:
        file = from_stream(stream, name="a.mov", **more)
        return do(store.server, lambda client: client.start("convert", {"file": file, "to": "mp4"}))

    with pytest.raises(NovitoraError, match="gives text"):
        start(io.StringIO("text"))
    twice = from_stream(io.BytesIO(b"once"), name="a.mov")
    do(store.server, lambda client: client.start("convert", {"file": twice, "to": "mp4"}))
    with pytest.raises(NovitoraError, match="was read already"):
        do(store.server, lambda client: client.start("convert", {"file": twice, "to": "mp4"}))

    def breaks() -> Iterator[bytes]:
        yield bytes(9 * MB)
        raise ConnectionResetError("the store hung up")

    with pytest.raises(NovitoraError, match=f"broke off after {9 * MB} bytes: the store hung up") as caught:
        start(breaks(), size=30 * MB)
    assert isinstance(caught.value.__cause__, ConnectionResetError)
    assert len(store.starts) == 1


def test_max_total_ends_a_call_that_waits_for_the_next_bytes_of_a_stream(serve: Serve, do: Do) -> None:
    store = Store(serve)
    on = threading.Event()

    def silent() -> Iterator[bytes]:
        yield bytes(9 * MB)
        on.wait(20)

    file = from_stream(silent(), name="a.mov", size=40 * MB)
    began = time.monotonic()
    with pytest.raises(APITimeoutError) as caught:
        do(store.server, lambda client: client.run("convert", {"file": file, "to": "mp4"}, max_total=0.4))
    assert time.monotonic() - began < 2
    on.set()
    assert (caught.value.idempotency_key or "").startswith("sdk-")
    assert store.starts == []


@pytest.mark.parametrize(
    "where", ["the upload", "the start", "the wait", "the key", "the link of the result", "the bytes of the result"]
)
def test_with_max_total_the_call_ends_in_time_when_the_server_goes_silent(
    serve: Serve, do: Do, tmp_path: Path, where: str
) -> None:
    over = threading.Event()

    def answer(request: Seen, reply: Reply, count: int) -> None:
        path = request.path
        if path == "/v1/files" and where != "the upload":
            return reply.json(201, {"id": "file_1"})
        if path.startswith("/v1/tools/") and where != "the start":
            return reply.json(201, job("running"))
        if path == "/v1/jobs/job_2" and where == "the bytes of the result":
            done = job("succeeded", output_count=1, download_url=f"{server.url}/d/r")
            return reply.json(200, {**done, "id": "job_2"})
        if path.startswith("/d/"):
            reply.send(200, b"half", {"content-length": "10"})
        over.wait(20)  # nothing more ever comes

    async def key_async() -> str:
        await asyncio.sleep(20)
        return ""

    def key() -> Any:
        if where != "the key":
            return "nvt_live_eu_x"
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            over.wait(20)
            return ""
        return key_async()

    server = serve(answer)
    is_result = "result" in where
    began = time.monotonic()

    def work(client: Any) -> Any:
        if is_result:
            done = client.download("job_2", max_total=2)
            return cast(Any, save(done, tmp_path / "r.pdf"))
        return client.run("merge-pdf", {"files": ["file_0", b"a"]}, max_total=2)

    with pytest.raises(APITimeoutError, match=r"The 2 seconds of `max_total`") as caught:
        do(server, work, api_key=key)
    assert time.monotonic() - began < 6
    over.set()
    if not is_result:
        assert (caught.value.idempotency_key or "").startswith("sdk-")
    known = {"the wait": "job_1", "the link of the result": "job_2", "the bytes of the result": "job_2"}
    assert (caught.value.job or {}).get("id") == known.get(where)
    assert list(tmp_path.iterdir()) == []


def test_max_total_of_save_counts_for_the_fetching_and_a_call_in_time_is_not_touched(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    over = threading.Event()

    def before(request: Seen, reply: Reply) -> bool:
        if not request.path.startswith("/d/") or len(store.jobs) < 2:
            return False
        reply.send(200, b"half", {"content-length": "10"})
        return over.wait(20)

    store = Store(serve, before)

    def work(client: Any) -> Any:
        return client.run("convert", {"file": b"a", "to": "pdf"}, max_total=60, max_wait=50)

    done = do(store.server, work)
    do(store.server, lambda client: save(client.download(done, max_total=60), tmp_path / "a.pdf", max_total=60))
    done = do(store.server, work)
    with pytest.raises(APITimeoutError) as caught:
        do(store.server, lambda client: save(client.download(done), tmp_path / "b.pdf", max_total=0.3))
    over.set()
    assert caught.value.job and caught.value.job["id"] == "job_2"
    with pytest.raises(NovitoraError, match="max_total is a number"):
        do(store.server, lambda client: client.jobs.get("job_1", max_total=0))
    assert [one.name for one in tmp_path.iterdir()] == ["a.pdf"]


def test_then_delete_leaves_nothing_on_the_server(
    serve: Serve, do: Do, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = Store(serve)
    own = do(store.server, lambda client: client.files.upload(b"mine"))
    film = some(30 * MB)
    stream = from_stream(pieces(film), name="a.pdf", size=len(film))
    done = do(store.server, lambda client: client.run("merge-pdf", {"files": [stream, own, b"b"]}))
    assert len(store.files) == 3
    target = tmp_path / "r.pdf"
    do(store.server, lambda client: save(client.download(done), target, then_delete=True))
    assert target.read_bytes() == b"the result"
    assert store.jobs == {}
    assert list(store.files) == [own["id"]]
    assert [one for one in caplog.records if one.levelno >= logging.WARNING] == []


def test_a_file_that_can_only_be_read_is_replaced_by_one_like_it_and_on_windows_it_stays(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    store = Store(serve)
    done = do(store.server, lambda client: client.run("convert", {"file": b"a", "to": "pdf"}))
    target = tmp_path / "r.pdf"
    target.write_bytes(b"an older one")
    target.chmod(0o444)
    is_kept = os.name == "nt"  # as the system there wants it
    for then_delete in (False, True):
        with pytest.raises(NovitoraError, match="cannot be saved") if is_kept else contextlib.nullcontext():
            do(store.server, lambda client: save(client.download(done), target, then_delete=then_delete))  # noqa: B023
        assert len(store.jobs) == (0 if then_delete and not is_kept else 1)
        assert target.read_bytes() == (b"an older one" if is_kept else b"the result")
        assert target.stat().st_mode & 0o222 == 0
        assert [one.name for one in tmp_path.iterdir()] == ["r.pdf"]
    target.chmod(0o666)  # so that it can be cleared away


def test_then_delete_deletes_nothing_when_the_save_failed_and_says_it_when_only_the_deleting_did(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    broken = [True]

    def before(request: Seen, reply: Reply) -> bool:
        if request.path.startswith("/d/") and broken:
            reply.send(200, b"half", {"content-length": "10"})
            reply.hang_up()
            return True
        if request.method == "DELETE":
            reply.json(403, failure("not_allowed"))
            return True
        return False

    store = Store(serve, before)
    done = do(store.server, lambda client: client.run("convert", {"file": b"a", "to": "pdf"}))
    target = tmp_path / "r.pdf"
    with pytest.raises(NovitoraError, match="broke off"):
        do(store.server, lambda client: save(client.download(done), target, then_delete=True))
    assert [one for one in store.seen if one.method == "DELETE"] == []
    assert list(tmp_path.iterdir()) == []
    broken.clear()
    with pytest.raises(NovitoraError, match=r"is saved as .*r\.pdf, but .*job_1 is not deleted: about") as caught:
        do(store.server, lambda client: save(client.download(done), target, then_delete=True))
    assert caught.value.job and caught.value.job["id"] == "job_1"
    assert target.read_bytes() == b"the result"


def test_in_a_batch_a_part_that_is_refused_stops_another_one_that_waits_for_a_new_address(
    serve: Serve, do: Do, pauses: List[float]
) -> None:
    asked: List[Seen] = []
    is_waiting = threading.Event()

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.path == "/v1/files/start-upload":
            asked.append(request)
            if len(asked) > 1:
                is_waiting.set()
                return reply.json(429, failure("rate_limited", True), {"retry-after": "200"})
            places = [(number, f"{server.url}/part{number}") for number in (0, 1)]
            size = 11 * MB
            parts = [
                {"number": i, "offset": i * size, "size": size, "url": url, "received": False} for i, url in places
            ]
            upload: Dict[str, Any] = {"method": "PUT", "headers": {}, "parts": parts, "expires_at": ""}
            return reply.json(200, {"id": "file_big", "upload": upload})
        if request.path == "/part1":
            return reply.json(404, failure("not_found"))
        is_waiting.wait(5)
        return reply.json(413, failure("file_too_large"))

    server = serve(answer)
    film = from_stream(io.BytesIO(bytes(22 * MB)), name="a.pdf", size=22 * MB)
    with pytest.raises(NovitoraError, match="file_too_large"):
        do(server, lambda client: client.batches.start("convert", {"files": [film], "to": "pdf"}))
    assert len(asked) == 2
    assert sum(pauses) < 100


def test_an_error_of_a_download_has_the_job_so_that_nobody_pays_for_it_again(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    empty = job("succeeded", id="job_empty", data={"note": "x"})
    broken = [True]

    def before(request: Seen, reply: Reply) -> bool:
        if request.path == "/v1/jobs/job_empty":
            reply.json(200, empty)
            return True
        if request.path.startswith("/d/") and broken:
            reply.send(200, b"half", {"content-length": "10"})
            reply.hang_up()
            return True
        return False

    def read(coming: Any) -> Any:
        async def later() -> bytes:
            return cast(bytes, await (await coming).bytes())

        return coming.bytes() if hasattr(coming, "bytes") else later()

    def saved(place: Path) -> Any:
        def use(coming: Any) -> Any:
            return cast(Any, save)(coming, place)

        return use

    store = Store(serve, before)

    def failing(source: Any, use: Any, words: str, **options: Any) -> Any:
        with pytest.raises(NovitoraError, match=words) as caught:
            do(store.server, lambda client: use(client.download(source, **options)))
        return caught.value.job

    done = do(store.server, lambda client: client.run("convert", {"file": b"a", "to": "pdf"}))
    (tmp_path / "folder").write_bytes(b"")
    for source in (done, done["id"]):
        broken[:] = [True]
        assert failing(source, read, "broke off") == done
        assert failing(source, saved(tmp_path / "r.pdf"), "broke off") == done
        broken.clear()
        assert failing(source, saved(tmp_path / "folder" / "r.pdf"), "cannot be saved as") == done
    for source in (empty, "job_empty"):
        assert failing(source, read, "made no file") == empty
        assert failing(source, read, "made no file", max_total=5) == empty
    assert failing(42, read, "takes a job") is None


def test_a_job_with_a_file_that_was_not_saved_stays_and_one_line_says_so(
    serve: Serve, do: Do, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = Store(serve, results=[{"name": "r.pdf", "label": None}, {"name": "r.txt", "label": "text"}])
    done = do(store.server, lambda client: client.run("ocr-pdf", {"file": b"a"}))
    with caplog.at_level(logging.WARNING, "novitora"):
        do(store.server, lambda client: save(client.download(done), tmp_path / "r.pdf", then_delete=True))
    assert [one.path for one in store.seen if one.method == "DELETE"] == ["/v1/files/file_1out0"]
    assert list(store.jobs) == ["job_1"]
    assert [one.getMessage() for one in caplog.records if "job_1 stays, because it has 1 more" in one.getMessage()]
    assert len([one for one in caplog.records if one.levelno >= logging.WARNING]) == 1
    text = {**done["outputs"][1], "url": f"{store.url}/d/r", "size": 10}
    do(store.server, lambda client: save(client.download(text), tmp_path, then_delete=True))
    assert [one.path for one in store.seen if one.method == "DELETE"][-1] == "/v1/files/file_1out1"
    assert list(store.jobs) == ["job_1"]


def test_a_file_that_several_jobs_of_a_batch_take_goes_with_the_last_of_them(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    def before(request: Seen, reply: Reply) -> bool:
        if not request.path.startswith("/v1/batches/"):
            return False
        reply.json(201, {"id": "batch_1", "status": "finished", "counts": {}})
        return True

    store = Store(serve, before)
    (tmp_path / "film.mov").write_bytes(b"film")
    sent_for.clear()  # the other tests have jobs of the same names
    film = from_path(tmp_path / "film.mov")
    jobs = [{"file": film, "to": "mp4"}, {"file": film, "to": "mp3"}]
    do(store.server, lambda client: client.batches.run("convert", {"jobs": jobs}))
    for id, left in (("job_a", 1), ("job_b", 0)):
        outputs = [{"id": f"file_of{id}", "name": "r.mp4", "label": None}]
        facts: Dict[str, Any] = {"outputs": outputs, "output_count": 1, "download_url": f"{store.url}/d/r"}
        one = {**job("succeeded", **facts), "id": id, "batch_id": "batch_1", "inputs": [{"id": "file_1"}]}
        do(store.server, lambda client, one=one: save(client.download(one), tmp_path / "r.mp4", then_delete=True))
        assert len(store.files) == left


def deleted(store: Store) -> List[str]:
    return [one.path for one in store.seen if one.method == "DELETE"]


def test_then_delete_deletes_nothing_when_a_part_of_the_result_was_read_before(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    store = Store(serve)
    done = do(store.server, lambda client: client.run("convert", {"file": b"a", "to": "pdf"}))

    async def with_async() -> None:
        async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
            result = await client.download(done)
            await result.read(4)
            await save(result, tmp_path / "r.pdf", then_delete=True)

    with pytest.raises(NovitoraError, match="6 of its 10 bytes"):
        asyncio.run(with_async())
    with Novitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
        result = client.download(done)
        assert result.read(4) == b"the "
        with pytest.raises(NovitoraError, match="6 of its 10 bytes"):
            save(result, tmp_path / "r.pdf", then_delete=True)
        result = client.download(done)
        assert (result.read(4), result.bytes()) == (b"the ", b"result")
    assert deleted(store) == []
    assert list(tmp_path.iterdir()) == []


def test_then_delete_deletes_nothing_either_when_the_size_was_known_only_after_a_break(
    serve: Serve, tmp_path: Path
) -> None:
    def before(request: Seen, reply: Reply) -> bool:
        if not request.path.startswith("/d/"):
            return False
        if "range" not in request.headers:
            reply.send(200, b"3\r\nthe\r\n", {"content-length": "", "transfer-encoding": "chunked", "etag": '"a"'})
            reply.hang_up()
        else:
            reply.send(206, b" result", {"content-range": "bytes 3-9/10", "etag": '"a"'})
        return True

    store = Store(serve, before)
    with Novitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
        result = client.download(client.run("convert", {"file": b"a", "to": "pdf"}))
        assert (result.size, result.read(3)) == (None, b"the")
        with pytest.raises(NovitoraError, match="7 of its 10 bytes"):
            save(result, tmp_path / "r.pdf", then_delete=True)
    assert deleted(store) == []
    assert list(tmp_path.iterdir()) == []


def test_then_delete_asks_for_the_files_of_a_job_that_was_not_done_yet_when_the_caller_got_it(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    store = Store(serve, results=[{"name": "r.pdf", "label": None}, {"name": "r.txt", "label": "text"}])
    done = do(store.server, lambda client: client.start("ocr-pdf", {"file": b"a"}))
    early: Dict[str, Any] = {**done, "status": "running", "outputs": [], "output_count": 0}
    do(store.server, lambda client: save(client.download(early), tmp_path / "r.pdf", then_delete=True))
    assert list(store.jobs) == ["job_1"]


@pytest.mark.parametrize("page", [{}, {"data": [], "next_cursor": "a"}])
def test_then_delete_deletes_nothing_when_nobody_can_tell_what_else_the_job_has(
    serve: Serve, do: Do, tmp_path: Path, page: Dict[str, Any]
) -> None:
    def before(request: Seen, reply: Reply) -> bool:
        if "/outputs" in request.path:
            reply.json(200, page)
            return True
        return False

    store = Store(serve, before)
    done = do(store.server, lambda client: client.start("convert", {"file": b"a", "to": "pdf"}))
    early: Dict[str, Any] = {**done, "status": "running", "outputs": [], "output_count": 0}
    with pytest.raises(NovitoraError, match=r"is not deleted: (This came instead of a list|The list leads)"):
        do(store.server, lambda client: save(client.download(early), tmp_path / "r.pdf", then_delete=True))
    assert list(store.jobs) == ["job_1"]


def test_a_job_of_a_batch_that_is_saved_twice_gives_its_share_of_a_file_back_once(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    def before(request: Seen, reply: Reply) -> bool:
        if not request.path.startswith("/v1/batches/"):
            return False
        reply.json(201, {"id": "batch_2", "status": "finished", "counts": {}})
        return True

    store = Store(serve, before)
    (tmp_path / "film.mov").write_bytes(b"film")
    sent_for.clear()  # the other tests have jobs of the same names
    film = from_path(tmp_path / "film.mov")
    jobs = [{"file": film, "to": "mp4"}, {"file": film, "to": "mp3"}]
    do(store.server, lambda client: client.batches.run("convert", {"jobs": jobs}))
    outputs = [{"id": "file_o", "name": "r.mp4", "label": None}]
    facts: Dict[str, Any] = {"outputs": outputs, "output_count": 1, "download_url": f"{store.url}/d/r"}
    one = {**job("succeeded", **facts), "id": "job_a2", "batch_id": "batch_2", "inputs": [{"id": "file_1"}]}
    for _ in range(2):
        do(store.server, lambda client: save(client.download(one), tmp_path / "r.mp4", then_delete=True))
    assert list(store.files) == ["file_1"]


@pytest.mark.parametrize("megabytes", [11, 30])
def test_one_stream_in_two_places_is_sent_once_and_never_again_after_that(serve: Serve, do: Do, megabytes: int) -> None:
    store = Store(serve)
    all = some(megabytes * MB)
    film = from_stream(io.BytesIO(all), name="a.pdf", size=len(all))
    do(store.server, lambda client: client.run("merge-pdf", {"files": [film, film]}))
    assert list(store.files) == ["file_1"]
    assert all in store.files["file_1"].content()  # a small one stands in a form
    assert json.loads(store.starts[0].body) == {"files": ["file_1", "file_1"]}
    other = from_stream(io.BytesIO(all), name="a.pdf", size=len(all))
    do(store.server, lambda client: client.files.upload(other))
    before = len(store.seen)
    for used in (film, other):
        with pytest.raises(NovitoraError, match="was read already"):
            do(store.server, lambda client, used=used: client.files.upload(used))
    assert len(store.seen) == before


@pytest.mark.parametrize("megabytes", [8, 30])
def test_a_stream_that_two_calls_take_at_once_belongs_to_the_first_one(serve: Serve, megabytes: int) -> None:
    def before(request: Seen, reply: Reply) -> bool:
        REAL_SLEEP(0.05)
        return False

    store = Store(serve, before)
    all = some(megabytes * MB)
    film = from_stream(io.BytesIO(all), name="a.pdf", size=len(all))

    async def at_once() -> List[Any]:
        async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
            calls = [
                client.files.upload(film),
                client.files.upload(film),
                client.run("merge-pdf", {"files": ["file_0", film]}),
                client.batches.start("convert", {"files": [film], "to": "pdf"}),
            ]
            return await asyncio.gather(*calls, return_exceptions=True)

    first, *others = asyncio.run(at_once())
    assert first["id"] == "file_1"
    assert ["was read already" in str(one) for one in others] == [True] * 3
    assert list(store.files) == ["file_1"]
    assert all in store.files["file_1"].content()
    assert store.starts == []


def test_in_a_batch_a_size_of_0_is_looked_at_too(serve: Serve, do: Do) -> None:
    store = Store(serve)
    file = from_stream(io.BytesIO(b"x"), name="a.pdf", size=0)
    with pytest.raises(NovitoraError, match="at least 1 bytes"):
        do(store.server, lambda client: client.batches.start("convert", {"files": [file], "to": "pdf"}))
    assert store.seen == []


def test_a_save_that_ran_out_of_time_knows_the_job_and_asks_for_nothing_more(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    over = threading.Event()
    silent = [True]

    def before(request: Seen, reply: Reply) -> bool:
        if not request.path.startswith("/d/"):
            return False
        if not silent[0]:
            reply.send(200, b"half", {"content-length": "10", "etag": '"a"'})
        return over.wait(10)

    store = Store(serve, before)
    done = do(store.server, lambda client: client.run("convert", {"file": b"a", "to": "pdf"}))

    async def with_async() -> None:
        async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
            await save(client.download(done), tmp_path / "r.pdf", max_total=0.3)

    for silent[0] in (True, False):
        seen = len(store.seen)
        with pytest.raises(APITimeoutError) as caught:
            asyncio.run(with_async())
        assert caught.value.job and caught.value.job["id"] == "job_1"
        REAL_SLEEP(0.3)
        assert len(store.seen) == seen + 1
    over.set()


def test_nothing_is_started_any_more_when_max_total_is_over(serve: Serve) -> None:
    class Slow(io.BytesIO):
        def read(self, size: Optional[int] = -1) -> bytes:
            REAL_SLEEP(0.15)
            return super().read(size)

    store = Store(serve)
    with Novitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
        with pytest.raises(APITimeoutError):
            client.run("convert", {"file": Slow(bytes(3 * MB)), "to": "pdf"}, max_total=0.5)
        REAL_SLEEP(2.5)  # sending all of it takes 1.8 seconds, and the client stays open
    assert not [one for one in store.starts if len(one.body) > 3 * MB]


def test_read_lets_go_of_the_connection_at_the_end_and_after_an_error(serve: Serve) -> None:
    over = threading.Event()

    def before(request: Seen, reply: Reply) -> bool:
        if not request.path.startswith("/d/") or len(store.jobs) < 2:
            return False
        reply.send(200, b"half", {"content-length": "10"})
        return over.wait(10)

    store = Store(serve, before)
    with Novitora(api_key="nvt_live_eu_x", base_url=store.url) as client:
        whole = client.download(client.run("convert", {"file": b"a", "to": "pdf"}))
        assert whole.read(None) == b"the result"
        half = client.download(client.run("convert", {"file": b"b", "to": "pdf"}), max_total=1)
        with pytest.raises(APITimeoutError):
            half.read()
        for result in (whole, half):
            assert result._reading.answer.response.is_closed
    over.set()


def test_fail_on_warnings_makes_chosen_warnings_an_error_that_has_the_job(serve: Serve, do: Do) -> None:
    font = {"code": "font_replaced", "message": "We used Montserrat."}
    new = {"code": "new_one", "message": "Something new."}
    store = Store(serve, warnings=[font, new])

    def run(chosen: Any) -> Any:
        file: Optional[bytes] = b"a"
        return do(
            store.server, lambda client: client.run("convert", {"file": file, "to": "pdf"}, fail_on_warnings=chosen)
        )

    for chosen, codes in ((True, [font, new]), (["signature_broken", "font_replaced"], [font])):
        with pytest.raises(JobWarningError, match=r"We used Montserrat\. \(font_replaced\)") as caught:
            run(chosen)
        assert caught.value.warnings == codes
        assert caught.value.job["status"] == "succeeded"
    for chosen in (False, [], ["signature_broken"]):
        assert run(chosen)["status"] == "succeeded"
    before = len(store.seen)
    with pytest.raises(NovitoraError, match="fail_on_warnings is True, or a list"):
        run("font_replaced")
    assert len(store.seen) == before
    with pytest.raises(TypeError, match="fail_on_warnings"):
        do(store.server, lambda client: client.batches.run("convert", {"files": ["file_1"]}, fail_on_warnings=True))
