# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import asyncio
import errno
import gzip
import hashlib
import io
import itertools
import json
import os
import re
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from email.parser import BytesParser
from email.policy import HTTP
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, cast

import pytest
from conftest import REAL_SLEEP, Do, Reply, Seen, Serve, batch, failure, job

from novitora import (
    APIConnectionError,
    APIError,
    AsyncNovitora,
    File,
    Novitora,
    NovitoraError,
    ServerError,
    from_path,
    has_ended,
    save,
)
from novitora._files import CHUNK, Body, open_file
from novitora._runners import Clock, Gate, Stream
from novitora._steps import Late, Total

MB = 1024 * 1024
pytestmark = pytest.mark.usefixtures("pauses")


def is_start(request: Seen) -> bool:
    return request.path.startswith("/v1/tools/")


def test_text_is_never_read_as_a_path_on_the_disk(serve: Serve, do: Do, tmp_path: Path) -> None:
    server = serve(lambda _, reply, count: reply.json(201, job("succeeded")))
    secret = tmp_path / "secret.txt"
    secret.write_text("secret")
    # Nor is it repeated in the error: it can be a link with a secret in it, or what stands in a file.
    refused = "^(?!.*secret).*neither a link nor an id"
    for file in (str(secret), "./secret.txt", f"file://{secret}", "example.com/a.docx?sign=secret", "job_1\n"):
        with pytest.raises(NovitoraError, match=refused):
            do(server, lambda client, file=file: client.start("convert", {"file": file, "to": "pdf"}))
        with pytest.raises(NovitoraError, match=refused):
            do(server, lambda client, file=file: client.start("merge-pdf", {"files": ["file_1", file]}))
    assert server.seen == []


def test_a_folder_is_no_file(serve: Serve, do: Do, tmp_path: Path) -> None:
    server = serve(lambda _, reply, count: reply.json(201, job("succeeded")))
    with pytest.raises(NovitoraError, match="is not a file"):
        do(server, lambda client: client.run("convert", {"file": from_path(tmp_path), "to": "pdf"}))
    with pytest.raises(FileNotFoundError) as caught:
        do(server, lambda client: client.run("convert", {"file": from_path(tmp_path / "none"), "to": "pdf"}))
    assert isinstance(caught.value, NovitoraError)
    assert str(caught.value) == f"The file {tmp_path / 'none'} cannot be read: it is not there (ENOENT)."
    assert (caught.value.errno, caught.value.filename) == (errno.ENOENT, str(tmp_path / "none"))
    assert server.seen == []


@pytest.mark.skipif(os.name == "nt" or os.geteuid() == 0, reason="nothing is closed to this user")
def test_a_file_that_may_not_be_read_and_a_folder_that_may_not_be_written_to(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    server = serve(lambda _, reply, count: reply.send(200, b"pdf"))
    (tmp_path / "secret.pdf").write_bytes(b"a")
    (tmp_path / "secret.pdf").chmod(0)
    with pytest.raises(PermissionError, match=r"secret\.pdf cannot be read") as caught:
        do(server, lambda client: client.files.upload(from_path(tmp_path / "secret.pdf")))
    assert isinstance(caught.value, NovitoraError)
    assert server.seen == []
    (tmp_path / "closed").mkdir(mode=0o500)
    target = tmp_path / "closed" / "new" / "a.pdf"
    done = job("succeeded", output_count=1, download_url=f"{server.url}/link")
    with pytest.raises(PermissionError, match=r"cannot be saved as .*a\.pdf") as caught:
        do(server, lambda client: save(client.download(done), target))
    assert isinstance(caught.value, NovitoraError)


@pytest.mark.parametrize("client", [Novitora, AsyncNovitora])
def test_a_result_whose_place_cannot_even_be_looked_at_is_let_go_of(
    serve: Serve, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, client: Any
) -> None:
    server = serve(lambda _, reply, count: reply.send(200, b"pdf"))
    done = job("succeeded", output_count=1, download_url=f"{server.url}/link")
    results: List[Any] = []

    def closed(self: Path) -> bool:
        raise PermissionError(errno.EACCES, "Permission denied", str(self))

    async def in_a_loop() -> None:
        async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=server.url) as novitora:
            results.append(await novitora.download(done))
            await save(results[0], tmp_path / "a.pdf")

    monkeypatch.setattr(Path, "is_dir", closed)
    with pytest.raises(PermissionError, match=r"cannot be saved as .*a\.pdf") as caught:
        if client is AsyncNovitora:
            asyncio.run(in_a_loop())
        else:
            with Novitora(api_key="nvt_live_eu_x", base_url=server.url) as novitora:
                results.append(novitora.download(done))
                save(results[0], tmp_path / "a.pdf")
    assert isinstance(caught.value, NovitoraError)
    assert results[0]._reading.answer.response.is_closed


def test_a_file_is_closed_before_its_last_bytes_go(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "a").write_bytes(b"a" * (CHUNK + 1))
    files: List[Any] = []

    def noted(*given: Any) -> Any:
        files.append(open(*given))  # noqa: SIM115
        return files[-1]

    monkeypatch.setattr("novitora._files.open", noted, raising=False)
    source = open_file(from_path(tmp_path / "a"), "file").source
    assert [(len(chunk), files[0].closed) for chunk in source.read(0, CHUNK + 1)] == [(CHUNK, False), (1, True)]


@pytest.mark.parametrize("times", [2, 3])
def test_too_many_open_files_are_waited_out_like_a_broken_connection(
    serve: Serve, do: Do, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, times: int
) -> None:
    server = serve(lambda _, reply, count: reply.json(201, job("succeeded")))
    (tmp_path / "a.pdf").write_bytes(b"pdf")
    refused: List[int] = []

    def crowded(*given: Any) -> Any:
        if len(refused) < times:
            refused.append(1)
            raise OSError(errno.EMFILE, "Too many open files", str(given[0]))
        return cast(Any, open)(*given)

    monkeypatch.setattr("novitora._files.open", crowded, raising=False)

    def work(client: Any) -> Any:
        return client.run("convert", {"file": from_path(tmp_path / "a.pdf"), "to": "pdf"})

    if times == 2:
        assert do(server, work)["id"] == "job_1"
    else:
        with pytest.raises(APIConnectionError, match="too many files open"):
            do(server, work)


def test_reading_a_slow_stream_does_not_stop_the_event_loop(serve: Serve) -> None:
    server = serve(lambda _, reply, count: reply.json(201, job("succeeded")))
    ticks: List[float] = []

    class Slow(OnlyReads):
        def read(self) -> bytes:
            REAL_SLEEP(0.5)
            return b"pdf"

    async def tick() -> None:
        while True:
            ticks.append(time.monotonic())
            await asyncio.sleep(0.01)

    async def main() -> None:
        async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=server.url) as client:
            beside = asyncio.create_task(tick())
            slow = cast(Any, Slow)
            await client.run("convert", {"file": slow(), "to": "pdf"})
            await client.files.upload(slow())
            beside.cancel()

    asyncio.run(main())
    assert max(after - before for before, after in itertools.pairwise(ticks)) < 0.4


class OnlyReads:
    """The body of an answer in some libraries."""

    def read(self) -> bytes:
        return b"fifth"


def test_small_files_travel_in_the_start_itself(serve: Serve, do: Do, tmp_path: Path) -> None:
    server = serve(lambda _, reply, count: reply.json(201, job("succeeded")))
    path = tmp_path / "ж 1.pdf"
    path.write_bytes(b"first")
    opened = io.BytesIO(b"--fourth")
    opened.seek(2)
    # The last name is what Python makes of one that an old archive brought onto a Linux disk.
    files = [from_path(path), File(b"second", 'a "b".pdf'), b"third", opened, OnlyReads(), File(b"sixth", "\udcee.pdf")]
    do(server, lambda client: client.start("merge-pdf", {"files": files, "file_name": "all", "linearize": True}))
    assert len(server.seen) == 1
    request = server.seen[0]
    form = BytesParser(policy=HTTP).parsebytes(
        f"content-type: {request.headers['content-type']}\r\n\r\n".encode() + request.body
    )
    parts = list(form.iter_parts())
    names = [re.findall(r'name="([^"]*)"', part["content-disposition"])[0] for part in parts]
    assert names == ["files"] * 6 + ["file_name", "linearize"]
    assert [part.get_payload(decode=True) for part in parts] == [
        b"first",
        b"second",
        b"third",
        b"fourth",
        b"fifth",
        b"sixth",
        b"all",
        b"true",
    ]
    assert [one.decode() for one in re.findall(rb'filename="([^"]*)"', request.body)] == [
        "ж 1.pdf",
        "a %22b%22.pdf",
        "file",
        "file",
        "file",
        "\ufffd.pdf",
    ]


def test_a_font_travels_in_the_call_that_adds_it_and_a_link_is_only_named(serve: Serve, do: Do) -> None:
    server = serve(lambda _, reply, count: reply.json(201, {"id": "font_1", "status": "checking"}))
    do(server, lambda client: client.fonts.add({"file": File(b"font", "Brand.ttf"), "licensed": True}))
    request = server.seen[0]
    form = BytesParser(policy=HTTP).parsebytes(
        f"content-type: {request.headers['content-type']}\r\n\r\n".encode() + request.body
    )
    assert [part.get_payload(decode=True) for part in form.iter_parts()] == [b"font", b"true"]
    assert re.findall(rb'name="([^"]*)"', request.body) == [b"file", b"Brand.ttf", b"licensed"]
    link = {"file": "https://example.com/Brand.ttf", "licensed": True}
    assert do(server, lambda client: client.fonts.add(link, idempotency_key="brand"))["id"] == "font_1"
    assert json.loads(server.seen[1].body) == link
    assert server.seen[1].headers["idempotency-key"] == "brand"
    assert [one.path for one in server.seen] == ["/v1/fonts", "/v1/fonts"]


def test_files_beside_links_are_sent_first_with_keys_that_a_second_run_makes_again(serve: Serve, do: Do) -> None:
    lock, sent = threading.Lock(), [0]

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if is_start(request):
            return reply.json(201, job("succeeded"))
        with lock:
            sent[0] += 1
            number = sent[0]
        reply.json(201, {"id": f"file_{number}"})

    server = serve(answer)
    files = [File(b"same", "a.pdf"), {"id": "job_9"}, File(b"same", "a.pdf")]
    for _ in range(2):
        do(server, lambda client: client.start("merge-pdf", {"files": files}, idempotency_key="order-7"))
    uploads = [one.headers["idempotency-key"] for one in server.seen if one.path == "/v1/files"]
    # The same keys as the Node.js library makes, so a job can be repeated from either.
    texts = ('["order-7","files",0]', '["order-7","files",2]')
    expected = {f"sdk-{hashlib.sha256(text.encode()).hexdigest()}" for text in texts}
    assert len(uploads) == 4 and set(uploads) == expected
    starts = [one for one in server.seen if is_start(one)]
    assert [one.headers["idempotency-key"] for one in starts] == ["order-7", "order-7"]
    assert json.loads(starts[0].body)["files"][1] == "job_9"


def test_a_file_that_becomes_shorter_while_it_is_sent_is_an_error_of_its_own(serve: Serve, do: Do) -> None:
    class Cut(io.BytesIO):
        def read(self, size: Optional[int] = -1) -> bytes:
            return b""

    server = serve(lambda _, reply, count: reply.json(201, job("succeeded")))
    with pytest.raises(NovitoraError, match="became shorter") as caught:
        do(server, lambda client: client.run("convert", {"file": Cut(b"12345"), "to": "pdf"}))
    assert not isinstance(caught.value, APIConnectionError)
    assert len(server.seen) <= 1


def test_a_big_file_goes_in_parts_and_a_repeat_sends_only_what_is_missing(serve: Serve, do: Do, tmp_path: Path) -> None:
    size, part = 48 * MB, 8 * MB
    content = b"".join(number.to_bytes(4, "little") * 1024 for number in range(size // 4096))
    lock = threading.Lock()
    got: Dict[int, bytes] = {}
    now, most, asked = [0], [0], [0]
    second = threading.Event()

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if is_start(request):
            return reply.json(201, job("succeeded"))
        if request.method == "PUT":
            number = int(request.path.split("/")[-1])
            with lock:
                now[0] += 1
                most[0] = max(most[0], now[0])
                if most[0] > 1:
                    second.set()
            second.wait(10)
            REAL_SLEEP(0.05)
            with lock:
                now[0] -= 1
            # The addresses of the first round run out before the last two parts went.
            if request.path.startswith("/up1/") and number > 4:
                return reply.json(404, failure("not_found"))
            got[number] = request.body
            return reply.send(200)
        if request.path == "/v1/files/start-upload":
            asked[0] += 1
        parts = [
            {
                "number": i + 1,
                "offset": i * part,
                "size": part,
                "url": f"{server.url}/up{asked[0]}/{i + 1}",
                "received": i + 1 in got,
            }
            for i in range(size // part)
        ]
        upload = {"method": "PUT", "headers": {"X-Part": "yes"}, "parts": parts, "expires_at": ""}
        reply.json(200, {"id": "file_big", "upload": None if len(got) == len(parts) else upload})

    server = serve(answer)
    film = tmp_path / "film.mp4"
    film.write_bytes(content)
    do(server, lambda client: client.start("compress-video", {"file": from_path(film)}))
    assert asked[0] == 2
    assert 1 < most[0] <= 4
    assert b"".join(got[number] for number in sorted(got)) == content
    puts = [one for one in server.seen if one.method == "PUT"]
    assert all("authorization" not in one.headers and one.headers["x-part"] == "yes" for one in puts)
    assert len([one for one in puts if one.path.startswith("/up2/")]) == 2
    asks = [one for one in server.seen if one.path == "/v1/files/start-upload"]
    assert len({one.headers["idempotency-key"] for one in asks}) == 1


def test_what_has_begun_when_an_address_runs_out_goes_on_and_only_the_rest_gets_new_addresses(
    serve: Serve, do: Do
) -> None:
    over = threading.Event()
    got: Set[int] = set()
    asked = [0]

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "PUT":
            number = int(request.path.split("/")[-1])
            if request.path == "/up1/5":
                reply.json(404, failure("not_found"))
                return over.set()
            # The second, third and fourth part are still on their way when the address of the fifth is over.
            if 1 < number < 5:
                over.wait(10)
                REAL_SLEEP(0.3)
            got.add(number)
            return reply.send(200)
        if request.path != "/v1/files/start-upload":
            return reply.json(200, {"id": "file_1"})
        asked[0] += 1
        parts = [
            {
                "number": i + 1,
                "offset": i,
                "size": 1,
                "url": f"{server.url}/up{asked[0]}/{i + 1}",
                "received": i + 1 in got,
            }
            for i in range(6)
        ]
        reply.json(200, {"id": "file_1", "upload": {"headers": {}, "parts": parts}})

    server = serve(answer)
    assert do(server, lambda client: client.files.upload(bytes(21 * MB)))["id"] == "file_1"
    puts = sorted(one.path for one in server.seen if one.method == "PUT")
    assert puts == ["/up1/1", "/up1/2", "/up1/3", "/up1/4", "/up1/5", "/up2/5", "/up2/6"]


def test_an_upload_gets_as_long_as_the_api_gives_it_on_a_slow_line(
    serve: Serve, do: Do, monkeypatch: pytest.MonkeyPatch
) -> None:
    limits: List[float] = []

    class Watched(Clock):
        def __init__(self, seconds: float) -> None:
            limits.append(seconds)
            super().__init__(seconds)

    monkeypatch.setattr("novitora._runners.Clock", Watched)
    server = serve(lambda _, reply, count: reply.json(201, {"id": "file_1"}))
    do(server, lambda client: client.files.upload(bytes(16 * MB)))
    # The API ends a body that brings less than 16 KB a second, and is patient for 30 seconds more.
    assert limits[0] > 16 * MB / (16 * 1024) + 30


def upload_all(client: Any, files: List[File]) -> Any:
    if isinstance(client, Novitora):
        with ThreadPoolExecutor(len(files)) as pool:
            return list(pool.map(client.files.upload, files))

    async def work() -> Any:
        return await asyncio.gather(*[client.files.upload(file) for file in files])

    return work()


def test_several_runs_share_the_four_places_and_a_small_upload_need_not_wait_for_the_end_of_a_big_one(
    serve: Serve, do: Do
) -> None:
    lock = threading.Lock()
    now, most, told, missing = [0], [0], [0], [6]
    sending, waiting = threading.Event(), threading.Event()

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.method == "PUT":
            is_first = not sending.is_set()
            with lock:
                now[0] += 1
                most[0] = max(most[0], now[0])
                missing[0] -= request.path.startswith("/small/")
                if most[0] == 4:
                    sending.set()
            if is_first:
                waiting.wait(10)
            if missing[0]:
                REAL_SLEEP(0.5 if is_first else 0.25)  # a busy machine needs a while until they stand in the line too
            with lock:
                now[0] -= 1
            return reply.send(200)
        if request.path != "/v1/files/start-upload":
            return reply.json(200, {"id": "file_1"})
        name = json.loads(request.body)["name"]
        if name == "small":
            sending.wait(10)
        numbers = range(80 if name == "big" else 2)
        parts = [
            {"number": i, "offset": i, "size": 1, "url": f"{server.url}/{name}/{i}", "received": False} for i in numbers
        ]
        reply.json(200, {"id": "file_1", "upload": {"headers": {}, "parts": parts}})
        with lock:
            told[0] += name == "small"
            if told[0] == 3:
                waiting.set()

    server = serve(answer)
    data = bytes(21 * MB)
    do(server, lambda client: upload_all(client, [File(data, name) for name in ("big", "small", "small", "small")]))
    assert most[0] == 4
    order = [one.path.split("/")[1] for one in server.seen if one.method == "PUT"]
    assert len(order) == 86
    assert max(place for place, name in enumerate(order) if name == "small") < 60


def test_a_thread_whose_time_is_over_while_it_waits_gives_nobody_a_place() -> None:
    gate, go = Gate(), threading.Event()
    inside: List[int] = []

    def work(number: int) -> None:
        with gate.place():
            inside.append(number)
            go.wait(5)

    threads = [threading.Thread(target=work, args=(number,)) for number in range(5)]
    for thread in threads:
        thread.start()
    while len(gate.waiting) + len(inside) < 5:
        REAL_SLEEP(0.001)
    with pytest.raises(NovitoraError), gate.place(Total(0.05)):
        raise AssertionError
    REAL_SLEEP(0.05)
    assert len(inside) == 4  # the fifth still waits
    go.set()
    for thread in threads:
        thread.join(5)
    assert sorted(inside) == [0, 1, 2, 3, 4] and not gate.inside


def test_a_thread_that_gives_its_place_back_stands_behind_those_who_wait() -> None:
    gate = Gate()
    order: List[str] = []

    def pass_through(name: str) -> None:
        with gate.place():
            order.append(name)

    with gate.place(), gate.place(), gate.place(), ExitStack() as fourth:
        fourth.enter_context(gate.place())
        small = threading.Thread(target=pass_through, args=["small"])
        small.start()
        while not gate.waiting:
            REAL_SLEEP(0.001)
        fourth.close()
        pass_through("big")
        small.join()
    assert order == ["small", "big"]


CONTENT = bytes(i % 251 for i in range(300_000))
TAG = '"0123"'


def result(url: str) -> Dict[str, Any]:
    return job("succeeded", output_count=1, outputs=[{"name": "r.pdf", "label": None}], download_url=f"{url}/d/r.pdf")


def test_a_broken_download_goes_on_where_it_stopped_as_often_as_it_takes(serve: Serve, do: Do, tmp_path: Path) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        start = int(re.sub(r"\D", "", request.headers.get("range", "0")))
        rest = CONTENT[start:]
        headers = {"etag": TAG, "content-length": str(len(rest))}
        if start:
            headers["content-range"] = f"bytes {start}-{len(CONTENT) - 1}/{len(CONTENT)}"
        reply.send(206 if start else 200, rest[:70_000], headers)
        if len(rest) > 70_000:
            reply.hang_up()

    server = serve(answer)
    path = do(server, lambda client: save(client.download(result(server.url)), tmp_path))
    assert path == tmp_path / "r.pdf"
    assert path.read_bytes() == CONTENT
    assert len(server.seen) == 5
    assert server.seen[1].headers["if-range"] == TAG


def rest_of(request: Seen, reply: Reply, total: object, most: int = 100_000) -> None:
    """The rest that was asked for, or its beginning. That ends as if it were all: only ``total`` tells."""
    start = int(re.sub(r"\D", "", request.headers["range"]))
    part = CONTENT[start : start + most]
    reply.send(206, part, {"etag": TAG, "content-range": f"bytes {start}-{start + len(part) - 1}/{total}"})


def test_a_broken_download_knows_from_the_rest_how_long_the_file_is_when_the_server_sends_less_than_asked_for(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if count > 1:
            return rest_of(request, reply, len(CONTENT))
        reply.send(200, b"%x\r\n%s\r\n" % (1000, CONTENT[:1000]), {**MARK, "transfer-encoding": "chunked"})
        reply.hang_up()

    server = serve(answer)
    done = job("succeeded", output_count=2, download_url=f"{server.url}/d/r.zip")
    path = do(server, lambda client: save(client.download(done), tmp_path / "r.zip"))
    assert path.read_bytes() == CONTENT
    assert [one.headers.get("range") for one in server.seen] == [None, *(f"bytes={n}-" for n in (1000, 101000, 201000))]


def test_a_result_may_take_longer_than_a_request(serve: Serve, do: Do) -> None:
    def answer(_: Seen, reply: Reply, count: int) -> None:
        reply.send(200, CONTENT[:100_000], {"etag": TAG, "content-length": str(len(CONTENT))})
        for start in (100_000, 200_000):
            REAL_SLEEP(0.7)
            reply.handler.wfile.write(CONTENT[start : start + 100_000])
            reply.handler.wfile.flush()

    server = serve(answer)

    def read(client: Any) -> Any:
        if isinstance(client, Novitora):
            return client.download(result(server.url), timeout=0.5).bytes()

        async def later() -> bytes:
            download = await client.download(result(server.url), timeout=0.5)
            return await download.bytes()

        return later()

    assert do(server, read) == CONTENT
    assert len(server.seen) == 1


def test_a_body_that_goes_out_too_slowly_is_given_up() -> None:
    chunks = iter(Stream(Body([b"one", b"two"]), Clock(0.05)))
    assert next(chunks) == b"one"
    REAL_SLEEP(0.1)
    with pytest.raises(Late):
        next(chunks)


@pytest.mark.parametrize(("options", "little", "times"), [({}, 0, 3), ({}, 1000, 3), ({"retries": False}, 0, 1)])
def test_a_download_that_breaks_for_good_is_tried_three_times_in_all_also_when_each_of_them_brings_a_little(
    serve: Serve,
    do: Do,
    tmp_path: Path,
    options: Dict[str, Any],
    little: int,
    times: int,
) -> None:
    def answer(_: Seen, reply: Reply, count: int) -> None:
        if count == 1:
            reply.send(200, CONTENT[:70_000], {"etag": TAG, "content-length": str(len(CONTENT))})
        elif little:
            start = 70_000 + (count - 2) * little
            place = f"bytes {start}-{len(CONTENT) - 1}/{len(CONTENT)}"
            headers = {"etag": TAG, "content-length": "", "content-range": place}
            reply.send(206, CONTENT[start : start + little], headers)
        reply.hang_up()

    server = serve(answer)
    with pytest.raises(APIConnectionError):
        do(server, lambda client: save(client.download(result(server.url)), tmp_path), **options)
    assert len(server.seen) == times
    assert list(tmp_path.iterdir()) == []


def test_a_download_that_breaks_early_is_asked_for_three_times_in_all_the_tries_before_its_first_byte_included(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    def answer(_: Seen, reply: Reply, count: int) -> None:
        if count != 2:
            return reply.json(503, failure("temporarily_unavailable", retryable=True))
        reply.send(200, CONTENT[:1000], {"etag": TAG, "content-length": str(len(CONTENT))})
        reply.hang_up()

    server = serve(answer)
    with pytest.raises(ServerError):
        do(server, lambda client: save(client.download(result(server.url)), tmp_path))
    assert len(server.seen) == 3


@pytest.mark.parametrize("status", [200, 206])
def test_a_file_that_changed_in_the_middle_is_an_error_and_leaves_nothing(
    serve: Serve, do: Do, tmp_path: Path, status: int
) -> None:
    def answer(_: Seen, reply: Reply, count: int) -> None:
        if count == 1:
            reply.send(200, CONTENT[:1000], {"etag": '"1"', "content-length": str(len(CONTENT))})
            reply.hang_up()
        elif status == 200:
            reply.send(200, CONTENT, {"etag": '"2"'})
        else:
            place = f"bytes 1000-{len(CONTENT) - 1}/{len(CONTENT)}"
            reply.send(206, CONTENT[1000:], {"etag": '"2"', "content-range": place})

    server = serve(answer)
    with pytest.raises(NovitoraError, match="changed"):
        do(server, lambda client: save(client.download(result(server.url)), tmp_path / "x.pdf"))
    assert list(tmp_path.iterdir()) == []


MARK = {"etag": TAG, "content-length": ""}


def another_part(_: Seen, reply: Reply) -> None:
    reply.send(206, CONTENT[500:], {**MARK, "content-range": "bytes 500-299999/300000"})


def a_part_of_nobody_knows_how_much(request: Seen, reply: Reply) -> None:
    rest_of(request, reply, "*")


def less_than_before(_: Seen, reply: Reply) -> None:
    reply.send(200, CONTENT[:500], MARK)


@pytest.mark.parametrize(
    ("headers", "then", "message", "times"),
    [
        ({**MARK, "etag": ""}, None, "broke off", 1),
        ({**MARK, "etag": f"W/{TAG}"}, None, "broke off", 1),
        ({**MARK, "content-encoding": "gzip"}, None, "broke off", 1),
        (MARK, another_part, "another part", 2),
        (MARK, a_part_of_nobody_knows_how_much, "how much of the file is missing", 2),
        (MARK, less_than_before, "broke off", 3),
    ],
    ids=[
        "another file: nothing says which",
        "one that is much the same",
        "packed bytes",
        "another part",
        "a part of nobody knows how much",
        "less than before",
    ],
)
def test_a_download_that_broke_off_never_goes_on_with(
    serve: Serve,
    do: Do,
    tmp_path: Path,
    headers: Dict[str, str],
    then: Optional[Callable[[Seen, Reply], None]],
    message: str,
    times: int,
) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if count > 1 and then:
            then(request, reply)
        else:
            body = gzip.compress(CONTENT) if "content-encoding" in headers else CONTENT[:1000]
            chunk = b"%x\r\n%s\r\n" % (len(body), body)  # and the empty one that would end it is missing
            reply.send(200, chunk, {**headers, "transfer-encoding": "chunked"})
        reply.hang_up()

    server = serve(answer)
    done = job("succeeded", output_count=2, download_url=f"{server.url}/d/r.zip")
    with pytest.raises(NovitoraError, match=message):
        do(server, lambda client: save(client.download(done), tmp_path))
    assert len(server.seen) == times
    assert list(tmp_path.iterdir()) == []


def test_a_path_that_ends_with_a_slash_is_a_folder_and_missing_folders_are_made(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    server = serve(lambda _, reply, count: reply.send(200, CONTENT, {"etag": TAG}))

    def keep(path: Any) -> Path:
        saved: Path = do(server, lambda client: save(client.download(result(server.url)), path))
        return saved

    assert keep(f"{tmp_path}/new/results/") == tmp_path / "new" / "results" / "r.pdf"
    assert keep(tmp_path / "other" / "x.pdf") == tmp_path / "other" / "x.pdf"
    assert (tmp_path / "new" / "results" / "r.pdf").read_bytes() == CONTENT
    # A file stands where the folder should be: an error, and the file stays as it is.
    (tmp_path / "taken").write_text("mine")
    with pytest.raises(OSError):
        keep(f"{tmp_path}/taken/")
    assert (tmp_path / "taken").read_text() == "mine"
    # And a folder where the file should be.
    (tmp_path / "all" / "r.pdf").mkdir(parents=True)
    with pytest.raises(NovitoraError, match="is not a file"):
        keep(tmp_path / "all")
    assert len(list((tmp_path / "all").iterdir())) == 1


def another_length(reply: Reply) -> None:
    reply.send(200, b"x" * 60)


def too_little(reply: Reply) -> None:
    reply.send(200, b"x" * 60, {"content-length": "", "connection": "close"})
    reply.hang_up()


def test_a_download_that_fails_names_its_job_or_batch_so_nobody_pays_for_the_work_again(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.path == "/v1/jobs/job_1":
            reply.json(200, several)
        elif request.path == "/gone":
            reply.json(410, failure("link_expired"))
        elif request.path.startswith("/v1/"):
            reply.json(500, failure("internal_error"))
        else:
            reply.send(200, b"x", {"content-length": "1000"})
            reply.hang_up()

    server = serve(answer)
    several = job("succeeded", output_count=2, download_url=f"{server.url}/hidden")
    done = batch("finished", download_url=f"{server.url}/hidden")
    gone = {**several, "download_url": f"{server.url}/gone"}
    sources: List[Any] = [several, gone, done, "job_1", "job_unread", "batch_unread"]
    for source in sources:
        with pytest.raises(NovitoraError) as caught:
            do(server, lambda client, source=source: save(client.download(source), tmp_path / "a.zip"))
        id = source if isinstance(source, str) else source["id"]
        named = caught.value.batch if id.startswith("batch") else caught.value.job
        assert named is not None
        assert named["id"] == id
        assert "hidden" not in str(caught.value)
    with pytest.raises(NovitoraError) as caught:
        do(server, lambda client: client.wait("job_unread", max_wait=1))
    assert caught.value.job is not None
    assert caught.value.job["id"] == "job_unread"


def test_goes_on_with_a_job_of_which_only_the_id_is_known_as_an_error_may_name_it(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.path == "/d":
            reply.send(200, b"pdf")
        elif request.path == "/v1/jobs/job_1":
            reply.json(200, job("succeeded", output_count=1, download_url=f"{server.url}/d"))
        else:
            reply.json(500, failure("internal_error"))

    server = serve(answer)
    unread: Any = {"id": "job_1"}
    do(server, lambda client: save(client.download(unread), tmp_path / "a.pdf"))
    assert [file.name for file in tmp_path.iterdir()] == ["a.pdf"]
    assert do(server, lambda client: client.wait(unread, max_wait=0))["status"] == "succeeded"
    other: Any = {"id": "batch_1"}
    for max_wait in (0, 0.001):
        with pytest.raises(APIError):
            do(server, lambda client, max_wait=max_wait: client.batches.wait(other, max_wait=max_wait))
    assert not has_ended(unread)
    with pytest.raises(APIError) as caught:
        do(server, lambda client: client.wait("job_2\n", max_wait=0))
    assert caught.value.job == {"id": "job_2\n"}


def test_an_answer_without_a_body_is_not_saved_as_an_empty_result(serve: Serve, do: Do, tmp_path: Path) -> None:
    server = serve(lambda _, reply, count: reply.send(204, headers={"content-length": ""}))
    several = job("succeeded", output_count=2)
    with pytest.raises(NovitoraError, match="not the result"):
        do(server, lambda client: save(client.download(several), tmp_path / "a.zip"))
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("headers", "message"),
    [
        ({"etag": TAG, "content-range": "bytes 0-999/300000"}, None),
        ({"content-range": "bytes 0-999/300000"}, "broke off"),
        ({"etag": TAG}, "another part"),
        ({"etag": TAG, "content-range": "bytes 0-999/*"}, "how much"),
    ],
)
def test_a_part_that_nobody_asked_for_is_never_the_whole_result(
    serve: Serve, do: Do, tmp_path: Path, headers: Dict[str, str], message: Optional[str]
) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        start = int(re.sub(r"\D", "", request.headers.get("range", "0")))
        if start:
            reply.send(206, CONTENT[start:], {"etag": TAG, "content-range": f"bytes {start}-299999/300000"})
        else:
            reply.send(206, CONTENT[:1000], headers)

    server = serve(answer)
    if message is None:
        do(server, lambda client: save(client.download(result(server.url)), tmp_path / "r.pdf"))
        assert (tmp_path / "r.pdf").read_bytes() == CONTENT
        return
    with pytest.raises(NovitoraError, match=message):
        do(server, lambda client: save(client.download(result(server.url)), tmp_path / "r.pdf"))
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("coding", "body", "is_whole"),
    [
        ("gzip", gzip.compress(CONTENT, mtime=0), True),
        ("identity, gzip", gzip.compress(CONTENT, mtime=0), True),
        ("compress", CONTENT, False),
        ("identity gzip", gzip.compress(CONTENT, mtime=0), False),
    ],
)
def test_what_something_on_the_way_packed_is_unpacked_or_an_error(
    serve: Serve, do: Do, tmp_path: Path, coding: str, body: bytes, is_whole: bool
) -> None:
    server = serve(lambda _, reply, count: reply.send(200, body, {"content-encoding": coding}))
    if is_whole:
        do(server, lambda client: save(client.download(result(server.url)), tmp_path / "r.pdf"))
        assert (tmp_path / "r.pdf").read_bytes() == CONTENT
        return
    with pytest.raises(NovitoraError):
        do(server, lambda client: save(client.download(result(server.url)), tmp_path / "r.pdf"))
    assert list(tmp_path.iterdir()) == []


def test_the_rest_of_a_file_is_not_taken_when_it_came_packed_in_a_way_that_nobody_can_unpack(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        if "range" in request.headers:
            rest = {"etag": TAG, "content-range": "bytes 1000-299999/300000", "content-encoding": "compress"}
            reply.send(206, CONTENT[1000:], rest)
        else:
            reply.send(206, CONTENT[:1000], {"etag": TAG, "content-range": "bytes 0-999/300000"})

    server = serve(answer)
    with pytest.raises(NovitoraError):
        do(server, lambda client: save(client.download(result(server.url)), tmp_path / "r.pdf"))
    assert list(tmp_path.iterdir()) == []


def zip_of(inside: bytes, is_big: bool = False) -> bytes:
    """A ZIP of one file that is not packed. A big one (ZIP64) has two more records before its last."""
    head, entry = b"PK\x03\x04".ljust(30, b"\0"), b"PK\x01\x02".ljust(46, b"\0")
    place = 0xFFFFFFFF if is_big else len(head + inside)
    before = len(head + inside + entry)
    big = bytes(56) + struct.pack("<4s4xQ4x", b"PK\x06\x07", before) if is_big else b""
    return head + inside + entry + big + struct.pack("<4s8xIIxx", b"PK\x05\x06", len(entry), place)


@pytest.mark.parametrize("is_named", [False, True])
def test_a_zip_is_whole_only_when_its_last_record_is_there_whatever_size_is_named(
    serve: Serve, do: Do, tmp_path: Path, is_named: bool
) -> None:
    inner = zip_of(CONTENT[:1000])
    whole = zip_of(inner)
    now: Dict[str, Any] = {}

    def answer(request: Seen, reply: Reply, count: int) -> None:
        content, mark = now["zip"], {"etag": now["mark"]}
        if place := re.search(r"\d+", request.headers.get("range", "")):
            start = int(place[0])
            reply.send(
                206, content[start:], {**mark, "content-range": f"bytes {start}-{len(content) - 1}/{len(content)}"}
            )
        else:
            # The end of the connection is the end of the answer, as with old proxies: nothing says that it was cut.
            size = str(now["sent"]) if is_named else ""  # of what is left, by whoever cut it
            headers = {"content-type": "application/zip", "content-length": size, "connection": "close", **mark}
            reply.send(200, content[: now["sent"]], headers)
            reply.hang_up()

    server = serve(answer)
    done = job("succeeded", output_count=2, outputs=[], download_url=f"{server.url}/d")
    for one in (whole, zip_of(inner, True)):
        now.update(zip=one, sent=len(one), mark="")
        do(server, lambda client: save(client.download(done), tmp_path / "a.zip"))
        assert (tmp_path / "a.zip").read_bytes() == one
    assert len(server.seen) == 2
    # The second place is the end of a ZIP inside, which looks like an end.
    big = zip_of(zip_of(inner, True))
    for one, place in ((whole, 500), (whole, 30 + len(inner)), (whole, len(whole) - 1), (big, len(big) - 68)):
        now.update(zip=one, sent=place, mark=TAG)
        do(server, lambda client: save(client.download(done), tmp_path / "a.zip"))
        assert (tmp_path / "a.zip").read_bytes() == one
        now.update(mark="")
        with pytest.raises(APIConnectionError, match="broke off"):
            do(server, lambda client: save(client.download(done), tmp_path / "half.zip"))
    assert [one.name for one in tmp_path.iterdir()] == ["a.zip"]


def test_a_zip_that_came_packed_has_to_be_whole_too(serve: Serve, do: Do, tmp_path: Path) -> None:
    whole = zip_of(CONTENT)

    def answer(request: Seen, reply: Reply, count: int) -> None:
        body = gzip.compress(whole if request.path == "/whole" else whole[:500])
        reply.send(200, body, {"content-type": "application/zip", "content-encoding": "gzip"})

    server = serve(answer)
    done = job("succeeded", output_count=2, outputs=[], download_url=f"{server.url}/whole")
    do(server, lambda client: save(client.download(done), tmp_path / "a.zip"))
    assert (tmp_path / "a.zip").read_bytes() == whole
    done["download_url"] = f"{server.url}/half"
    with pytest.raises(APIConnectionError, match="broke off"):
        do(server, lambda client: save(client.download(done), tmp_path / "half.zip"))
    assert not (tmp_path / "half.zip").exists()


@pytest.mark.parametrize(("answer", "message"), [(another_length, "not the result"), (too_little, "broke off")])
def test_bytes_that_are_not_the_result_are_not_saved(
    serve: Serve, do: Do, tmp_path: Path, answer: Callable[[Reply], None], message: str
) -> None:
    server = serve(lambda _, reply, count: answer(reply))
    done = result(server.url)
    done["outputs"][0]["size"] = 5000
    with pytest.raises(NovitoraError, match=message):
        do(server, lambda client: save(client.download(done), tmp_path / "a.pdf"))
    assert list(tmp_path.iterdir()) == []
    assert len(server.seen) == 1


def test_a_result_that_never_ends_is_given_up(serve: Serve) -> None:
    hung_up = threading.Event()

    def answer(_: Seen, reply: Reply, count: int) -> None:
        reply.send(200, b"x" * 6000, {"content-length": "", "connection": "close"})
        reply.handler.connection.recv(1)  # until the other side hangs up
        hung_up.set()

    server = serve(answer)
    done = result(server.url)
    done["outputs"][0]["size"] = 5000
    with Novitora(api_key="nvt_live_eu_x", base_url=server.url) as client:
        download = client.download(done)
        with pytest.raises(NovitoraError, match="more than its 5000 bytes"):
            download.bytes()
        assert hung_up.wait(5)


@pytest.mark.parametrize("place", [1, 2])
def test_a_web_page_is_not_saved_as_a_zip(serve: Serve, do: Do, tmp_path: Path, place: int) -> None:
    def answer(_: Seen, reply: Reply, count: int) -> None:
        if count == place:
            page = b"<html>Archives are blocked here</html>"
            return reply.send(200, page, {"content-type": "Text/HTML; charset=utf-8"})
        reply.send(200, b"", {"content-length": "", "transfer-encoding": "chunked"})
        reply.hang_up()  # before the first byte

    server = serve(answer)
    done = job("succeeded", output_count=2, download_url=f"{server.url}/d/a.zip")
    with pytest.raises(NovitoraError, match="web page"):
        do(server, lambda client: save(client.download(done), tmp_path))
    assert list(tmp_path.iterdir()) == []


def test_a_zip_of_several_files_is_not_saved_under_the_name_of_a_single_one(
    serve: Serve, do: Do, tmp_path: Path
) -> None:
    def answer(request: Seen, reply: Reply, count: int) -> None:
        named = {"content-disposition": 'attachment; filename="book.zip"'} if request.path == "/d" else {}
        reply.send(200, zip_of(CONTENT), {"content-type": "application/zip", **named})

    server = serve(answer)
    several = job("succeeded", output_count=2, download_url=f"{server.url}/d")
    with pytest.raises(NovitoraError, match="several files"):
        do(server, lambda client: save(client.download(several), tmp_path / "cover.jpg"))
    assert list(tmp_path.iterdir()) == []
    do(server, lambda client: save(client.download(several), tmp_path / "all.ZIP"))
    do(server, lambda client: save(client.download(several), tmp_path))
    do(server, lambda client: save(client.download({**several, "download_url": f"{server.url}/unnamed"}), tmp_path))
    # A single file may have any name, also when it is a ZIP itself.
    do(server, lambda client: save(client.download(result(server.url)), tmp_path / "book.cbz"))
    assert sorted(path.name for path in tmp_path.iterdir()) == ["all.ZIP", "book.cbz", "book.zip", "result.zip"]


def test_saves_under_a_name_as_long_as_a_disk_allows(serve: Serve, do: Do, tmp_path: Path) -> None:
    server = serve(lambda _, reply, count: reply.send(200, b"pdf"))
    path = tmp_path / f"{'ж' * 125}.pdf"
    assert do(server, lambda client: save(client.download(result(server.url)), path)) == path
    assert list(tmp_path.iterdir()) == [path]


def test_without_a_link_the_result_comes_through_the_api_with_the_key(serve: Serve) -> None:
    names: List[str] = ["attachment; filename*=UTF-8''..%2F..%2Fb%C3%A4.pdf", 'attachment; filename=".."']
    server = serve(lambda _, reply, count: reply.send(200, b"bytes", {"content-disposition": names[count - 1]}))
    client = Novitora(api_key="nvt_live_eu_x", base_url=server.url)
    download = client.download(job("succeeded", output_count=1))
    assert (download.name, download.size, download.text()) == ("bä.pdf", 5, "bytes")
    assert client.download(job("succeeded", output_count=1)).name == "result"
    assert server.seen[0].path == "/v1/jobs/job_1/content"
    assert server.seen[0].headers["authorization"] == "Bearer nvt_live_eu_x"
