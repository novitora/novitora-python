# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""End-to-end SHA-256 checksum checks for uploads and downloads."""

from __future__ import annotations

import base64
import gzip
import hashlib
import inspect
import io
from pathlib import Path
from typing import Any, Dict, List

import pytest
from conftest import Do, Reply, Seen, Serve, failure, job

from novitora import (
    ConflictError,
    File,
    NovitoraError,
    from_path,
    from_stream,
    save,
)

MB = 1024 * 1024
pytestmark = pytest.mark.usefixtures("pauses")


def b64_sha256(data: bytes) -> str:
    return f"sha-256=:{base64.b64encode(hashlib.sha256(data).digest()).decode('ascii')}:"


def hex_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def parts_digest(parts: List[bytes]) -> str:
    return hashlib.sha256(b"".join(hashlib.sha256(part).digest() for part in parts)).hexdigest()


def test_part_put_sends_content_digest_and_retries_retryable_409(serve: Serve, do: Do) -> None:
    data = b"a" * (11 * MB) + b"b" * (11 * MB)
    part_bodies = [data[: 11 * MB], data[11 * MB :]]
    put_calls: List[Seen] = []
    part1_tries = 0

    def answer(request: Seen, reply: Reply, count: int) -> None:
        nonlocal part1_tries
        own = f"http://{request.headers['host']}"
        if request.path == "/v1/files/start-upload":
            parts = [
                {"number": 1, "url": f"{own}/put/1", "offset": 0, "size": 11 * MB, "received": False},
                {"number": 2, "url": f"{own}/put/2", "offset": 11 * MB, "size": 11 * MB, "received": False},
            ]
            reply.json(201, {"id": "file_1", "status": "uploading", "upload": {"headers": {}, "parts": parts}})
        elif request.path == "/put/1":
            put_calls.append(request)
            part1_tries += 1
            assert request.headers["content-digest"] == b64_sha256(part_bodies[0])
            if part1_tries == 1:
                reply.json(409, failure("file_not_uploaded", retryable=True))
            else:
                reply.send(200)
        elif request.path == "/put/2":
            put_calls.append(request)
            assert request.headers["content-digest"] == b64_sha256(part_bodies[1])
            reply.send(200)
        elif request.path == "/v1/files/file_1":
            reply.json(
                200,
                {
                    "id": "file_1",
                    "name": "big.bin",
                    "size": len(data),
                    "status": "ready",
                    "sha256": None,
                    "sha256_parts": parts_digest(part_bodies),
                },
            )

    server = serve(answer)
    uploaded = do(server, lambda client: client.files.upload(File(data, "big.bin")))
    assert uploaded["id"] == "file_1"
    assert len(put_calls) == 3


def test_non_retryable_409_is_not_retried(serve: Serve, do: Do) -> None:
    data = b"x" * (21 * MB)
    puts = 0

    def answer(request: Seen, reply: Reply, count: int) -> None:
        nonlocal puts
        own = f"http://{request.headers['host']}"
        if request.path == "/v1/files/start-upload":
            parts = [{"number": 1, "url": f"{own}/put/1", "offset": 0, "size": len(data), "received": False}]
            reply.json(201, {"id": "file_1", "status": "uploading", "upload": {"headers": {}, "parts": parts}})
        elif request.path == "/put/1":
            puts += 1
            reply.json(409, failure("file_in_use", retryable=False))

    server = serve(answer)
    with pytest.raises(ConflictError):
        do(server, lambda client: client.files.upload(File(data, "big.bin")))
    assert puts == 1


def test_swapped_parts_reupload_with_fresh_key_before_starting_job(serve: Serve, do: Do) -> None:
    data = b"1" * (11 * MB) + b"2" * (11 * MB)
    part_bodies = [data[: 11 * MB], data[11 * MB :]]
    start_keys: List[str] = []
    starts = 0

    def answer(request: Seen, reply: Reply, count: int) -> None:
        nonlocal starts
        own = f"http://{request.headers['host']}"
        if request.path == "/v1/files/start-upload":
            starts += 1
            start_keys.append(request.headers["idempotency-key"])
            fid = f"file_{starts}"
            parts = [
                {"number": 1, "url": f"{own}/put/{fid}/1", "offset": 0, "size": 11 * MB, "received": False},
                {"number": 2, "url": f"{own}/put/{fid}/2", "offset": 11 * MB, "size": 11 * MB, "received": False},
            ]
            reply.json(201, {"id": fid, "status": "uploading", "upload": {"headers": {}, "parts": parts}})
        elif request.path.startswith("/put/"):
            reply.send(200)
        elif request.path == "/v1/files/file_1":
            # First upload had parts swapped
            reply.json(
                200,
                {
                    "id": "file_1",
                    "status": "ready",
                    "size": len(data),
                    "sha256": None,
                    "sha256_parts": parts_digest([part_bodies[1], part_bodies[0]]),
                },
            )
        elif request.path == "/v1/files/file_2":
            reply.json(
                200,
                {
                    "id": "file_2",
                    "status": "ready",
                    "size": len(data),
                    "sha256": None,
                    "sha256_parts": parts_digest(part_bodies),
                },
            )
        elif request.path.startswith("/v1/tools/convert"):
            reply.json(201, job("succeeded"))
        else:
            reply.send(500, f"unexpected {request.path}".encode())

    server = serve(answer)
    done = do(server, lambda client: client.run("convert", {"file": File(data, "film.mov"), "to": "mp4"}))
    assert done["status"] == "succeeded"
    assert starts == 2
    assert start_keys[0] != start_keys[1]
    tool_calls = [r for r in server.seen if r.path.startswith("/v1/tools/convert")]
    assert len(tool_calls) == 1
    assert b'"file_2"' in tool_calls[0].body


def test_small_upload_checksum_mismatch_reuploads_and_fails_after_three_tries(serve: Serve, do: Do) -> None:
    data = b"hello checksum"
    keys: List[str] = []

    def answer(request: Seen, reply: Reply, count: int) -> None:
        if request.path == "/v1/files":
            keys.append(request.headers["idempotency-key"])
            bad = "0" * 64
            good = hex_sha256(data)
            reply.json(201, {"id": f"file_{len(keys)}", "status": "ready", "sha256": bad if len(keys) == 1 else good})

    server = serve(answer)
    uploaded = do(server, lambda client: client.files.upload(File(data, "a.txt")))
    assert uploaded["id"] == "file_2"
    assert len(keys) == 2 and keys[0] != keys[1]

    # Fails after 3 mismatched attempts and tells LastCalls "damaged"
    always_bad = serve(
        lambda request, reply, count: (
            reply.json(201, {"id": f"file_{count}", "status": "ready", "sha256": "0" * 64})
            if request.path == "/v1/files"
            else reply.json(200, {"data": []})
        )
    )
    with pytest.raises(NovitoraError, match="checksum"):
        do(always_bad, lambda client: client.files.upload(File(data, "a.txt")))
    assert len(always_bad.seen) == 3

    # retries=False stops after 1 attempt
    no_retry = serve(
        lambda request, reply, count: reply.json(201, {"id": "file_1", "status": "ready", "sha256": "0" * 64})
    )
    with pytest.raises(NovitoraError, match="checksum"):
        do(no_retry, lambda client: client.files.upload(File(data, "a.txt"), retries=False))
    assert len(no_retry.seen) == 1


def test_stream_upload_sends_content_digest_and_checks_sha256_parts(serve: Serve, do: Do) -> None:
    part_size = 8 * MB
    data = b"p" * part_size + b"q" * part_size + b"r" * (5 * MB)
    part_bodies = [data[:part_size], data[part_size : 2 * part_size], data[2 * part_size :]]
    tries: Dict[str, int] = {}

    def make_server(corrupt_final: bool) -> Any:
        def answer(request: Seen, reply: Reply, count: int) -> None:
            own = f"http://{request.headers['host']}"
            if request.path == "/v1/files/start-upload":
                parts = [
                    {"number": 1, "url": f"{own}/p/1", "offset": 0, "size": part_size, "received": False},
                    {"number": 2, "url": f"{own}/p/2", "offset": part_size, "size": part_size, "received": False},
                    {"number": 3, "url": f"{own}/p/3", "offset": 2 * part_size, "size": 5 * MB, "received": False},
                ]
                reply.json(201, {"id": "file_s", "status": "uploading", "upload": {"headers": {}, "parts": parts}})
            elif request.path.startswith("/p/"):
                idx = int(request.path.rsplit("/", 1)[1]) - 1
                assert request.headers["content-digest"] == b64_sha256(part_bodies[idx])
                tries[request.path] = tries.get(request.path, 0) + 1
                if request.path == "/p/2" and tries[request.path] == 1:
                    reply.json(409, failure("file_not_uploaded", retryable=True))
                else:
                    reply.send(200)
            elif request.path == "/v1/files/file_s":
                expected = parts_digest(
                    [part_bodies[1], part_bodies[0], part_bodies[2]] if corrupt_final else part_bodies
                )
                reply.json(
                    200,
                    {
                        "id": "file_s",
                        "status": "ready",
                        "size": len(data),
                        "sha256": None,
                        "sha256_parts": expected,
                    },
                )

        return serve(answer)

    good_server = make_server(corrupt_final=False)
    uploaded = do(
        good_server,
        lambda client: client.files.upload(from_stream(io.BytesIO(data), name="film.mov", size=len(data))),
    )
    assert uploaded["id"] == "file_s"
    assert tries["/p/2"] == 2

    bad_server = make_server(corrupt_final=True)
    with pytest.raises(NovitoraError, match="Make a new stream"):
        do(
            bad_server,
            lambda client: client.files.upload(from_stream(io.BytesIO(data), name="film.mov", size=len(data))),
        )


def test_replayed_stream_upload_still_verifies_sha256_parts(serve: Serve, do: Do) -> None:
    part_size = 8 * MB
    data = b"a" * part_size + b"b" * part_size + b"c" * (5 * MB)
    part_bodies = [data[:part_size], data[part_size : 2 * part_size], data[2 * part_size :]]
    good_parts = parts_digest(part_bodies)
    bad_parts = parts_digest([part_bodies[1], part_bodies[0], part_bodies[2]])
    started_jobs = 0

    def make_replay(sha_parts: str) -> Any:
        def answer(request: Seen, reply: Reply, count: int) -> None:
            nonlocal started_jobs
            if request.path == "/v1/files/start-upload":
                reply.json(
                    200,
                    {
                        "id": "file_replayed",
                        "status": "ready",
                        "size": len(data),
                        "sha256": None,
                        "sha256_parts": sha_parts,
                        "upload": None,
                    },
                )
            elif request.path.startswith("/v1/tools/convert"):
                started_jobs += 1
                reply.json(201, job("succeeded"))

        return serve(answer)

    bad_server = make_replay(bad_parts)
    with pytest.raises(NovitoraError, match="new idempotency_key"):
        do(
            bad_server,
            lambda client: client.run(
                "convert",
                {"file": from_stream(io.BytesIO(data), name="film.mov", size=len(data)), "to": "mp4"},
                idempotency_key="same-key",
            ),
        )
    assert started_jobs == 0

    good_server = make_replay(good_parts)
    done = do(
        good_server,
        lambda client: client.run(
            "convert",
            {"file": from_stream(io.BytesIO(data), name="film.mov", size=len(data)), "to": "mp4"},
            idempotency_key="same-key",
        ),
    )
    assert done["status"] == "succeeded"
    assert started_jobs == 1


def test_download_save_restarts_from_byte_zero_on_wrong_byte(serve: Serve, do: Do, tmp_path: Path) -> None:
    good = bytes(range(256)) * 1200  # 307,200 bytes
    damaged = bytearray(good)
    damaged[150_000] ^= 1
    calls = 0

    def answer(request: Seen, reply: Reply, count: int) -> None:
        nonlocal calls
        calls += 1
        body = bytes(damaged) if calls == 1 else good
        reply.send(
            200,
            body,
            {
                "content-type": "application/pdf",
                "etag": '"v1"',
                "repr-digest": f"sha-512=:ignored:, {b64_sha256(good)}",
            },
        )

    server = serve(answer)
    done = job(
        "succeeded",
        output_count=1,
        outputs=[
            {"id": "file_out", "name": "invoice.pdf", "label": None, "size": len(good), "sha256": hex_sha256(good)}
        ],
        download_url=f"{server.url}/result",
    )
    target = tmp_path / "invoice.pdf"
    saved = do(server, lambda client: save(client.download(done), target))
    assert saved == target
    assert target.read_bytes() == good
    assert calls == 2
    assert list(tmp_path.iterdir()) == [target]


def test_download_resumed_packed_damaged_is_caught_by_running_sha256(serve: Serve, do: Do, tmp_path: Path) -> None:
    good = b"0123456789abcdef" * 20_000  # 320,000 bytes
    split = 100_000
    bad_rest = bytearray(good[split:])
    bad_rest[500] ^= 1
    calls = 0

    def answer(request: Seen, reply: Reply, count: int) -> None:
        nonlocal calls
        calls += 1
        headers = {"etag": '"v1"', "repr-digest": b64_sha256(good), "content-type": "application/pdf"}
        if calls == 1:
            reply.send(200, good[:split], {**headers, "content-length": str(len(good))})
            reply.hang_up()
        elif calls == 2:
            # Resumed range comes back gzip-packed with one corrupted byte
            packed = gzip.compress(bytes(bad_rest))
            reply.send(
                206,
                packed,
                {
                    **headers,
                    "content-encoding": "gzip",
                    "content-range": f"bytes {split}-{len(good) - 1}/{len(good)}",
                },
            )
        else:
            # Restart from byte 0 has no Range header and delivers clean bytes
            assert "range" not in request.headers
            reply.send(200, good, headers)

    server = serve(answer)
    done = job(
        "succeeded",
        output_count=1,
        outputs=[{"id": "file_out", "name": "doc.pdf", "label": None, "size": len(good), "sha256": hex_sha256(good)}],
        download_url=f"{server.url}/result",
    )
    target = tmp_path / "doc.pdf"
    do(server, lambda client: save(client.download(done), target))
    assert target.read_bytes() == good
    assert calls == 3


def test_download_bytes_restarts_and_fails_cleanly_after_three_bad_tries(serve: Serve, do: Do, tmp_path: Path) -> None:
    good = b"good result bytes" * 500
    damaged = bytearray(good)
    damaged[10] ^= 1

    # bytes() restarts from byte 0 using Repr-Digest even when job output omits sha256
    calls = 0

    def flaky(request: Seen, reply: Reply, count: int) -> None:
        nonlocal calls
        calls += 1
        reply.send(200, bytes(damaged) if calls == 1 else good, {"repr-digest": b64_sha256(good)})

    server = serve(flaky)
    done = job(
        "succeeded",
        output_count=1,
        outputs=[{"id": "file_out", "name": "r.pdf", "label": None, "size": len(good)}],
        download_url=f"{server.url}/result",
    )

    def fetch_bytes(client: Any) -> Any:
        result = client.download(done)
        if inspect.isawaitable(result):

            async def read_bytes() -> bytes:
                return await (await result).bytes()

            return read_bytes()
        return result.bytes()

    got = do(server, fetch_bytes)
    assert got == good
    assert calls == 2

    # Three bad downloads fail, never create target, leave no .part file, and attach job on error
    always_bad = serve(lambda _, reply, count: reply.send(200, bytes(damaged), {"repr-digest": b64_sha256(good)}))
    bad_done = job(
        "succeeded",
        output_count=1,
        outputs=[{"id": "file_out", "name": "r.pdf", "label": None, "size": len(good), "sha256": hex_sha256(good)}],
        download_url=f"{always_bad.url}/result",
    )
    target = tmp_path / "never.pdf"
    with pytest.raises(NovitoraError, match="checksum") as caught:
        do(always_bad, lambda client: save(client.download(bad_done), target))
    assert caught.value.job == bad_done
    assert not target.exists()
    assert list(tmp_path.iterdir()) == []
    assert len(always_bad.seen) == 3


def test_download_repr_digest_conflict_and_streaming_mismatch(serve: Serve, do: Do) -> None:
    good = b"clean content" * 200
    other = b"other content" * 200
    damaged = bytearray(good)
    damaged[5] ^= 1

    # Repr-Digest disagrees with file["sha256"]
    conflict_server = serve(lambda _, reply, count: reply.send(200, other, {"repr-digest": b64_sha256(other)}))
    done = job(
        "succeeded",
        output_count=1,
        outputs=[{"id": "file_out", "name": "r.pdf", "label": None, "size": len(good), "sha256": hex_sha256(good)}],
        download_url=f"{conflict_server.url}/result",
    )
    with pytest.raises(NovitoraError, match="different checksum"):
        do(conflict_server, lambda client: client.download(done))

    # Direct streaming raises checksum error at EOF with job attached
    stream_server = serve(lambda _, reply, count: reply.send(200, bytes(damaged), {"repr-digest": b64_sha256(good)}))
    stream_done = job(
        "succeeded",
        output_count=1,
        outputs=[{"id": "file_out", "name": "r.pdf", "label": None, "size": len(good), "sha256": hex_sha256(good)}],
        download_url=f"{stream_server.url}/result",
    )

    def drain(client: Any) -> Any:
        result = client.download(stream_done)
        if inspect.isawaitable(result):

            async def read_all() -> bytes:
                got = await result
                return b"".join([chunk async for chunk in got])

            return read_all()
        return b"".join(result)

    with pytest.raises(NovitoraError, match="checksum") as caught:
        do(stream_server, drain)
    assert caught.value.job == stream_done


def test_missing_checksum_fields_fall_back_to_size(serve: Serve, do: Do, tmp_path: Path) -> None:
    content = b"legacy server response"
    server = serve(lambda _, reply, count: reply.send(200, content))
    done = job(
        "succeeded",
        output_count=1,
        outputs=[{"id": "file_out", "name": "r.pdf", "label": None, "size": len(content), "sha256": None}],
        download_url=f"{server.url}/result",
    )
    target = tmp_path / "r.pdf"
    do(server, lambda client: save(client.download(done), target))
    assert target.read_bytes() == content
    # Path upload with sha256=None also succeeds without error
    up_file = tmp_path / "in.bin"
    up_file.write_bytes(b"abc")
    up_server = serve(lambda _, reply, count: reply.json(201, {"id": "file_1", "status": "ready", "sha256": None}))
    assert do(up_server, lambda client: client.files.upload(from_path(up_file)))["id"] == "file_1"
    bad_size = serve(
        lambda _, reply, count: reply.json(201, {"id": "file_1", "status": "ready", "size": 99, "sha256": None})
    )
    with pytest.raises(NovitoraError, match="checksum"):
        do(bad_size, lambda client: client.files.upload(from_path(up_file), retries=False))
