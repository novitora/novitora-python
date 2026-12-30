# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Answers, names and links that nobody expects: from something that stands between, or from a file with an odd name."""

from __future__ import annotations

import json
import os
import sys
import time
import traceback
import zlib
from contextlib import suppress
from pathlib import Path
from typing import Any, Callable, Dict, List

import pytest
from conftest import Do, Serve, failure, job

from novitora import (
    APIConnectionError,
    APITimeoutError,
    File,
    JobFailedError,
    Novitora,
    NovitoraError,
    from_path,
    from_stream,
    save,
    verify_webhook,
)

KEY = "nvt_live_eu_topsecret"
MB = 1024 * 1024

Work = Callable[[Any], Any]


def error_of(work: Callable[[], Any]) -> Any:
    try:
        work()
    except Exception as error:
        return error
    raise AssertionError("no error")


def file(name: str, **more: Any) -> Dict[str, Any]:
    return {"id": "file_1", "name": name, "size": 5, "label": None, "url": None, **more}


def test_an_answer_without_an_end_is_cut_off(serve: Serve, do: Do) -> None:
    sent: List[int] = []

    def answer(seen: Any, reply: Any, _: int) -> None:
        packed = seen.path.endswith("job_3")
        packer = zlib.compressobj(wbits=31)
        headers = {"content-length": "", **({"content-encoding": "gzip"} if packed else {})}
        reply.handler.close_connection = True
        with suppress(OSError):
            reply.send(500 if seen.path.endswith("job_2") else 200, b"", headers)
            for _ in range(300):
                piece = b"a" * MB
                reply.handler.wfile.write(packer.compress(piece) + packer.flush(zlib.Z_SYNC_FLUSH) if packed else piece)
                sent.append(1)

    server = serve(answer)
    for id in ("job_1", "job_2", "job_3"):
        error = error_of(lambda id=id: do(server, lambda client: client.jobs.get(id), retries=False))
        if id == "job_2":
            assert (error.status, error.body) == (500, None)
        else:
            assert type(error) is APIConnectionError and "too big" in str(error)
        if id != "job_3":  # packed, all of it fits into what the system keeps for a connection
            assert len(sent) < 150
        sent.clear()


def test_a_packed_answer_with_nothing_in_it_ends_in_time(serve: Serve, do: Do) -> None:
    def answer(seen: Any, reply: Any, _: int) -> None:
        packer = zlib.compressobj(wbits=31)
        reply.handler.close_connection = True
        reply.send(200, b"", {"content-length": "", "content-encoding": "gzip"})
        with suppress(OSError):
            reply.handler.wfile.write(packer.compress(b"{") + packer.flush(zlib.Z_FULL_FLUSH))
            for _ in range(200):
                reply.handler.wfile.write(b"\0\0\0\xff\xff" * 100)
                time.sleep(0.05)

    began = time.monotonic()
    with pytest.raises(APITimeoutError):
        do(serve(answer), lambda client: client.jobs.get("job_1"), timeout=1, retries=False)
    assert time.monotonic() - began < 5


def test_what_a_message_repeats_is_one_short_line(serve: Serve, do: Do) -> None:
    words = f"\x1b[2Ja\n::error::b\x9b\u202e{'c' * 100_000}"

    def answer(seen: Any, reply: Any, _: int) -> None:
        if seen.path.startswith("/v1/jobs/job_1"):
            return reply.json(400, {"error": {"code": words, "message": words, "param": 5}})
        reply.json(200, job("failed", error={"code": "x", "message": words}))

    server = serve(answer)
    refused = error_of(lambda: do(server, lambda client: client.jobs.get("job_1")))
    failed = error_of(lambda: do(server, lambda client: client.wait("job_2")))
    assert isinstance(failed, JobFailedError)
    for text in (str(refused), refused.code, str(failed)):
        assert text.startswith(" [2Ja ::error::b  ccc") and text.endswith("c…") and len(text) < 2100
    assert refused.param is None


@pytest.mark.parametrize("body", [b"[" * 100_000, b'{"a":' + b"[" * 100_000, b"{}"])
def test_an_answer_that_is_no_answer_is_an_error_of_ours(serve: Serve, do: Do, body: bytes) -> None:
    server = serve(lambda seen, reply, _: reply.send(200 if "job" in seen.path or seen.method == "POST" else 400, body))
    works: List[Work] = [
        lambda client: client.run("convert", {"file": "file_1", "to": "pdf"}),
        lambda client: client.files.get("file_1") if body != b"{}" else client.wait({}),
    ]
    for work in works:
        assert isinstance(error_of(lambda work=work: do(server, work, retries=False)), NovitoraError)


def test_nothing_shows_what_a_call_was_sent_with(serve: Serve, do: Do) -> None:
    """Many programs log the variables of an error, and a server can show what it got."""

    def answer(seen: Any, reply: Any, _: int) -> None:
        reply.send(500, json.dumps(seen.headers).encode())

    server = serve(answer)
    input = {"file": File(b"SECRET", "a.docx"), "password": "SECRET"}
    source = {**job("succeeded", output_count=2), "download_url": "http://127.0.0.1:1/SECRET"}
    works: List[Work] = [
        lambda client: client.jobs.get("job_1"),
        lambda client: client.run("convert", input),
        lambda client: client.start("convert", input),
        lambda client: client.batches.run("convert", {"files": ["file_1"], "password": "SECRET"}),
        lambda client: client.download(source),
        lambda client: client.files.upload(File(b"SECRET", "a.docx")),
        lambda client: client.wait({**job("running"), "download_url": "https://x/SECRET"}),
        lambda client: client.batches.wait({"id": "batch_1", "status": "running", "download_url": "https://x/SECRET"}),
        lambda client: client.request("POST", "/v1/x", json={"password": "SECRET"}, headers={"x-gateway": "SECRET"}),
        lambda client: client.webhooks.create({"url": "https://x/SECRET", "events": ["job.succeeded"]}),
    ]
    for work in works:
        options: Dict[str, Any] = {"api_key": KEY, "retries": False, "headers": {"x-gateway": "SECRET"}}
        error = error_of(lambda work=work, options=options: do(server, work, **options))
        assert isinstance(error, NovitoraError)
        assert KEY not in f"{error} {vars(error)}"
        told = traceback.TracebackException.from_exception(error, capture_locals=True)
        while told:
            for frame in told.stack:
                if os.path.join("src", "novitora") in frame.filename:
                    shown = f"{frame.locals}".replace("x-gateway", "")
                    assert KEY not in shown and "SECRET" not in shown, (frame.name, shown)
            told = told.__cause__ or told.__context__


@pytest.mark.parametrize("after", ["same", "broken", ["odd"]])
def test_a_list_that_ends_in_an_error_does_not_show_its_links(serve: Serve, do: Do, after: Any) -> None:
    def answer(seen: Any, reply: Any, count: int) -> None:
        if after == "broken" and "cursor" in seen.path:
            return reply.json(500, failure("internal"))
        reply.json(200, {"data": [{**job("succeeded"), "download_url": "https://x/SECRET"}], "next_cursor": after})

    def work(client: Any) -> Any:
        async def all() -> None:
            async for _ in client.jobs.list():
                pass

        return [None for _ in client.jobs.list()] if isinstance(client, Novitora) else all()

    error = error_of(lambda: do(serve(answer), work, retries=False))
    assert isinstance(error, NovitoraError)
    for frame in traceback.TracebackException.from_exception(error, capture_locals=True).stack:
        if os.path.join("src", "novitora") in frame.filename:
            assert "SECRET" not in f"{frame.locals}", (frame.name, frame.locals)


def test_a_link_of_the_api_itself_may_go_up_inside_it(serve: Serve, do: Do) -> None:
    server = serve(lambda seen, reply, _: reply.send(200, b"BYTES"))
    for link in ("/a/../b", "/a//..//b", "/a?b=/../c"):
        assert do(server, lambda client, link=link: client.download(file("a", url=link))).name == "a"


def test_a_client_that_cannot_be_made_does_not_show_what_it_got() -> None:
    settings: List[Dict[str, Any]] = [
        {"api_key": f"{KEY}\n"},
        {"api_key": KEY, "base_url": "https://u:SECRET@x"},
        {"api_key": KEY, "proxy": "http://u:SECRET@x:port:1"},
        {"api_key": lambda: f"{KEY}\n", "base_url": "http://127.0.0.1:1"},
    ]
    for one in settings:
        error = error_of(lambda one=one: Novitora(**one).jobs.get("job_1"))
        assert isinstance(error, NovitoraError)
        for frame in traceback.TracebackException.from_exception(error, capture_locals=True).stack:
            if os.path.join("src", "novitora") in frame.filename:
                assert KEY not in f"{frame.locals}" and "SECRET" not in f"{frame.locals}", frame.name


def test_what_is_odd_in_an_error_does_not_hide_the_rest(serve: Serve, do: Do) -> None:
    def answer(seen: Any, reply: Any, _: int) -> None:
        if "job_1" in seen.path:
            return reply.json(200, job("failed", error="boom"))
        reply.send(400, b'{"error": {"request_id": 5}}', {"request-id": "req_1"})

    server = serve(answer)
    assert isinstance(error_of(lambda: do(server, lambda client: client.wait("job_1"))), JobFailedError)
    assert error_of(lambda: do(server, lambda client: client.jobs.get("job_2"))).request_id == "req_1"


def test_a_false_call_does_not_show_the_secret() -> None:
    headers = {"webhook-id": "a", "webhook-timestamp": "1", "webhook-signature": "v1,YQ=="}
    error = error_of(lambda: verify_webhook(b"{}", headers, secret="whsec_U0VDUkVU"))
    told = "".join(traceback.TracebackException.from_exception(error, capture_locals=True).format())
    assert "_webhooks.py" in told
    assert "U0VDUkVU" not in told.replace('secret="whsec_U0VDUkVU"', "")


@pytest.mark.parametrize(
    "link",
    [
        "file:///x?secret",
        "https://[x/secret",
        "//x/secret",
        "http://u:secret@127.0.0.1/",
        "data:,secret",
        " http://127.0.0.1/secret",
        "http:127.0.0.1/secret",
        "http://127.0.0.1:port/secret",
        "/../secret",
        "/a/%2e%2E/../../secret",
        "/a\\b/../../secret",
        "/a//%2e%2e/%2e%2e/secret",
        5,
    ],
)
def test_a_link_that_is_no_web_address_is_refused(serve: Serve, do: Do, link: Any) -> None:
    server = serve(lambda seen, reply, _: reply.send(200, b"BYTES"))
    for source in (job("succeeded", output_count=2, download_url=link), file("a", url=link)):
        error = error_of(lambda source=source: do(server, lambda client: client.download(source)))
        assert isinstance(error, NovitoraError) and "cannot be used" in str(error)
    assert not server.seen
    # An API in a network of its own can have a storage with plain http.
    own = Novitora(api_key=KEY, base_url="https://gateway.example.com")
    assert own.download(file("a", url=f"{server.url}/a")).bytes() == b"BYTES"


def test_a_part_of_a_file_goes_to_no_other_kind_of_address(serve: Serve, do: Do, tmp_path: Path) -> None:
    big = tmp_path / "big.mov"
    with open(big, "wb") as empty:
        empty.truncate(21 * MB)
    part = {"number": 1, "offset": 0, "size": 21 * MB, "received": False, "url": ""}

    def answer(seen: Any, reply: Any, _: int) -> None:
        reply.json(200, {"id": "..", "upload": {"headers": {}, "parts": [part]}} if seen.method == "POST" else {})

    server = serve(answer)
    with pytest.raises(NovitoraError, match="cannot be used"):
        do(server, lambda client: client.files.upload(from_path(big)))
    with open(big, "rb") as film, pytest.raises(NovitoraError, match="cannot be used"):
        do(server, lambda client: client.files.upload(from_stream(film, name="big.mov", size=21 * MB)))
    part["url"] = f"{server.url}/part"
    with pytest.raises(NovitoraError, match="not an id"):
        do(server, lambda client: client.files.upload(from_path(big)))
    with open(big, "rb") as film, pytest.raises(NovitoraError, match="not an id"):
        do(server, lambda client: client.files.upload(from_stream(film, name="big.mov", size=21 * MB)))
    assert [one.method for one in server.seen] == ["POST", "POST", "POST", "PUT", "POST", "PUT"]


def test_a_results_name_is_a_plain_one_on_every_system(serve: Serve) -> None:
    server = serve(lambda seen, reply, _: reply.send(200, b"BYTES"))
    client = Novitora(api_key=KEY, base_url=server.url)

    def name_of(name: str) -> str:
        with_name = client.download(file(name))
        with_name.close()
        return with_name.name

    for given, plain in {
        "../../.npmrc": "_npmrc",
        "..\\..\\a.pdf": "a.pdf",
        "CON.pdf": "_CON.pdf",
        "con ": "_con",
        "a\n\0\x1b\x9b\u202eb.pdf": "ab.pdf",
        "a:b?.pdf": "a_b_.pdf",
        " a.pdf. ": "a.pdf",
        "\ud800.pdf": "\ufffd.pdf",
        "...": "result",
        "": "result",
        "Zoë's 👩‍💻 plan (2).tar.gz": "Zoë's 👩‍💻 plan (2).tar.gz",
        "console.pdf": "console.pdf",
    }.items():
        assert name_of(given) == plain
    assert name_of(f"con{' ' * 252}x") == "_con"
    assert name_of(f"con{' ' * 252}x.pdf") == "_con.pdf"
    assert name_of(f"{'a' * 254}.{'x' * 25}") == "a" * 254
    for letter in "aé👩":
        name = name_of(f"{letter * 400}.pdf")
        assert name.strip(letter) == ".pdf"
        assert 250 < len(name.encode()) <= 255


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no such modes")
def test_a_file_that_only_its_owner_may_read_stays_so(serve: Serve, do: Do, tmp_path: Path) -> None:
    modes: List[int] = []

    def answer(seen: Any, reply: Any, _: int) -> None:
        reply.send(200, b"BY", {"content-length": "5"})
        for _ in range(200):
            modes.extend(one.stat().st_mode & 0o777 for one in tmp_path.glob("*.part"))
            if modes:
                break
            __import__("select").select([], [], [], 0.01)
        reply.handler.wfile.write(b"TES")

    target = tmp_path / "private.pdf"
    target.write_text("old")
    target.chmod(0o600)
    do(serve(answer), lambda client: save(client.download(file("x")), target))
    assert [*modes, target.stat().st_mode & 0o777] == [0o600, 0o600]


def test_no_pause_that_a_server_asks_for_ends_a_wait(serve: Serve, do: Do, monkeypatch: pytest.MonkeyPatch) -> None:
    asked: List[float] = []

    async def sleep_async(seconds: float) -> None:
        asked.append(seconds)

    monkeypatch.setattr("novitora._runners.time.sleep", asked.append)
    monkeypatch.setattr("novitora._runners.anyio.sleep", sleep_async)
    headers = {"retry-after": "9" * 400}
    server = serve(lambda seen, reply, n: reply.json(200, job("running" if n < 3 else "succeeded"), headers))
    do(server, lambda client: client.wait("job_1"))
    assert asked == [60, 60]


@pytest.mark.parametrize("answer", [{}, {"data": None}, {"data": "file_1"}])
def test_an_answer_that_is_no_list_is_said_to_be_none(serve: Serve, do: Do, answer: Dict[str, Any]) -> None:
    server = serve(lambda seen, reply, _: reply.json(200, answer))

    def everything(client: Any) -> Any:
        if isinstance(client, Novitora):
            return list(client.jobs.outputs("job_1"))

        async def read() -> List[Any]:
            return [one async for one in client.jobs.outputs("job_1")]

        return read()

    def first(client: Any) -> Any:
        return client.jobs.list().page()

    for work in (everything, first):
        error = error_of(lambda work=work: do(server, work))
        assert isinstance(error, NovitoraError)
        assert str(error) == "This came instead of a list: an answer without `data`."


def test_a_list_that_leads_to_the_same_page_again_ends(serve: Serve, do: Do) -> None:
    server = serve(lambda seen, reply, _: reply.json(200, {"data": [], "next_cursor": "same"}))

    def work(client: Any) -> Any:
        if isinstance(client, Novitora):
            return list(client.jobs.list())

        async def all() -> None:
            async for _ in client.jobs.list():
                pass

        return all()

    with pytest.raises(NovitoraError, match="same page"):
        do(server, work)
    assert len(server.seen) == 2
    after = {"a": "b", "b": "c", "c": "a"}
    turning = serve(
        lambda seen, reply, _: reply.json(
            200, {"data": [], "next_cursor": after.get(seen.path.partition("cursor=")[2], "a")}
        )
    )
    with pytest.raises(NovitoraError, match="same page"):
        do(turning, work)
    assert len(turning.seen) == 4


def test_half_a_letter_is_no_reason_to_break(serve: Serve, do: Do) -> None:
    server = serve(lambda seen, reply, _: reply.json(404, failure("not_found")))
    for id in ("", ".", "..", "\ud800"):
        with pytest.raises(NovitoraError, match="not an id"):
            do(server, lambda client, id=id: client.jobs.delete(id))
    assert not server.seen
    for input in ({"file": "file_1", "reference": "\ud800"}, {"file": b"a", "reference": "\ud800", "\ud800": 1}):
        with pytest.raises(NovitoraError, match="about not_found"):
            do(server, lambda client, input=input: client.run("convert", input))
