# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""The exact edges of what is sent, read, saved and checked. How a whole call goes stands in the other files."""

from __future__ import annotations

import base64
import hashlib
import hmac
import io
import json
import logging
import os
import re
import struct
import threading
import time
from email.utils import formatdate
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, cast

import httpx2
import pytest
from conftest import Do, Seen, Serve, batch, failure, job

import novitora._runners as runners
from novitora import (
    APIConnectionError,
    APIError,
    APITimeoutError,
    AsyncNovitora,
    ConflictError,
    File,
    InvalidRequestError,
    JobFailedError,
    Novitora,
    NovitoraError,
    PermissionDeniedError,
    ServerError,
    WebhookVerificationError,
    from_path,
    save,
    verify_webhook,
)
from novitora._client import any_call, start_batch_flow
from novitora._download import name_in, safe_name
from novitora._errors import make_api_error, retry_after_seconds
from novitora._files import MOST_JOBS, ONE_REQUEST, Body, Source, form_of, look_at, open_file
from novitora._steps import (
    All,
    Answer,
    Broken,
    Call,
    Flow,
    Gated,
    Late,
    Secret,
    Send,
    Settings,
    Sleep,
    body_of,
    check_repeat_key,
    pause_before,
    plain,
    read_error,
    read_object,
    segment,
    send_json,
    upload_key,
    warned,
)

SETTINGS = Settings("nvt_live_eu_x", "https://api.test", None, True, None, None)


def go(flow: Flow[Any], answers: Callable[[Send], Answer]) -> Any:
    """Carries out a flow without any connection, and without a pause."""
    value: Any = None
    error: Optional[Exception] = None
    while True:
        try:
            step = flow.send(value) if error is None else flow.throw(error)
        except StopIteration as done:
            return done.value
        value, error = None, None
        try:
            if isinstance(step, Send):
                value = answers(step)
            elif isinstance(step, All):
                for one in step.flows:
                    go(one, answers)
            elif not isinstance(step, Sleep):
                # Some steps are there for the threads alone. Here they do their work at once.
                value = go(step.flow, answers) if isinstance(step, Gated) else cast(Any, step).function()
        except Exception as problem:
            error = problem


def start_of(input: Dict[str, Any], answers: Callable[[Send], Answer]) -> Any:
    """What the start of a batch says, once its files are sent."""
    sent: List[Any] = []

    def all_answers(step: Send) -> Answer:
        if "/v1/batches/" not in step.url:
            return answers(step)
        sent.append(json.loads(cast(bytes, step.content)))
        return said(batch("queued"))

    go(start_batch_flow(SETTINGS, "x", input, {"idempotency_key": "key"}), all_answers)
    return sent[0]


def together(flows: List[Flow[None]]) -> Flow[None]:
    yield All(flows)


def said(body: Any, status: int = 200, **headers: str) -> Answer:
    named = {name.replace("_", "-"): value for name, value in headers.items()}
    return Answer(status, named, body if isinstance(body, bytes) else json.dumps(body).encode())


class TestErrors:
    def test_what_the_api_says_stands_on_the_error(self) -> None:
        detail = {"code": "c", "message": "m", "param": "to", "docs_url": "https://d", "request_id": "r"}
        error = make_api_error(400, {"error": {**detail, "retryable": True}}, {"a": "b"})
        assert (str(error), error.code, error.param, error.docs_url) == ("m", "c", "to", "https://d")
        assert (error.request_id, error.retryable, error.headers) == ("r", True, {"a": "b"})
        assert error.body == {"error": {**detail, "retryable": True}}
        assert make_api_error(503, {"error": {"retryable": False}}, {}).retryable is False

    @pytest.mark.parametrize("status", [408, 425, 429, 500, 502, 503, 520])
    def test_these_can_work_later(self, status: int) -> None:
        assert make_api_error(status, None, {}).retryable is True

    @pytest.mark.parametrize("status", [400, 401, 404, 409, 422, 499])
    def test_these_cannot(self, status: int) -> None:
        assert make_api_error(status, {"error": {"retryable": "yes"}}, {}).retryable is False

    def test_the_kind_goes_by_the_status(self) -> None:
        kinds = {400: InvalidRequestError, 403: PermissionDeniedError, 409: ConflictError, 499: APIError}
        for status, kind in {**kinds, 418: APIError, 500: ServerError, 501: ServerError, 599: ServerError}.items():
            assert type(make_api_error(status, None, {})) is kind

    def test_without_words_of_the_api(self) -> None:
        assert str(make_api_error(502, "ab " * 100, {})).endswith("502: " + ("ab " * 67)[:200])
        assert str(make_api_error(502, "x" * 300, {})).endswith("502: …")  # it could be a secret
        bodies: List[Any] = ["", None, [], {"error": "x"}]
        for body in bodies:
            assert str(make_api_error(502, body, {})).endswith("502")

    def test_the_id_of_the_request_comes_from_the_nearest_place(self) -> None:
        both = {"request-id": "a", "cf-ray": "b"}
        assert make_api_error(500, None, both).request_id == "a"
        assert make_api_error(500, None, {"cf-ray": "b"}).request_id == "b"
        assert make_api_error(500, None, {}).request_id is None

    def test_a_job_that_ended_without_a_result(self) -> None:
        why = {"code": "file_damaged", "message": "It is damaged.", "param": "file", "retryable": True}
        failed: Any = job("failed", error=why)
        error = JobFailedError(failed)
        assert (str(error), error.code, error.param) == ("It is damaged.", "file_damaged", "file")
        assert error.retryable is True
        assert error.job is failed
        bare: Any = job("failed")
        assert re.search("job_1.*failed", str(JobFailedError(bare)))
        assert JobFailedError(bare).code == "unknown"
        assert JobFailedError(bare).retryable is False
        canceled: Any = job("canceled")
        assert JobFailedError(canceled).code == "job_canceled"

    def test_when_to_come_back(self) -> None:
        now = 1_798_000_000
        assert retry_after_seconds({"retry-after": " 7 "}) == 7
        assert retry_after_seconds({"retry-after": "0.5"}) == 0.5
        for text in ("", "-1", "1e3", "5s", "soon"):
            assert retry_after_seconds({"retry-after": text}) is None
        assert retry_after_seconds({}) is None
        dates = {"retry-after": formatdate(now + 9, usegmt=True), "date": formatdate(now, usegmt=True)}
        assert retry_after_seconds(dates) == 9
        assert retry_after_seconds({**dates, "date": formatdate(now + 20, usegmt=True)}) == 0
        ours = retry_after_seconds({"retry-after": formatdate(time.time() + 100, usegmt=True)})
        assert ours is not None
        assert 95 < ours <= 100


class TestSending:
    def test_a_part_of_an_address(self) -> None:
        assert segment("a/b?c#d é") == "a%2Fb%3Fc%23d%20%C3%A9"
        wrong: List[Any] = ["", ".", "..", None, 5]
        for value in wrong:
            with pytest.raises(NovitoraError, match="not an id or a name"):
                segment(value)

    def test_a_repeat_key(self) -> None:
        for key in ("a", "x" * 255, "a ~!"):
            assert check_repeat_key(key) == key
        wrong: List[Any] = ["", " ", "   ", "x" * 256, "é", "a\n", "a\x7f", None, 5]
        for key in wrong:
            with pytest.raises(NovitoraError, match="1 to 255 plain characters"):
                check_repeat_key(key)

    def test_the_key_of_an_upload_is_the_same_in_every_library_and_version(self) -> None:
        text = '["order-ж","files",2]'
        assert upload_key("order-ж", "files", 2) == f"sdk-{hashlib.sha256(text.encode()).hexdigest()}"

    def test_pauses(self, monkeypatch: pytest.MonkeyPatch) -> None:
        chance = SimpleNamespace(random=lambda: 0.0)
        monkeypatch.setattr("novitora._steps.random", chance)
        assert [pause_before(tried) for tried in (1, 2, 3, 4, 5, 6, 99)] == [0.75, 3, 6, 11.25, 22.5, 22.5, 22.5]
        assert [pause_before(1, {"retry-after": text}) for text in ("2", "60", "61")] == [2, 60, None]
        chance.random = lambda: 1.0
        assert pause_before(1) == 1.25
        assert [pause_before(1, {"retry-after": text}) for text in ("2", "20")] == [2.25, 22]

    def test_values_in_an_address_and_in_a_form(self) -> None:
        assert plain([True, False, 1, "a", [2, "b"]]) == "true,false,1,a,2,b"
        assert SETTINGS.address(Call("GET", "/v1/a?b=1", {"c": None, "d": (1, 2)})) == (
            "https://api.test/v1/a?b=1&d=1%2C2",
            True,
        )
        assert SETTINGS.address(Call("GET", "HTTPS://files.test/a")) == ("HTTPS://files.test/a", False)

    def test_json_goes_as_short_as_it_gets(self) -> None:
        assert body_of(Call("POST", "/", json={"a": ["ж", 1]})) == '{"a":["ж",1]}'.encode()

    def test_what_an_answer_can_be(self) -> None:
        assert go(send_json(SETTINGS, Call("DELETE", "/a"), {}), lambda _: Answer(204, {}, b"x")) is None
        assert read_object(said({"a": 1}, 205)) == {"a": 1}
        for content, words in (
            (b"[]", "JSON that cannot be used$"),
            (b"", "nothing"),
            (b"\xff<p>", "\ufffd$"),
            (b"ab " * 100, "(ab ){66}ab$"),
        ):
            with pytest.raises(Broken, match=words):
                read_object(Answer(200, {}, content))
        assert [read_error(Answer(500, {}, one)) for one in (b"[1]", b"a\xff", b"")] == [[1], "a\ufffd", None]

    def test_the_key_does_not_show_itself(self) -> None:
        assert repr(Secret("nvt_live_eu_x")) == "<API key>"
        assert "nvt_" not in repr(Send("GET", "https://api.test", {}, Secret("nvt_live_eu_x"), None, 1, False))

    def test_what_is_outdated_is_said_once_for_each_kind_of_call(self, caplog: pytest.LogCaptureFixture) -> None:
        warned.clear()
        with caplog.at_level(logging.WARNING, "novitora"):
            for path in ("/v1/jobs/job_aB1?wait=5", "/v1/jobs/job_Cd2", "/v1/jobs/job_Cd2/outputs"):
                SETTINGS.warn(Call("GET", path), {"deprecation": "@1", "sunset": "Friday"})
            page = {"deprecation": "@1", "link": '<HTTPS://n.test/other>; rel="x", <https://n.test/a>; REL=Deprecation'}
            SETTINGS.warn(Call("GET", "/v1/a"), page)
            SETTINGS.warn(Call("GET", "/v1/b"), page)
            SETTINGS.warn(Call("GET", "/v1/c"), {})
        warned.clear()
        lines = [record.getMessage() for record in caplog.records]
        # What is outdated, until when, and where it says what to do.
        told = [re.findall(r"(?:GET|POST) \S+|Friday|https://\S+(?=\.)", line) for line in lines]
        changes = "https://novitora.com/docs/api/changelog"
        assert told == [
            ["GET /v1/jobs/{id}", "Friday", changes],
            ["GET /v1/jobs/{id}/outputs", "Friday", changes],
            ["GET /v1/a", "https://n.test/a"],
        ]

    def test_a_call_by_hand(self) -> None:
        for path in ("v1/jobs", "//evil.test/v1", "", "https://evil.test/"):
            with pytest.raises(NovitoraError, match="has to begin with /"):
                any_call("GET", path, None, None, {})
        repeats = {
            method: not any_call(method, "/a", None, None, {}).only_refused for method in ("get", "PUT", "Delete")
        }
        assert repeats == {"get": True, "PUT": True, "Delete": True}
        call = any_call("post", "/a", {"b": 1}, {"c": 2}, {})
        assert (call.method, call.path, call.query, call.json) == ("POST", "/a", {"b": 1}, {"c": 2})
        assert (call.only_refused, call.takes_key) == (True, False)
        assert any_call("PATCH", "/a", None, None, {"idempotency_key": "k"}).takes_key is True


class TestFiles:
    def test_the_name_of_a_file(self, tmp_path: Path) -> None:
        def name(value: Any) -> str:
            return open_file(value, "file").name

        (tmp_path / "a b.txt").write_bytes(b"x")
        with open(tmp_path / "a b.txt", "rb") as file:
            assert name(file) == "a b.txt"
        assert name(from_path(tmp_path / "a b.txt")) == "a b.txt"
        assert name(from_path(tmp_path / "a b.txt", name="c.txt")) == "c.txt"
        assert name(File(b"x", "in/a\\b.txt")) == "b.txt"
        assert name(File(b"x", "a\udcff.txt")) == "a\ufffd.txt"
        number: Any = SimpleNamespace(name=5, read=lambda: b"x")
        for value in (
            b"x",
            bytearray(b"x"),
            memoryview(b"x"),
            io.BytesIO(b"x"),
            File(b"x", ""),
            File(b"x", "a/"),
            number,
        ):
            assert name(value) == "file"

    def test_a_file_that_was_opened_as_text(self) -> None:
        with pytest.raises(NovitoraError, match=r"`files\[3\]` is a file that was opened as text"):
            open_file(io.StringIO("x"), "files[3]")

    def test_bytes_from_any_place(self, tmp_path: Path) -> None:
        data = bytes(range(256)) * 3000
        (tmp_path / "a").write_bytes(data)
        stream = io.BytesIO(b"before" + data)
        stream.seek(6)
        once: Any = SimpleNamespace(read=lambda: data)
        for given in (data, tmp_path / "a", stream, once):
            source = Source(given, "file")
            assert source.size == len(data)
            chunks = list(source.read(5, 600_000))
            assert b"".join(chunks) == data[5:600_005]
            assert max(map(len, chunks)) <= 256 * 1024
            with pytest.raises(NovitoraError, match="became shorter"):
                list(source.read(len(data) - 1, 2))

    def test_a_form(self) -> None:
        name = 'a"\r\n.txt'
        content = form_of([("a", "ж"), ("file", open_file(File(b"\x00x", name), "file"))])
        body: Body = content["body"]
        mark = content["headers"]["content-type"].removeprefix("multipart/form-data; boundary=")
        assert re.fullmatch(r"novitora-[0-9a-f-]{36}", mark)
        whole = (
            f'--{mark}\r\nContent-Disposition: form-data; name="a"\r\n\r\nж\r\n'
            f'--{mark}\r\nContent-Disposition: form-data; name="file"; filename="a%22%0D%0A.txt"\r\n'
            f"Content-Type: application/octet-stream\r\n\r\n\x00x\r\n--{mark}--\r\n"
        ).encode()
        assert b"".join(body) == whole
        assert body.size == len(whole)

    def test_which_fields_are_files(self) -> None:
        there = {"id": "file_1"}
        fields, local, named = look_at(
            {"file": b"x", "files": [there, "job_2", b"y"], "subtitles": None, "a": {"b": 1}, "c": "text", "d": 0}
        )
        assert fields["files"][:2] == ["file_1", "job_2"]
        assert (fields["a"], fields["c"], fields["d"], fields["subtitles"]) == ({"b": 1}, "text", 0, None)
        assert [(one.spot, one.place) for one in local] == [("file", 0), ("files[2]", 2)]
        assert named == 2
        for wrong in ({"file": 5}, {"file": {"id": "../a"}}, {"files": [{"id": 5}]}):
            with pytest.raises(NovitoraError, match="is no file"):
                look_at(wrong)

    def test_where_a_file_begins_to_go_in_parts(self) -> None:
        for size, paths in (
            (ONE_REQUEST, ["/v1/files"]),
            (ONE_REQUEST + 1, ["/v1/files/start-upload", "/one", "/v1/files/file_1"]),
        ):
            seen: List[Send] = []

            def answers(step: Send, seen: List[Send] = seen) -> Answer:
                seen.append(step)
                part = {"url": "https://files.test/one", "offset": 0, "size": 3, "received": False}
                done = {"url": "https://files.test/two", "offset": 3, "size": 3, "received": True}
                upload = {"parts": [part, done], "headers": {"x-a": "b"}}
                return said({"id": "file_1", "upload": upload if step.url.endswith("start-upload") else None})

            work = {"jobs": [{"file": bytes(size)}]}
            assert start_of(work, answers) == {"jobs": [{"file": "file_1"}]}
            assert [re.sub(r"https://[a-z]+\.test", "", step.url) for step in seen] == paths
            assert seen[0].headers["idempotency-key"] == upload_key("key", "jobs[0].file", 0)
            assert seen[0].key is not None
            if len(paths) > 1:
                assert json.loads(seen[0].content) == {"name": "file", "size": size}  # type: ignore[arg-type]
                assert (seen[1].method, seen[1].key, seen[1].headers["x-a"]) == ("PUT", None, "b")
                assert "idempotency-key" not in seen[1].headers
                assert b"".join(seen[1].content) == b"\0\0\0"  # type: ignore[arg-type]

    def test_a_batch_takes_so_many(self) -> None:
        data = b"x"

        def sent(step: Send) -> Answer:
            return said({"id": "file_1"})

        most = start_of({"files": [data] * MOST_JOBS}, sent)
        assert most == {"files": ["file_1"] * MOST_JOBS}
        for name, value in (("files", data), ("jobs", {"file": data})):
            with pytest.raises(NovitoraError, match=f"takes 1000 files or jobs, and this one has {MOST_JOBS + 1}"):
                start_of({name: [value] * (MOST_JOBS + 1)}, sent)
        assert start_of({"jobs": "x", "to": "pdf"}, sent) == {"jobs": "x", "to": "pdf"}
        with pytest.raises(NovitoraError, match=r"`files\[1\]` is a file that was opened as text"):
            start_of({"files": [data, io.StringIO("x")]}, sent)

    def test_small_files_go_in_the_start_and_beside_a_link_they_go_first(self, serve: Serve, do: Do) -> None:
        server = serve(
            lambda seen, reply, _: reply.json(200, job("succeeded") if "tools" in seen.path else {"id": "file_7"})
        )
        more = {"a": [1, "ж"], "b": {"c": True}, "d": True, "e": None}
        do(server, lambda client: client.run("x", {"files": [b"1", b"2"], **more}, idempotency_key="k"))
        do(server, lambda client: client.run("x", {"files": [b"1", "file_2"], **more}, idempotency_key="k"))
        start, upload, second = server.seen
        text = start.body.decode()
        assert text.count('name="files"; filename="file"') == 2
        assert '[1,"ж"]' in text
        assert '{"c":true}' in text
        assert 'name="d"\r\n\r\ntrue\r\n' in text
        assert 'name="e"' not in text
        assert 'name="file"; filename="file"' in upload.body.decode()
        assert upload.headers["idempotency-key"] == upload_key("k", "files", 0)
        assert json.loads(second.body) == {"files": ["file_7", "file_2"], **more}

    def test_the_first_part_that_fails_says_why(self) -> None:
        def answers(step: Send) -> Answer:
            if "start-upload" not in step.url:
                raise Broken("cut")
            part = {"url": "https://files.test/one", "offset": 0, "size": 3, "received": False}
            return said({"id": "file_1", "upload": {"parts": [part, part], "headers": {}}})

        with pytest.raises(APIConnectionError, match="cut"):
            start_of({"files": [bytes(ONE_REQUEST + 1)]}, answers)

    def test_addresses_that_run_out(self) -> None:
        seen: List[str] = []

        def answers(step: Send) -> Answer:
            seen.append(step.url)
            if "start-upload" not in step.url:
                return said(failure("not_found"), 404)
            part = {"url": "https://files.test/one", "offset": 0, "size": 3, "received": False}
            return said({"id": "file_1", "upload": {"parts": [part], "headers": {}}})

        with pytest.raises(NovitoraError, match="ran out again and again"):
            start_of({"files": [bytes(ONE_REQUEST + 1)]}, answers)
        assert seen.count("https://files.test/one") == 5


class TestNames:
    @pytest.mark.parametrize(
        ("header", "name"),
        [
            ('attachment; filename="a b.zip"', "a b.zip"),
            ("attachment; FileName = plain.zip ; x=1", "plain.zip"),
            ("attachment; filename=\"x\"; FILENAME* = UTF-8''%D0%B6%20.zip ; y", "ж .zip"),
            ('attachment; filename=""', ""),
            ("attachment", None),
        ],
    )
    def test_what_a_header_calls_it(self, header: str, name: Optional[str]) -> None:
        assert name_in(header) == name

    def test_no_name_leads_out_of_its_folder(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("novitora._download.os", SimpleNamespace(name="posix"))
        names = {"../a": "a", "C:\\b\\c": "c", "a\x00\n\x1f \x20b": "a  b", 'a<:"|?*>': 'a<:"|?*>'}
        assert {name: safe_name(name, "result") for name in names} == names
        for name in ("", ".", "..", "a/", "a/..", "\x01", None):
            assert safe_name(name, "result") == "result"
        monkeypatch.setattr("novitora._download.os", SimpleNamespace(name="nt"))
        assert safe_name('x/a<b>c:d"e|f?g*h', "result") == "a_b_c_d_e_f_g_h"


def one_file(home: str, **more: Any) -> Dict[str, Any]:
    return {"id": "file_1", "name": "a.pdf", "size": 10, "label": None, "url": f"{home}/d/a", **more}


class TestResults:
    TEN = b"0123456789"

    def test_by_what_is_given(self, serve: Serve, do: Do) -> None:
        def answer(seen: Seen, reply: Any, _: int) -> None:
            things: Dict[str, Any] = {
                "/v1/jobs/job_1": job("succeeded", outputs=[one_file("")], output_count=1),
                "/v1/batches/batch_1": batch("finished"),
                "/v1/files/file_1": one_file("", url=None),
                "/v1/files/my_job_1": one_file("", url=None),
            }
            if seen.path in things:
                reply.json(200, things[seen.path])
            else:
                reply.send(200, self.TEN, {"content-type": "text/plain"})

        server = serve(answer)
        for name, path in (
            ("job_1", "/v1/jobs/job_1"),
            ("batch_1", "/v1/batches/batch_1"),
            ("file_1", "/v1/files/file_1"),
            ("my_job_1", "/v1/files/my_job_1"),
        ):
            server.seen.clear()
            do(server, lambda client, name=name: client.download(name))
            assert server.seen[0].path == path
            assert server.seen[1].path.endswith("/content")
            assert server.seen[1].headers["accept-encoding"] == "identity"
            assert "authorization" in server.seen[1].headers

    def test_text_that_is_none(self, serve: Serve, tmp_path: Path) -> None:
        body = b"a\xff" + struct.pack("<4s12xIxx", b"PK\x05\x06", 2)
        server = serve(lambda seen, reply, _: reply.send(200, body, {"content-type": "application/zip"}))
        two: Any = job("succeeded", outputs=[], output_count=2)
        with Novitora(api_key="nvt_live_eu_x", base_url=server.url) as client:
            assert client.download(two).text().startswith("a\ufffdPK")
            result = client.download(two)
            assert (result.name, result.is_zip, result.size) == ("result.zip", True, len(body))
            assert save(result, f"{tmp_path}/new/") == tmp_path / "new/result.zip"

        async def work() -> None:
            async with AsyncNovitora(api_key="nvt_live_eu_x", base_url=server.url) as other:
                assert await (await other.download(two)).text() == body.decode(errors="replace")
                assert await save(await other.download(two), tmp_path / "b.zip") == tmp_path / "b.zip"
                assert await save(other.download(two), tmp_path / "c.zip") == tmp_path / "c.zip"

        import anyio

        anyio.run(work)
        assert sorted(one.name for one in tmp_path.iterdir()) == ["b.zip", "c.zip", "new"]

    def test_goes_on_where_it_stopped(self, serve: Serve, do: Do, pauses: List[float]) -> None:
        def answer(seen: Seen, reply: Any, count: int) -> None:
            if count == 1:
                reply.send(200, b"0", {"content-length": "10", "etag": '"1"'})
                reply.hang_up()
            elif count == 2:
                reply.send(429, b"{}", {"retry-after": "7"})
            else:
                reply.send(206, self.TEN[1:], {"etag": '"1"', "content-range": "bytes 1-9/10"})

        server = serve(answer)
        assert do(server, lambda client: read_all(client, one_file(server.url))) == self.TEN
        assert [(seen.headers.get("range"), seen.headers.get("if-range")) for seen in server.seen] == [
            (None, None),
            ("bytes=1-", '"1"'),
            ("bytes=1-", '"1"'),
        ]
        assert 0.7 < pauses[0] < 1.3
        assert 7 <= pauses[1] < 7.8

    def test_ends_where_the_api_says_no(self, serve: Serve, do: Do, pauses: List[float]) -> None:
        def answer(seen: Seen, reply: Any, count: int) -> None:
            if count == 1:
                reply.send(200, b"0", {"content-length": "10", "etag": '"1"'})
                reply.hang_up()
            else:
                reply.json(403, failure("no"))

        server = serve(answer)
        with pytest.raises(PermissionDeniedError):
            do(server, lambda client: read_all(client, one_file(server.url)))
        assert len(server.seen) == 2

    def test_a_server_that_begins_anew(self, serve: Serve, do: Do, pauses: List[float]) -> None:
        def answer(seen: Seen, reply: Any, count: int) -> None:
            reply.send(200, self.TEN[: {1: 4, 2: 2}.get(count, 10)], {"content-length": "10", "etag": '"1"'})
            if count < 3:
                reply.hang_up()

        server = serve(answer)
        assert do(server, lambda client: read_all(client, one_file(server.url))) == self.TEN
        assert len(server.seen) == 3

    def test_one_byte_that_is_missing(self, serve: Serve, do: Do, pauses: List[float]) -> None:
        nine = {"content-length": "", "connection": "close"}
        server = serve(lambda seen, reply, _: (reply.send(200, self.TEN[:9], nine), reply.hang_up()))
        with pytest.raises(APIConnectionError, match=r"\b1 byte"):
            do(server, lambda client: read_all(client, one_file(server.url)))
        assert len(server.seen) == 1


def read_all(client: Any, source: Any) -> Any:
    if isinstance(client, Novitora):
        return client.download(source).bytes()

    async def work() -> bytes:
        return await (await client.download(source)).bytes()

    return work()


class TestClients:
    def test_calls_by_hand(self, serve: Serve, do: Do, pauses: List[float]) -> None:
        def answer(seen: Seen, reply: Any, count: int) -> None:
            reply.json(500, failure("x")) if count == 1 else reply.json(200, {"count": count})

        server = serve(answer)

        def call(client: Any) -> Any:
            return client.request("get", "/v1/a", query={"b": 1}, headers={"x-c": "d"})

        assert do(server, call) == {"count": 2}
        assert [(seen.method, seen.path) for seen in server.seen] == [("GET", "/v1/a?b=1")] * 2
        assert server.seen[0].headers["x-c"] == "d"
        server = serve(answer)
        with pytest.raises(ServerError):
            do(server, lambda client: client.request("POST", "/v1/a", json={"b": 1}))
        assert json.loads(server.seen[0].body) == {"b": 1}
        assert "idempotency-key" not in server.seen[0].headers
        server = serve(answer)
        assert do(server, lambda client: client.request("POST", "/v1/a", json={}, idempotency_key="k")) == {"count": 2}
        assert [seen.headers["idempotency-key"] for seen in server.seen] == ["k", "k"]

    def test_waiting_tells_how_it_goes(self, serve: Serve, do: Do, pauses: List[float]) -> None:
        def answer(seen: Seen, reply: Any, count: int) -> None:
            make: Any = batch if "batch" in seen.path else job
            reply.json(200, make("running" if count % 2 else ("finished" if "batch" in seen.path else "succeeded")))

        server = serve(answer)
        heard: List[str] = []

        def tell(one: Any) -> None:
            heard.append(one["status"])

        assert do(server, lambda client: client.wait("job_1", on_update=tell))["status"] == "succeeded"
        assert do(server, lambda client: client.batches.wait("batch_1", on_update=tell))["status"] == "finished"
        assert heard == ["running", "succeeded", "running", "finished"]
        assert {seen.path.split("?")[0] for seen in server.seen} == {"/v1/jobs/job_1", "/v1/batches/batch_1"}

    def test_a_wait_that_is_over_gives_what_is_known(self, serve: Serve, do: Do) -> None:
        server = serve(lambda seen, reply, _: reply.json(200, (batch if "batch" in seen.path else job)("running")))
        waits: List[Callable[[Any], Any]] = [
            lambda client: client.wait("job_1", max_wait=0),
            lambda client: client.batches.wait("batch_1", max_wait=0),
            lambda client: client.batches.run("x", {"files": ["file_1"]}, max_wait=0),
        ]
        for wait in waits:
            assert do(server, wait)["status"] == "running"

    def test_the_key_of_a_work_is_on_its_error(self, serve: Serve, do: Do) -> None:
        server = serve(lambda seen, reply, _: reply.json(400, failure("x")))
        works: List[Callable[[Any, Any], Any]] = [
            lambda client, options: client.run("x", {"file": b"x"}, **options),
            lambda client, options: client.batches.start("x", {"files": [b"x"]}, **options),
            lambda client, options: client.files.upload(b"x", **options),
            lambda client, options: client.fonts.add({"file": b"x"}, **options),
        ]
        given: List[Dict[str, str]] = [{}, {"idempotency_key": "mine"}]
        for work in works:
            for options in given:
                server.seen.clear()
                with pytest.raises(InvalidRequestError) as caught:
                    run: Callable[[Any], Any] = lambda client, work=work, options=options: work(client, options)  # noqa: E731
                    do(server, run)
                key = caught.value.idempotency_key
                assert key is not None
                assert key == options.get("idempotency_key", key)
                asked = server.seen[0].headers["idempotency-key"]
                assert asked in (key, upload_key(key, "files", 0))

    def test_no_redirect_is_followed(self, serve: Serve, do: Do) -> None:
        server = serve(lambda seen, reply, _: reply.send(302, b"", {"location": "/v1/other"}))
        with pytest.raises(APIError, match="302"):
            do(server, lambda client: client.request("GET", "/v1/a"))
        assert [seen.path for seen in server.seen] == ["/v1/a"]

    def test_an_answer_in_pieces(self, serve: Serve, do: Do) -> None:
        big = {"a": "x" * 500_000}
        server = serve(lambda seen, reply, _: reply.json(200, big))
        assert do(server, lambda client: client.request("GET", "/v1/a")) == big

    def test_a_closed_client_leaves_no_connection(self, serve: Serve) -> None:
        server = serve(lambda seen, reply, _: reply.json(200, {}))
        runner = runners.Runner(Settings("nvt_live_eu_x", server.url, None, True, None, None), None, None)
        http = runner.open().http
        assert runner.open().http is http
        assert runner.json(Call("GET", "/a"), {}) == {}
        runner.close()
        assert http.is_closed
        runner.close()

    def test_the_connections_of_another_process_are_never_used(self, monkeypatch: pytest.MonkeyPatch) -> None:
        runner = runners.Runner(SETTINGS, None, None)
        mine = os.getpid()
        first = runner.open()
        monkeypatch.setattr("novitora._runners.os.getpid", lambda: mine + 1)
        second = runner.open()
        assert second.http is not first.http
        assert second.gate is not first.gate
        assert list(runner.homes) == [mine + 1]
        assert not first.http.is_closed

    def test_the_certificates_that_were_given_are_used(self, monkeypatch: pytest.MonkeyPatch) -> None:
        given = runners.certificates()
        used: List[Any] = []
        real = runners.connect

        def connect(kind: Any, proxy: Any, context: Any) -> Any:
            used.append(context)
            return real(kind, proxy, context)

        monkeypatch.setattr(runners, "connect", connect)
        assert runners.Runner(SETTINGS, None, given).context is given
        assert runners.AsyncRunner(SETTINGS, None, given).context is given
        assert used == [given, given]
        own = runners.Runner(SETTINGS, None, None).context
        assert own is not None
        assert own is not given

    def test_the_time_of_a_request_as_a_whole(self, monkeypatch: pytest.MonkeyPatch) -> None:
        now = [100.0]
        monkeypatch.setattr(runners, "time", SimpleNamespace(monotonic=lambda: now[0]))
        clock = runners.Clock(5)
        assert clock.get("read") == 5
        now[0] = 105
        clock.check()
        now[0] = 105.1
        assert clock.get("read") == 0.001
        with pytest.raises(Late):
            clock.check()
        clock.opened()
        clock.check()
        assert clock.get("read") == runners.SILENCE

    def test_many_uploads_stop_no_program_at_its_end(self) -> None:
        names: List[Any] = []

        def flow() -> Flow[None]:
            names.append((threading.current_thread().name, threading.current_thread().daemon))
            return
            yield

        runner = runners.Runner(SETTINGS, None, None)
        runner.run(together([flow() for _ in range(9)]))
        assert names == [("novitora", True)] * 9

    def test_the_first_problem_of_many_is_the_one_that_is_told(self) -> None:
        def flow(at: int) -> Flow[None]:
            if at == 0:
                raise ValueError("first")
            yield Sleep(0.01)

        runner = runners.Runner(SETTINGS, None, None)
        with pytest.raises(ValueError, match="first"):
            runner.run(together([flow(at) for at in range(9)]))

    def test_after_a_stop_another_run_need_not_wait(self, monkeypatch: pytest.MonkeyPatch) -> None:
        runner = runners.Runner(SETTINGS, None, None)
        before = runner.open()

        def stop(self: threading.Thread, timeout: Optional[float] = None) -> None:
            raise KeyboardInterrupt

        done = threading.Event()

        def flow() -> Flow[None]:
            done.wait(20)
            return
            yield

        try:
            with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
                patch.setattr(threading.Thread, "join", stop)
                runner.run(together([flow()]))
        finally:
            done.set()
        after = runner.open()
        assert after.http is before.http
        assert isinstance(after.gate, runners.Gate)
        assert after.gate is not before.gate

    def test_a_key_from_a_function(self, serve: Serve, do: Do) -> None:
        server = serve(lambda seen, reply, _: reply.json(200, {}))
        do(server, lambda client: client.request("GET", "/v1/a"), api_key=lambda: " nvt_live_eu_y\n")
        assert server.seen[0].headers["authorization"] == "Bearer nvt_live_eu_y"

        async def later() -> str:
            return "nvt_live_eu_z"

        async def work() -> None:
            async with AsyncNovitora(api_key=later, base_url=server.url) as client:
                await client.request("GET", "/v1/a")

        import anyio

        anyio.run(work)
        assert server.seen[1].headers["authorization"] == "Bearer nvt_live_eu_z"
        made: List[Any] = []

        def wrong() -> Any:
            made.append(later())
            return made[-1]

        with (
            Novitora(api_key=wrong, base_url=server.url) as client,
            pytest.raises(NovitoraError, match="AsyncNovitora"),
        ):
            client.request("GET", "/v1/a")
        made[0].close()

    def test_errors_of_the_connection_say_what_it_was(self) -> None:
        def broken(step: Send) -> Answer:
            raise Broken("cut") from httpx2.ConnectError("refused")

        def late(step: Send) -> Answer:
            raise Late("late")

        with pytest.raises(APIConnectionError, match="cut") as caught:
            go(send_json(SETTINGS, Call("GET", "/a"), {}), broken)
        assert isinstance(caught.value.__cause__, httpx2.ConnectError)
        with pytest.raises(APITimeoutError):
            go(send_json(SETTINGS, Call("GET", "/a"), {}), late)


class TestWebhooks:
    NOW = 1_798_000_000
    TEXT = '{"id":"evt_1","data":{"id":"job_1"}}'
    SECRET = f"whsec_{base64.b64encode(b'a secret of one webhook').decode()}"

    def check(self, body: Any = TEXT, time: object = NOW, secret: Any = SECRET, **options: Any) -> Any:
        raw = body.encode(errors="surrogatepass") if isinstance(body, str) else bytes(body)
        key = base64.b64decode(self.SECRET[6:])
        signature = hmac.new(key, f"evt_1.{time}.".encode() + raw, hashlib.sha256).digest()
        headers = {
            "Webhook-ID": "evt_1",
            "webhook-timestamp": str(time),
            "webhook-signature": options.pop("signature", None) or f"v1,{base64.b64encode(signature).decode()}",
        }
        settings: Dict[str, Any] = {"now": self.NOW, **options}
        return verify_webhook(body, headers, secret=secret, **settings)

    def test_the_edge_of_its_age(self) -> None:
        for age in (-300, 0, 300):
            assert self.check(time=self.NOW - age)["id"] == "evt_1"
        for age in (-301, 301):
            with pytest.raises(WebhookVerificationError, match="too old"):
                self.check(time=self.NOW - age)
        assert self.check(tolerance=0)
        assert self.check(tolerance=0.5)
        with pytest.raises(WebhookVerificationError):
            self.check(tolerance=0, now=self.NOW + 1)

    def test_goes_by_the_clock_of_this_machine(self) -> None:
        now = int(time.time())
        assert self.check(time=now, now=None)
        with pytest.raises(WebhookVerificationError, match="too old"):
            self.check(time=now - 400, now=None)

    def test_a_signature_may_lack_its_end_but_nothing_else(self) -> None:
        key = base64.b64decode(self.SECRET[6:])
        text = f"evt_1.{self.NOW}.{self.TEXT}".encode()
        good = base64.b64encode(hmac.new(key, text, hashlib.sha256).digest()).decode()
        assert self.check(signature=f"v1,{good.rstrip('=')}")
        for wrong in (good, f"v1a,{good}", f"v2a,{good}", f"v1,*{good}", f"v1,{good[:-4]}", "v1,"):
            with pytest.raises(WebhookVerificationError, match="No signature"):
                self.check(signature=wrong)

    @pytest.mark.parametrize("secret", ["whsec_", "whsec_%", SECRET[6:], f"x{SECRET}", ["whsec_%", SECRET]])
    def test_a_secret_that_is_none(self, secret: Any) -> None:
        with pytest.raises(NovitoraError, match="starts with whsec_") as caught:
            self.check(secret=secret)
        assert not isinstance(caught.value, WebhookVerificationError)

    @pytest.mark.parametrize("key", ["whpk_", "whpk_%", "whpk_AAAA", base64.b64encode(bytes(32)).decode()])
    def test_a_public_key_that_is_none(self, key: str) -> None:
        with pytest.raises(NovitoraError, match="starts with whpk_"):
            self.check(secret=None, public_keys=key, endpoint_id="wh_1")

    @pytest.mark.parametrize("body", ["null", "[]", '"x"', "5", "", "{", b'"\xff"'])
    def test_a_signed_body_that_is_no_event(self, body: Any) -> None:
        with pytest.raises(WebhookVerificationError, match="is no event"):
            self.check(body)

    def test_text_that_no_file_could_hold(self) -> None:
        assert self.check('{"a":"\ud800"}') == {"a": "\ud800"}
