# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501

from __future__ import annotations

import hashlib
import hmac
import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

import novitora
from novitora import (
    APIConnectionError,
    APITimeoutError,
    AsyncNovitora,
    AuthenticationError,
    ConflictError,
    ConversionFailedError,
    ConversionOptions,
    InternalServerError,
    JobTimeoutError,
    NotFoundError,
    Novitora,
    NovitoraError,
    PaymentRequiredError,
    PendingJob,
    PermissionDeniedError,
    RateLimitError,
    UnprocessableEntityError,
)

SAMPLE = Path(__file__).parent / "fixtures" / "sample.png"
BASE = "https://api.test"
DONE = {
    "statusCode": 200,
    "status": "completed",
    "fileId": "f1",
    "fileName": "sample.webp",
    "downloadLink": "https://files.test/f1.webp?sig=abc",
}

Reply = httpx.Response | Exception | Callable[[httpx.Request], httpx.Response]


class FakeAPI:
    """Answers each request with the next queued reply and records what was sent."""

    def __init__(self, *replies: Reply) -> None:
        self.replies = list(replies)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        request.read()
        self.requests.append(request)
        if not self.replies:
            raise AssertionError(f"unexpected request {request.method} {request.url}")
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        if callable(reply) and not isinstance(reply, httpx.Response):
            return reply(request)
        return reply


def ok(body: dict[str, Any], status: int = 200, headers: dict[str, str] | None = None) -> httpx.Response:
    return httpx.Response(status, json=body, headers=headers)


def client_for(api: FakeAPI, **kwargs: Any) -> Novitora:
    kwargs.setdefault("api_key", "ak_test")
    return Novitora(base_url=BASE, http_client=httpx.Client(transport=httpx.MockTransport(api)), **kwargs)


@pytest.fixture(autouse=True)
def no_real_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    slept: list[float] = []
    monkeypatch.setattr(novitora._client.time, "sleep", slept.append)
    return slept


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NOVITORA_API_KEY", raising=False)
    monkeypatch.delenv("NOVITORA_BASE_URL", raising=False)


def form_of(request: httpx.Request) -> bytes:
    return request.content


def test_convert_returns_the_result_with_options_and_headers() -> None:
    api = FakeAPI(ok(DONE, headers={"cf-ray": "ray-1"}))
    result = client_for(api).convert(
        SAMPLE.read_bytes(), filename="sample.png", to="WEBP", options={"stripMetadata": True, "resizeWidth": 32}
    )
    assert isinstance(result, novitora.Conversion)
    assert (result.file_id, result.file_name, result.download_link) == ("f1", "sample.webp", DONE["downloadLink"])
    assert result.request_id == "ray-1"
    sent = api.requests[0]
    assert sent.method == "POST"
    assert str(sent.url) == f"{BASE}/v1/convert/png/webp"
    assert sent.headers["x-api-key"] == "ak_test"
    assert sent.headers["user-agent"].startswith("novitora-python/")
    body = form_of(sent)
    assert b'name="stripMetadata"\r\n\r\ntrue' in body
    assert b'name="resizeWidth"\r\n\r\n32' in body
    assert b'name="file"; filename="sample.png"' in body
    assert SAMPLE.read_bytes() in body


def test_convert_sends_the_gif_frame_rate_and_the_video_track_switches_typed() -> None:
    api = FakeAPI(ok(DONE), ok(DONE))
    client = client_for(api)
    gif: ConversionOptions = {"frameRate": 15}
    video: ConversionOptions = {"keepAllAudio": True, "keepSubtitles": "false"}
    client.convert(SAMPLE.read_bytes(), filename="clip.mp4", to="gif", options=gif)
    client.convert(SAMPLE.read_bytes(), filename="film.mkv", to="mp4", options=video)
    assert str(api.requests[0].url) == f"{BASE}/v1/convert/mp4/gif"
    assert b'name="frameRate"\r\n\r\n15' in form_of(api.requests[0])
    assert str(api.requests[1].url) == f"{BASE}/v1/convert/mkv/mp4"
    assert b'name="keepAllAudio"\r\n\r\ntrue' in form_of(api.requests[1])
    assert b'name="keepSubtitles"\r\n\r\nfalse' in form_of(api.requests[1])


def test_convert_reads_a_path_and_takes_the_source_format_from_its_extension() -> None:
    api = FakeAPI(ok(DONE))
    client_for(api).convert(SAMPLE, to="webp")
    assert api.requests[0].url.path == "/v1/convert/png/webp"
    assert SAMPLE.read_bytes() in form_of(api.requests[0])


def test_convert_refuses_a_file_without_a_known_format() -> None:
    with pytest.raises(NovitoraError, match="source format"):
        client_for(FakeAPI()).convert(b"data", to="pdf")
    with pytest.raises(NovitoraError, match="to="):
        client_for(FakeAPI()).convert(SAMPLE)
    with pytest.raises(NovitoraError, match="not a format"):
        client_for(FakeAPI()).convert(SAMPLE, to="../etc")


def test_convert_polls_an_accepted_job_and_keeps_its_notice() -> None:
    notice = {"code": "DAMAGED_DOCUMENT", "message": "Page 3 is damaged."}
    api = FakeAPI(
        ok(
            {"statusCode": 202, "status": "processing", "fileId": "f1", "statusUrl": "/v1/jobs/f1", "notice": notice},
            202,
        ),
        ok({"statusCode": 200, "status": "processing"}),
        ok({**DONE}),
    )
    result = client_for(api).convert(SAMPLE, to="webp", poll_interval=0)
    assert isinstance(result, novitora.Conversion)
    assert result.notice == notice
    assert [r.url.path for r in api.requests[1:]] == ["/v1/jobs/f1", "/v1/jobs/f1"]
    assert all(r.headers["x-api-key"] == "ak_test" for r in api.requests[1:])


def test_convert_without_wait_returns_the_pending_job() -> None:
    api = FakeAPI(ok({"statusCode": 202, "status": "processing", "fileId": "f9", "statusUrl": "/v1/jobs/f9"}, 202))
    pending = client_for(api).convert(SAMPLE, to="webp", wait=False)
    assert isinstance(pending, PendingJob)
    assert (pending.file_id, pending.status_url) == ("f9", "/v1/jobs/f9")


def test_a_422_failed_answer_is_a_failed_conversion_and_anything_else_an_api_error() -> None:
    failed = {"statusCode": 422, "status": "failed", "fileId": "f6", "reason": "PDF_ENCRYPTED", "message": "Protected"}
    with pytest.raises(ConversionFailedError) as caught:
        client_for(FakeAPI(ok(failed, 422))).convert(SAMPLE, to="webp")
    assert (caught.value.file_id, caught.value.reason) == ("f6", "PDF_ENCRYPTED")

    edge = httpx.Response(502, text="error code: 502", headers={"content-type": "text/plain"})
    with pytest.raises(InternalServerError) as unreachable:
        client_for(FakeAPI(edge)).convert(SAMPLE, to="webp")
    assert unreachable.value.status_code == 502

    with pytest.raises(UnprocessableEntityError):
        client_for(FakeAPI(ok({"statusCode": 422, "message": "quality must be a number"}, 422))).convert(
            SAMPLE, to="webp"
        )


async def test_the_async_client_reads_a_422_failed_answer_too() -> None:
    failed = {"statusCode": 422, "status": "failed", "fileId": "f7", "message": "Protected"}
    client = AsyncNovitora(
        api_key="ak_test",
        base_url=BASE,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(FakeAPI(ok(failed, 422)))),
    )
    with pytest.raises(ConversionFailedError) as caught:
        await client.convert(SAMPLE, to="webp")
    assert caught.value.file_id == "f7"

    edge = httpx.Response(502, text="error code: 502", headers={"content-type": "text/plain"})
    client = AsyncNovitora(
        api_key="ak_test", base_url=BASE, http_client=httpx.AsyncClient(transport=httpx.MockTransport(FakeAPI(edge)))
    )
    with pytest.raises(InternalServerError):
        await client.convert(SAMPLE, to="webp")


def test_a_failed_conversion_raises_with_the_reason() -> None:
    api = FakeAPI(ok({"statusCode": 502, "status": "failed", "fileId": "f1", "message": "Conversion failed"}, 502))
    with pytest.raises(ConversionFailedError) as caught:
        client_for(api).convert(SAMPLE, to="webp")
    assert caught.value.file_id == "f1"

    api = FakeAPI(
        ok({"statusCode": 202, "status": "processing", "fileId": "f2", "statusUrl": "/v1/jobs/f2"}, 202),
        ok({"statusCode": 200, "status": "failed", "message": "The PDF is encrypted.", "reason": "PDF_ENCRYPTED"}),
    )
    with pytest.raises(ConversionFailedError) as caught:
        client_for(api).convert(SAMPLE, to="webp", poll_interval=0)
    assert (caught.value.file_id, caught.value.reason) == ("f2", "PDF_ENCRYPTED")
    assert "encrypted" in str(caught.value)
    assert len(api.requests) == 2  # no retry of the conversion


def test_wait_gives_up_after_max_wait_and_names_the_job() -> None:
    processing = ok({"statusCode": 200, "status": "processing"})
    api = FakeAPI(*(processing for _ in range(50)))
    with pytest.raises(JobTimeoutError) as caught:
        client_for(api).jobs.wait("f1", max_wait=0.0, poll_interval=0)
    assert caught.value.file_id == "f1"
    assert 'jobs.wait("f1")' in str(caught.value)


def test_a_signed_url_sends_no_key_and_polls_its_signed_status_url() -> None:
    signed = "https://api.test/v1/convert/png/webp?keyId=k&expires=9&sig=s"
    status = "https://api.test/v1/jobs/f1?keyId=k&expires=9&sig=t"
    api = FakeAPI(
        ok({"statusCode": 202, "status": "processing", "fileId": "f1", "statusUrl": status}, 202),
        ok(DONE),
    )
    client = Novitora(api_key=None, base_url=BASE, http_client=httpx.Client(transport=httpx.MockTransport(api)))
    client.convert(SAMPLE, signed_url=signed, poll_interval=0)
    assert str(api.requests[0].url) == signed
    assert str(api.requests[1].url) == status
    assert all("x-api-key" not in r.headers for r in api.requests)


@pytest.mark.parametrize(
    "status_url",
    ["https://other.example/v1/jobs/f1", " //other.example/v1/jobs/f1"],
)
def test_the_key_is_never_sent_to_another_host(status_url: str) -> None:
    api = FakeAPI(ok(DONE))
    with pytest.raises(NovitoraError, match=r"only sent to https://api\.test, not to other\.example"):
        client_for(api).jobs.retrieve("f1", status_url=status_url)
    assert api.requests == []


async def test_the_async_client_never_sends_the_key_to_another_host() -> None:
    api = FakeAPI(ok(DONE))
    client = AsyncNovitora(
        api_key="ak_test", base_url=BASE, http_client=httpx.AsyncClient(transport=httpx.MockTransport(api))
    )
    with pytest.raises(NovitoraError, match=r"only sent to https://api\.test, not to other\.example"):
        await client.jobs.retrieve("f1", status_url=" //other.example/v1/jobs/f1")
    assert api.requests == []


def test_a_redirect_is_not_followed_even_when_the_callers_client_follows_them() -> None:
    api = FakeAPI(httpx.Response(302, headers={"location": "https://other.example/x"}), ok(DONE))
    http = httpx.Client(transport=httpx.MockTransport(api), follow_redirects=True)
    with pytest.raises(NovitoraError):
        Novitora(api_key="ak_test", base_url=BASE, http_client=http).jobs.retrieve("f1")
    assert [r.url.host for r in api.requests] == ["api.test"]


async def test_the_async_client_does_not_follow_a_redirect_either() -> None:
    api = FakeAPI(httpx.Response(302, headers={"location": "https://other.example/x"}), ok(DONE))
    http = httpx.AsyncClient(transport=httpx.MockTransport(api), follow_redirects=True)
    with pytest.raises(NovitoraError):
        await AsyncNovitora(api_key="ak_test", base_url=BASE, http_client=http).jobs.retrieve("f1")
    assert [r.url.host for r in api.requests] == ["api.test"]


def test_a_call_that_needs_a_key_says_where_to_get_one() -> None:
    client = Novitora(base_url=BASE, http_client=httpx.Client(transport=httpx.MockTransport(FakeAPI())))
    with pytest.raises(NovitoraError, match="NOVITORA_API_KEY"):
        client.convert(SAMPLE, to="webp")


def test_convert_retries_a_refusal_and_sends_the_whole_file_again(no_real_sleep: list[float]) -> None:
    stream = io.BytesIO(SAMPLE.read_bytes())
    stream.name = "upload.png"
    api = FakeAPI(ok({"statusCode": 429, "message": "Slow down"}, 429, {"retry-after": "2"}), ok(DONE))
    client_for(api).convert(stream, to="webp")
    assert len(api.requests) == 2
    assert no_real_sleep == [2.0]
    for request in api.requests:
        assert SAMPLE.read_bytes() in request.content
        assert b'filename="upload.png"' in request.content


def test_convert_never_resends_after_a_server_error_or_a_dropped_connection() -> None:
    api = FakeAPI(ok({"statusCode": 500, "message": "boom"}, 500))
    with pytest.raises(InternalServerError):
        client_for(api).convert(SAMPLE, to="webp")
    assert len(api.requests) == 1

    api = FakeAPI(httpx.ConnectError("reset"))
    with pytest.raises(APIConnectionError):
        client_for(api).convert(SAMPLE, to="webp")
    assert len(api.requests) == 1


def test_reads_retry_after_server_errors_and_dropped_connections() -> None:
    api = FakeAPI(ok({"message": "boom"}, 500), httpx.ConnectError("reset"), ok({"conversions": []}))
    assert client_for(api).formats.list() == {"conversions": []}
    assert len(api.requests) == 3
    assert "x-api-key" not in api.requests[0].headers  # formats needs no key


def test_a_long_retry_after_is_not_waited_out(no_real_sleep: list[float]) -> None:
    api = FakeAPI(ok({"statusCode": 429, "message": "Monthly allowance used"}, 429, {"retry-after": "86400"}))
    with pytest.raises(RateLimitError) as caught:
        client_for(api).convert(SAMPLE, to="webp")
    assert caught.value.retry_after == 86400
    assert no_real_sleep == []


def test_max_retries_is_respected() -> None:
    api = FakeAPI(*(ok({"message": "busy"}, 503) for _ in range(3)))
    with pytest.raises(InternalServerError):
        client_for(api, max_retries=1).formats.list()
    assert len(api.requests) == 2


def test_statuses_map_to_named_errors() -> None:
    api = FakeAPI(ok({"statusCode": 401, "error": "Unauthorized", "message": "Invalid API key"}, 401, {"cf-ray": "r"}))
    with pytest.raises(AuthenticationError) as caught:
        client_for(api).sign(from_="png", to="webp")
    assert caught.value.status_code == 401
    assert caught.value.request_id == "r"
    assert str(caught.value) == "401 Invalid API key"

    api = FakeAPI(ok({"statusCode": 402, "reason": "PAYMENT_REQUIRED", "message": "Payment required"}, 402))
    with pytest.raises(PaymentRequiredError) as caught_payment:
        client_for(api).convert(SAMPLE, to="webp")
    assert caught_payment.value.reason == "PAYMENT_REQUIRED"

    api_code = FakeAPI(ok({"statusCode": 402, "code": "PAYMENT_REQUIRED", "message": "Payment required"}, 402))
    with pytest.raises(PaymentRequiredError) as caught_code:
        client_for(api_code).convert(SAMPLE, to="webp")
    assert caught_code.value.code == "PAYMENT_REQUIRED"

    api = FakeAPI(ok({"statusCode": 409, "status": "NOT_READY"}, 409))
    with pytest.raises(ConflictError):
        client_for(api).jobs.delete_files("f1")


def test_refusal_codes_expose_reason_limit_and_retry_after(no_real_sleep: list[float]) -> None:
    api = FakeAPI(
        ok(
            {
                "statusCode": 402,
                "status": "FAILED",
                "error": "Payment Required",
                "reason": "WALLET_EMPTY",
                "message": "Your API wallet is empty: a job needs at least 1 credit and 0 are left.",
                "limit": {
                    "wallet": "api",
                    "needed": 1,
                    "balance": 0,
                    "topUpUrl": "https://novitora.com/account/billing",
                },
            },
            402,
        )
    )
    with pytest.raises(PaymentRequiredError) as err_402:
        client_for(api).convert(SAMPLE, to="webp")
    assert err_402.value.status_code == 402
    assert err_402.value.reason == "WALLET_EMPTY"
    assert err_402.value.limit == {
        "wallet": "api",
        "needed": 1,
        "balance": 0,
        "topUpUrl": "https://novitora.com/account/billing",
    }
    assert len(api.requests) == 1

    api = FakeAPI(
        ok(
            {
                "statusCode": 403,
                "status": "FAILED",
                "error": "Forbidden",
                "reason": "KEY_HAS_NO_WALLET",
                "message": "This API key spends no API wallet.",
                "limit": {"wallet": "api", "topUpUrl": "https://novitora.com/account/api-keys"},
            },
            403,
        )
    )
    with pytest.raises(PermissionDeniedError) as err_403:
        client_for(api).convert(SAMPLE, to="webp")
    assert err_403.value.status_code == 403
    assert err_403.value.reason == "KEY_HAS_NO_WALLET"
    assert err_403.value.limit == {"wallet": "api", "topUpUrl": "https://novitora.com/account/api-keys"}
    assert len(api.requests) == 1

    api = FakeAPI(
        ok(
            {
                "statusCode": 429,
                "error": "TooManyRequestsError",
                "reason": "MONTHLY_LIMIT_REACHED",
                "message": "This account has used its 1000 API calls for the month",
            },
            429,
            {"retry-after": "86400"},
        )
    )
    with pytest.raises(RateLimitError) as err_monthly:
        client_for(api).convert(SAMPLE, to="webp")
    assert err_monthly.value.status_code == 429
    assert err_monthly.value.reason == "MONTHLY_LIMIT_REACHED"
    assert err_monthly.value.retry_after == 86400.0
    assert err_monthly.value.limit is None
    assert len(api.requests) == 1

    api = FakeAPI(
        ok(
            {"statusCode": 429, "error": "Too Many Requests", "message": "Too many calls this minute"},
            429,
            {"retry-after": "12"},
        )
    )
    with pytest.raises(RateLimitError) as err_minute:
        client_for(api, max_retries=0).convert(SAMPLE, to="webp")
    assert err_minute.value.reason is None
    assert err_minute.value.retry_after == 12.0

    credits_unavailable = {
        "statusCode": 503,
        "status": "FAILED",
        "error": "Service Unavailable",
        "reason": "CREDITS_UNAVAILABLE",
        "message": "Your credits could not be checked just now. Try again in a minute.",
    }
    api = FakeAPI(
        ok(credits_unavailable, 503, {"retry-after": "60"}),
        ok(credits_unavailable, 503, {"retry-after": "60"}),
    )
    with pytest.raises(InternalServerError) as err_503:
        client_for(api, max_retries=1).convert(SAMPLE, to="webp")
    assert err_503.value.status_code == 503
    assert err_503.value.reason == "CREDITS_UNAVAILABLE"
    assert err_503.value.retry_after == 60.0
    assert err_503.value.limit is None
    assert no_real_sleep == [60.0]
    assert len(api.requests) == 2

    api = FakeAPI(
        ok(
            {
                "statusCode": 503,
                "status": "FAILED",
                "error": "Service Unavailable",
                "reason": "UPLOAD_CHECKS_BUSY",
                "message": "Every reader that checks uploaded files is in use.",
            },
            503,
            {"retry-after": "5"},
        )
    )
    with pytest.raises(InternalServerError) as err_upload_busy:
        client_for(api, max_retries=0).convert(SAMPLE, to="webp")
    assert err_upload_busy.value.status_code == 503
    assert err_upload_busy.value.reason == "UPLOAD_CHECKS_BUSY"
    assert err_upload_busy.value.retry_after == 5.0

    api = FakeAPI(ok({"statusCode": 503, "error": "Service Unavailable", "message": "Try again shortly"}, 503))
    with pytest.raises(InternalServerError) as err_busy:
        client_for(api, max_retries=0).convert(SAMPLE, to="webp")
    assert err_busy.value.status_code == 503
    assert err_busy.value.reason is None
    assert err_busy.value.retry_after is None

    api = FakeAPI(ok({"statusCode": 402, "reason": "WALLET_EMPTY", "limit": ["not", "a", "dict"]}, 402))
    with pytest.raises(PaymentRequiredError) as err_bad_limit:
        client_for(api).convert(SAMPLE, to="webp")
    assert err_bad_limit.value.limit is None


async def test_the_async_client_exposes_refusal_codes(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(novitora._client.asyncio, "sleep", fake_sleep)

    credits_unavailable = {
        "statusCode": 503,
        "status": "FAILED",
        "error": "Service Unavailable",
        "reason": "CREDITS_UNAVAILABLE",
        "message": "Try again in a minute.",
    }
    upload_busy = {
        "statusCode": 503,
        "status": "FAILED",
        "error": "Service Unavailable",
        "reason": "UPLOAD_CHECKS_BUSY",
        "message": "Upload checks busy.",
    }
    in_flight = {
        "statusCode": 429,
        "status": "FAILED",
        "error": "Too Many Requests",
        "reason": "TOO_MANY_JOBS_IN_FLIGHT",
        "message": "Too many jobs in flight.",
        "limit": {"load": "all", "jobsInFlight": 6, "maxJobsInFlight": 6},
    }
    per_minute = {"statusCode": 429, "error": "Too Many Requests", "message": "Per-minute limit."}
    busy = {"statusCode": 503, "error": "Service Unavailable", "message": "Temporarily busy."}
    api = FakeAPI(
        ok(
            {
                "statusCode": 402,
                "status": "FAILED",
                "error": "Payment Required",
                "reason": "WALLET_EMPTY",
                "message": "Wallet empty",
                "limit": {
                    "wallet": "api",
                    "needed": 1,
                    "balance": 0,
                    "topUpUrl": "https://novitora.com/account/billing",
                },
            },
            402,
        ),
        ok(
            {
                "statusCode": 403,
                "status": "FAILED",
                "error": "Forbidden",
                "reason": "KEY_HAS_NO_WALLET",
                "message": "No wallet",
                "limit": {"wallet": "api", "topUpUrl": "https://novitora.com/account/api-keys"},
            },
            403,
        ),
        ok(credits_unavailable, 503, {"retry-after": "60"}),
        ok(credits_unavailable, 503, {"retry-after": "60"}),
        ok(upload_busy, 503, {"retry-after": "5"}),
        ok(upload_busy, 503, {"retry-after": "5"}),
        ok(in_flight, 429, {"retry-after": "10"}),
        ok(in_flight, 429, {"retry-after": "10"}),
        ok(
            {
                "statusCode": 429,
                "error": "TooManyRequestsError",
                "reason": "MONTHLY_LIMIT_REACHED",
                "message": "Monthly limit reached.",
            },
            429,
            {"retry-after": "86400"},
        ),
        ok(per_minute, 429, {"retry-after": "12"}),
        ok(per_minute, 429, {"retry-after": "12"}),
        ok(busy, 503),
        ok(busy, 503),
    )
    client = AsyncNovitora(
        api_key="ak_test",
        base_url=BASE,
        max_retries=1,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(api)),
    )
    with pytest.raises(PaymentRequiredError) as err_402:
        await client.convert(SAMPLE, to="webp")
    assert err_402.value.reason == "WALLET_EMPTY"
    assert err_402.value.limit == {
        "wallet": "api",
        "needed": 1,
        "balance": 0,
        "topUpUrl": "https://novitora.com/account/billing",
    }
    assert len(api.requests) == 1

    with pytest.raises(PermissionDeniedError) as err_403:
        await client.convert(SAMPLE, to="webp")
    assert err_403.value.reason == "KEY_HAS_NO_WALLET"
    assert err_403.value.limit == {"wallet": "api", "topUpUrl": "https://novitora.com/account/api-keys"}
    assert len(api.requests) == 2

    with pytest.raises(InternalServerError) as err_503:
        await client.convert(SAMPLE, to="webp")
    assert err_503.value.status_code == 503
    assert err_503.value.reason == "CREDITS_UNAVAILABLE"
    assert err_503.value.retry_after == 60.0
    assert len(api.requests) == 4

    with pytest.raises(InternalServerError) as err_upload_busy:
        await client.convert(SAMPLE, to="webp")
    assert err_upload_busy.value.status_code == 503
    assert err_upload_busy.value.reason == "UPLOAD_CHECKS_BUSY"
    assert err_upload_busy.value.retry_after == 5.0
    assert len(api.requests) == 6

    with pytest.raises(RateLimitError) as err_in_flight:
        await client.convert(SAMPLE, to="webp")
    assert err_in_flight.value.reason == "TOO_MANY_JOBS_IN_FLIGHT"
    assert err_in_flight.value.limit == {"load": "all", "jobsInFlight": 6, "maxJobsInFlight": 6}
    assert err_in_flight.value.retry_after == 10.0
    assert len(api.requests) == 8

    with pytest.raises(RateLimitError) as err_monthly:
        await client.convert(SAMPLE, to="webp")
    assert err_monthly.value.reason == "MONTHLY_LIMIT_REACHED"
    assert err_monthly.value.retry_after == 86400.0
    assert len(api.requests) == 9

    with pytest.raises(RateLimitError) as err_minute:
        await client.convert(SAMPLE, to="webp")
    assert err_minute.value.reason is None
    assert err_minute.value.retry_after == 12.0
    assert len(api.requests) == 11

    with pytest.raises(InternalServerError) as err_busy:
        await client.convert(SAMPLE, to="webp")
    assert err_busy.value.status_code == 503
    assert err_busy.value.reason is None
    assert err_busy.value.retry_after is None
    assert len(api.requests) == 13
    assert slept[:4] == [60.0, 5.0, 10.0, 12.0]
    assert len(slept) == 5


def test_a_request_that_times_out_raises_a_timeout_error() -> None:
    api = FakeAPI(httpx.ReadTimeout("slow"))
    with pytest.raises(APITimeoutError):
        client_for(api, timeout=1).convert(SAMPLE, to="webp")


def test_sign_retrieve_and_delete_files_call_their_endpoints() -> None:
    api = FakeAPI(
        ok({"url": "https://api.test/v1/convert/png/webp?sig=x", "method": "POST", "expires": 1}),
        ok({"statusCode": 200, "status": "processing"}),
        ok({"statusCode": 200, "status": "DELETED"}),
    )
    client = client_for(api)
    assert client.sign(from_="PNG", to="webp", expires_in=600)["method"] == "POST"
    assert client.jobs.retrieve("f/1").get("fileId") == "f/1"
    assert client.jobs.delete_files("f1")["status"] == "DELETED"
    sign, job, delete = api.requests
    assert (sign.url.path, dict(sign.url.params)) == (
        "/v1/sign",
        {"source": "png", "target": "webp", "expiresIn": "600"},
    )
    assert job.url.raw_path == b"/v1/jobs/f%2F1"
    assert (delete.method, delete.url.path) == ("DELETE", "/v1/jobs/f1/files")


def test_save_streams_the_result_without_sending_the_key(tmp_path: Path) -> None:
    api = FakeAPI(ok(DONE), httpx.Response(200, content=b"RIFF....WEBP"))
    result = client_for(api).convert(SAMPLE, to="webp")
    assert isinstance(result, novitora.Conversion)
    target = result.save(tmp_path / "out.webp")
    assert target.read_bytes() == b"RIFF....WEBP"
    assert str(api.requests[1].url) == DONE["downloadLink"]
    assert "x-api-key" not in api.requests[1].headers


def test_an_expired_download_link_says_so() -> None:
    api = FakeAPI(ok(DONE), httpx.Response(403, text="expired"))
    result = client_for(api).convert(SAMPLE, to="webp")
    with pytest.raises(NovitoraError, match="expires an hour"):
        result.read()


def test_the_key_and_base_url_come_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NOVITORA_API_KEY", "ak_env")
    monkeypatch.setenv("NOVITORA_BASE_URL", "https://other.test/")
    api = FakeAPI(ok({"url": "u", "method": "POST", "expires": 1}))
    Novitora(http_client=httpx.Client(transport=httpx.MockTransport(api))).sign(from_="png", to="pdf")
    assert api.requests[0].headers["x-api-key"] == "ak_env"
    assert api.requests[0].url.host == "other.test"


async def test_the_async_client_converts_waits_and_saves(tmp_path: Path) -> None:
    api = FakeAPI(
        ok({"statusCode": 202, "status": "processing", "fileId": "f1", "statusUrl": "/v1/jobs/f1"}, 202),
        ok(DONE),
        httpx.Response(200, content=b"RIFF....WEBP"),
    )
    async with AsyncNovitora(
        api_key="ak_test", base_url=BASE, http_client=httpx.AsyncClient(transport=httpx.MockTransport(api))
    ) as client:
        result = await client.convert(SAMPLE, to="webp", poll_interval=0)
        assert isinstance(result, novitora.AsyncConversion)
        await result.save(tmp_path / "out.webp")
    assert (tmp_path / "out.webp").read_bytes() == b"RIFF....WEBP"
    assert [r.url.path for r in api.requests] == ["/v1/convert/png/webp", "/v1/jobs/f1", "/f1.webp"]


async def test_the_async_client_maps_errors() -> None:
    api = FakeAPI(ok({"statusCode": 404, "message": "No such conversion"}, 404))
    client = AsyncNovitora(
        api_key="ak_test", base_url=BASE, http_client=httpx.AsyncClient(transport=httpx.MockTransport(api))
    )
    with pytest.raises(NotFoundError):
        await client.convert(SAMPLE, to="notaformat")


def test_errors_share_one_base_class() -> None:
    for name in novitora._errors.__all__:
        assert issubclass(getattr(novitora, name), NovitoraError)
    assert json.loads(json.dumps(DONE))["fileId"] == "f1"


def async_client_for(api: FakeAPI) -> AsyncNovitora:
    return AsyncNovitora(
        api_key="ak_test", base_url=BASE, http_client=httpx.AsyncClient(transport=httpx.MockTransport(api))
    )


def test_the_types_come_from_the_live_spec_version() -> None:
    assert novitora.API_SPEC_VERSION == "4.160.0"


def test_convert_sends_file_url_instead_of_a_file_and_takes_the_format_from_the_address() -> None:
    api = FakeAPI(ok(DONE))
    client_for(api).convert(
        file_url="https://files.example/reports/q3.docx?dl=1",
        to="pdf",
        webhook_url="https://hooks.example/novitora",
        webhook_secret="a-secret-of-16-chars",
    )
    sent = api.requests[0]
    assert sent.url.path == "/v1/convert/docx/pdf"
    assert sent.headers["x-api-key"] == "ak_test"
    body = form_of(sent)
    assert b'name="fileUrl"\r\n\r\nhttps://files.example/reports/q3.docx?dl=1' in body
    assert b'name="webhookUrl"\r\n\r\nhttps://hooks.example/novitora' in body
    assert b'name="webhookSecret"\r\n\r\na-secret-of-16-chars' in body
    assert b'name="file"' not in body
    assert sent.headers["content-type"].startswith("multipart/form-data; boundary=")


def test_webhook_fields_go_before_the_file() -> None:
    api = FakeAPI(ok(DONE))
    client_for(api).convert(SAMPLE, to="webp", webhook_url="https://hooks.example/n", webhook_secret="x" * 16)
    body = form_of(api.requests[0])
    assert body.index(b'name="webhookUrl"') < body.index(b'name="file"')
    assert body.index(b'name="webhookSecret"') < body.index(b'name="file"')


def test_convert_from_an_address_reads_its_extension_as_node_does() -> None:
    for address in (
        "https://files.example/a.DOCX ",
        "https://files.example/a.DOCX\x01",
        "\thttps://files.example/a.DOCX",
    ):
        api = FakeAPI(ok(DONE))
        client_for(api).convert(file_url=address, to="pdf")
        assert api.requests[0].url.path == "/v1/convert/docx/pdf"
        assert b"https://files.example/a.DOCX\r\n" in form_of(api.requests[0])
    with pytest.raises(NovitoraError, match="Cannot tell the source format"):
        client_for(FakeAPI()).convert(file_url="https://files.example/a.DOCX\u00a0", to="pdf")


def test_convert_from_an_address_refuses_what_it_cannot_send() -> None:
    client = client_for(FakeAPI())
    with pytest.raises(NovitoraError, match="pass from_="):
        client.convert(file_url="https://drive.example/file/d/abc/view", to="pdf")
    with pytest.raises(NovitoraError, match="not an address"):
        client.convert(file_url="not an address", to="pdf")
    # An address can carry a token: the messages never repeat it, because they end up in logs.
    with_tokens = (
        "https://alice:hunter2@files.example/share/download?token=SECRET",
        "token=SECRET hunter2",
        "https://files.example/share/report.SECRET%21token",
        "https://files.example/dl/eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0._SflKxwRJSMeKKF2QT4fw",
        "https://files.example/dl/abc.ZGVmZw==",
    )
    for address in with_tokens:
        with pytest.raises(NovitoraError) as raised:
            client.convert(file_url=address, to="pdf")
        message = str(raised.value).lower()
        assert not any(token in message for token in ("secret", "hunter2", "sflkx", "zgvmzw")), message
    with pytest.raises(NovitoraError, match="not both"):
        client.convert(SAMPLE, file_url="https://files.example/a.png", to="webp")
    with pytest.raises(NovitoraError, match="file_url"):
        client.convert(to="webp")
    with pytest.raises(NovitoraError, match="filename="):
        client.convert(file_url="https://files.example/a.png", filename="b.png", to="webp")


def test_a_failed_import_raises_file_import_error_with_its_reason_and_is_not_retried() -> None:
    api = FakeAPI(ok({"statusCode": 400, "reason": "URL_UNREACHABLE", "message": "We could not reach it."}, 400))
    with pytest.raises(novitora.FileImportError) as caught:
        client_for(api).convert(file_url="https://files.example/a.png", to="webp")
    assert (caught.value.status_code, caught.value.reason) == (400, "URL_UNREACHABLE")
    assert len(api.requests) == 1

    api = FakeAPI(ok({"statusCode": 413, "reason": "URL_TOO_LARGE", "message": "Too large."}, 413))
    with pytest.raises(novitora.FileImportError) as caught:
        client_for(api).convert(file_url="https://files.example/a.png", to="webp")
    assert caught.value.reason == "URL_TOO_LARGE"

    api = FakeAPI(ok({"statusCode": 400, "reason": "WEBHOOK_URL_REFUSED", "message": "Not allowed."}, 400))
    with pytest.raises(novitora.BadRequestError) as refused:
        client_for(api).convert(SAMPLE, to="webp", webhook_url="http://10.0.0.1/")
    assert refused.value.reason == "WEBHOOK_URL_REFUSED"
    assert not isinstance(refused.value, novitora.FileImportError)


IN_FLIGHT = {
    "statusCode": 429,
    "reason": "TOO_MANY_JOBS_IN_FLIGHT",
    "message": "This account already has 2 heavy jobs queued or running, its limit.",
    "limit": {"load": "heavy", "jobsInFlight": 2, "maxJobsInFlight": 2},
}


def test_too_many_jobs_in_flight_waits_its_retry_after_then_starts(no_real_sleep: list[float]) -> None:
    api = FakeAPI(ok(IN_FLIGHT, 429, {"retry-after": "30"}), ok(DONE))
    client_for(api).convert(SAMPLE, to="webp")
    assert no_real_sleep == [30.0]
    assert len(api.requests) == 2


def test_too_many_jobs_in_flight_says_which_cap_once_retries_run_out() -> None:
    api = FakeAPI(*(ok(IN_FLIGHT, 429, {"retry-after": "5"}) for _ in range(3)))
    with pytest.raises(RateLimitError) as caught:
        client_for(api).operations.run("merge", files=[SAMPLE, SAMPLE])
    assert caught.value.reason == "TOO_MANY_JOBS_IN_FLIGHT"
    assert caught.value.retry_after == 5.0
    assert caught.value.limit == {"load": "heavy", "jobsInFlight": 2, "maxJobsInFlight": 2}
    assert len(api.requests) == 3


def test_operations_list_needs_no_key() -> None:
    operation = {"name": "merge", "accepts": ["pdf"], "multipleFiles": True, "options": ["order"], "load": "standard"}
    api = FakeAPI(ok({"operations": [operation]}))
    assert client_for(api).operations.list() == [operation]
    assert api.requests[0].url.path == "/v1/operations"
    assert "x-api-key" not in api.requests[0].headers


def test_operations_run_merges_files_in_order_and_waits() -> None:
    api = FakeAPI(
        ok({"statusCode": 202, "status": "processing", "fileId": "m1", "statusUrl": "/v1/jobs/m1"}, 202),
        ok({**DONE, "fileId": "m1", "fileName": "merged.pdf"}),
    )
    merged = client_for(api).operations.run(
        "merge", files=[("b.pdf", b"%PDF-b"), SAMPLE], options={"order": "2,1"}, poll_interval=0
    )
    assert merged.file_name == "merged.pdf"
    sent = api.requests[0]
    assert sent.url.path == "/v1/operations/merge"
    assert sent.headers["x-api-key"] == "ak_test"
    body = form_of(sent)
    assert body.index(b'name="files"; filename="b.pdf"') < body.index(b'name="files"; filename="sample.png"')
    assert b'name="order"\r\n\r\n2,1' in body
    assert body.index(b'name="order"') < body.index(b'name="files"')
    assert api.requests[1].url.path == "/v1/jobs/m1"


def test_remove_metadata_hands_back_its_report_at_once_or_after_a_wait() -> None:
    field = {"name": "GPSPosition", "label": "GPS Position", "value": "51.5 N, 0.1 W"}
    report = {"removed": [{"kind": "location", "count": 1, "fields": [field]}], "left": [], "truncated": False}
    accepted = {"statusCode": 202, "status": "processing", "fileId": "f1", "statusUrl": "/v1/jobs/f1"}
    for replies in ([ok({**DONE, "data": report})], [ok(accepted, 202), ok({**DONE, "data": report})]):
        clean = client_for(FakeAPI(*replies)).operations.run("remove-metadata", file=SAMPLE, poll_interval=0)
        assert clean.data == report
        assert clean.to_dict()["data"] == report


def test_operations_run_sends_one_file_as_file_and_reads_a_failure_like_convert() -> None:
    api = FakeAPI(ok({"statusCode": 422, "status": "failed", "fileId": "o1", "reason": "PDF_ENCRYPTED"}, 422))
    with pytest.raises(ConversionFailedError) as caught:
        client_for(api).operations.run("ocr", file=b"png bytes", filename="scan.png", options={"language": "deu"})
    assert caught.value.reason == "PDF_ENCRYPTED"
    body = form_of(api.requests[0])
    assert b'name="file"; filename="scan.png"' in body
    assert b'name="language"\r\n\r\ndeu' in body
    assert len(api.requests) == 1


def test_operations_run_refuses_a_bad_name_or_files_before_sending() -> None:
    client = client_for(FakeAPI())
    for name in ("../jobs", "Merge", "", "merge/x"):
        with pytest.raises(NovitoraError, match="not an operation"):
            client.operations.run(name, file=SAMPLE)
    with pytest.raises(NovitoraError, match="at least one file"):
        client.operations.run("merge", files=[])
    with pytest.raises(NovitoraError, match="a list of files"):
        client.operations.run("merge", files=str(SAMPLE))  # type: ignore[arg-type]
    with pytest.raises(NovitoraError, match="not both"):
        client.operations.run("merge", file=SAMPLE, files=[SAMPLE])
    with pytest.raises(NovitoraError, match="file= for one file"):
        client.operations.run("merge")


def test_webhooks_create_sends_json_once_and_list_delete_deliveries_call_their_endpoints() -> None:
    created = {"id": "we_0123456789abcdef", "url": "https://hooks.example/n", "secret": "whsec_example"}
    endpoint = {k: v for k, v in created.items() if k != "secret"}
    delivery = {"endpointId": endpoint["id"], "eventId": "evt_f1", "attempt": 1, "statusCode": 200}
    api = FakeAPI(
        ok(created, 201),
        ok({"data": [endpoint]}),
        ok({"data": [delivery]}),
        httpx.Response(204),
    )
    client = client_for(api)
    assert client.webhooks.create("https://hooks.example/n", events="job.failed", description="Builds") == created
    assert client.webhooks.list() == [endpoint]
    assert client.webhooks.deliveries(limit=20) == [delivery]
    assert client.webhooks.delete("we_0123456789abcdef") is None
    first = api.requests[0]
    assert first.headers["content-type"] == "application/json"
    assert json.loads(first.content) == {
        "url": "https://hooks.example/n",
        "events": ["job.failed"],
        "description": "Builds",
    }
    assert [f"{r.method} {r.url.path}{'?' + r.url.query.decode() if r.url.query else ''}" for r in api.requests] == [
        "POST /v1/webhooks",
        "GET /v1/webhooks",
        "GET /v1/webhooks/deliveries?limit=20",
        "DELETE /v1/webhooks/we_0123456789abcdef",
    ]
    assert all(r.headers["x-api-key"] == "ak_test" for r in api.requests)

    api = FakeAPI(ok({"statusCode": 500, "message": "boom"}, 500))
    with pytest.raises(InternalServerError):
        client_for(api).webhooks.create("https://hooks.example/n")
    assert len(api.requests) == 1

    queued = {"status": "queued", "deliveryId": "d1", "eventId": "evt_f1", "fileId": "f1", "attempt": 2}
    api = FakeAPI(ok(queued, 202))
    assert client_for(api).webhooks.resend_delivery("d/1") == queued
    assert (api.requests[0].method, api.requests[0].url.raw_path) == ("POST", b"/v1/webhooks/deliveries/d%2F1/resend")
    api = FakeAPI(ok({"statusCode": 500, "message": "boom"}, 500))
    with pytest.raises(InternalServerError):
        client_for(api).webhooks.resend_delivery("d1")
    assert len(api.requests) == 1


async def test_the_async_client_has_operations_webhooks_and_file_url_too() -> None:
    queued = {"status": "queued", "deliveryId": "d1", "eventId": "evt_f1", "fileId": "f1", "attempt": 2}
    api = FakeAPI(
        ok({"operations": []}),
        ok({**DONE, "fileId": "m1"}),
        ok({"id": "we_0123456789abcdef", "secret": "whsec_x"}, 201),
        ok({"data": []}),
        ok({"data": []}),
        ok(queued, 202),
        httpx.Response(204),
        ok(DONE),
        ok({"statusCode": 400, "reason": "URL_EMPTY", "message": "Empty."}, 400),
        ok(IN_FLIGHT, 429, {"retry-after": "0"}),
        ok(DONE),
    )
    client = async_client_for(api)
    assert await client.operations.list() == []
    merged = await client.operations.run("merge", files=[SAMPLE, SAMPLE])
    assert isinstance(merged, novitora.AsyncConversion)
    assert (await client.webhooks.create("https://hooks.example/n"))["secret"] == "whsec_x"
    assert await client.webhooks.list() == []
    assert await client.webhooks.deliveries() == []
    assert await client.webhooks.resend_delivery("d1") == queued
    await client.webhooks.delete("we_0123456789abcdef")
    await client.convert(file_url="https://files.example/a.png", to="webp")
    with pytest.raises(novitora.FileImportError):
        await client.convert(file_url="https://files.example/b.png", to="webp")
    await client.convert(SAMPLE, to="webp")
    assert [r.url.path for r in api.requests][-2:] == ["/v1/convert/png/webp", "/v1/convert/png/webp"]


def test_credits_retrieve_returns_wallet_handles_404_and_retries_idempotently() -> None:
    wallet = {"wallet": "api", "balance": 42, "topUpUrl": "https://novitora.com/account/api-keys"}
    api = FakeAPI(ok(wallet))
    assert client_for(api).credits.retrieve() == wallet
    assert (api.requests[0].method, api.requests[0].url.path) == ("GET", "/v1/credits")
    assert api.requests[0].headers["x-api-key"] == "ak_test"

    not_found = FakeAPI(
        ok(
            {"statusCode": 404, "status": "FAILED", "error": "Not Found", "message": "This key has no API wallet"},
            404,
            {"cf-ray": "ray-wallet"},
        )
    )
    with pytest.raises(NotFoundError) as caught:
        client_for(not_found).credits.retrieve()
    assert caught.value.status_code == 404
    assert caught.value.request_id == "ray-wallet"
    assert str(caught.value) == "404 This key has no API wallet"
    assert len(not_found.requests) == 1  # 404 is never retried

    keyless_api = FakeAPI()
    keyless = Novitora(api_key="", base_url=BASE, http_client=httpx.Client(transport=httpx.MockTransport(keyless_api)))
    with pytest.raises(NovitoraError, match="NOVITORA_API_KEY"):
        keyless.credits.retrieve()
    assert keyless_api.requests == []

    retried = FakeAPI(
        ok({"statusCode": 503, "message": "Your credits could not be read just now."}, 503, {"retry-after": "0"}),
        httpx.ConnectError("reset"),
        ok(wallet),
    )
    assert client_for(retried).credits.retrieve() == wallet
    assert len(retried.requests) == 3
    assert all(r.headers["x-api-key"] == "ak_test" for r in retried.requests)


async def test_the_async_client_reads_credits_handles_404_and_retries_idempotently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(novitora._client.asyncio, "sleep", fake_sleep)  # pyright: ignore[reportPrivateUsage]

    wallet = {"wallet": "api", "balance": 19, "topUpUrl": "https://novitora.com/account/api-keys"}
    api = FakeAPI(ok(wallet))
    assert await async_client_for(api).credits.retrieve() == wallet
    assert (api.requests[0].method, api.requests[0].url.path) == ("GET", "/v1/credits")
    assert api.requests[0].headers["x-api-key"] == "ak_test"

    not_found = FakeAPI(
        ok(
            {"statusCode": 404, "status": "FAILED", "error": "Not Found", "message": "This key has no API wallet"},
            404,
        )
    )
    with pytest.raises(NotFoundError) as caught:
        await async_client_for(not_found).credits.retrieve()
    assert caught.value.status_code == 404
    assert len(not_found.requests) == 1

    keyless_api = FakeAPI()
    keyless = AsyncNovitora(
        api_key="", base_url=BASE, http_client=httpx.AsyncClient(transport=httpx.MockTransport(keyless_api))
    )
    with pytest.raises(NovitoraError, match="NOVITORA_API_KEY"):
        await keyless.credits.retrieve()
    assert keyless_api.requests == []

    retried = FakeAPI(
        ok({"statusCode": 503, "message": "busy"}, 503, {"retry-after": "0"}),
        httpx.ConnectError("reset"),
        ok(wallet),
    )
    assert await async_client_for(retried).credits.retrieve() == wallet
    assert len(retried.requests) == 3
    assert len(slept) == 2
    assert all(r.headers["x-api-key"] == "ak_test" for r in retried.requests)


# Signed by the API's webhook signer and checked with openssl.
SECRET = "whsec_test_0123456789abcdefABCDEF"
T = 1765000000
BODY = (
    '{"id":"evt_f_ab12","type":"job.completed","createdAt":"2025-12-06T05:46:40.000Z","data":{"fileId":"f_ab12",'
    '"status":"completed","fileName":"report.pdf","downloadLink":"https://files.example/f_ab12",'
    '"downloadExpiresAt":"2025-12-06T06:46:40.000Z"}}'
)
V1 = "de3572aec22108d44b91632062c12ae066ad36105ebd40c487d8759e5b7de7c4"
HEADER = f"t={T},v1={V1}"


def test_verify_webhook_returns_the_event_for_a_signature_the_api_made() -> None:
    event = novitora.verify_webhook(BODY, HEADER, SECRET, now=T + 10)
    assert (event["id"], event["type"], event["data"]["fileId"]) == ("evt_f_ab12", "job.completed", "f_ab12")
    for raw in (BODY.encode(), bytearray(BODY.encode()), memoryview(BODY.encode())):
        assert novitora.verify_webhook(raw, HEADER, SECRET, now=T)["id"] == "evt_f_ab12"


def test_verify_webhook_accepts_any_matching_signature() -> None:
    rotated = f"t={T}, v1={'0' * 64}, v1={V1.upper()}"
    assert novitora.verify_webhook(BODY, rotated, SECRET, now=T)["id"] == "evt_f_ab12"


def test_verify_webhook_refuses_a_changed_body_a_wrong_secret_and_an_old_timestamp() -> None:
    refused = novitora.WebhookVerificationError
    with pytest.raises(refused, match="No signature matches"):
        novitora.verify_webhook(BODY.replace("report.pdf", "other.pdf"), HEADER, SECRET, now=T)
    with pytest.raises(refused, match="No signature matches"):
        novitora.verify_webhook(BODY, HEADER, SECRET + "x", now=T)
    with pytest.raises(refused, match="301 s from now"):
        novitora.verify_webhook(BODY, HEADER, SECRET, now=T + 301)
    with pytest.raises(refused):
        novitora.verify_webhook(BODY, HEADER, SECRET, now=T - 301)
    assert novitora.verify_webhook(BODY, HEADER, SECRET, now=T + 301, tolerance=600)["id"] == "evt_f_ab12"
    with pytest.raises(refused, match="No signature matches"):
        novitora.verify_webhook(BODY, f"t={T + 1},v1={V1}", SECRET, now=T)


@pytest.mark.parametrize(
    "header",
    [
        None,
        "",
        f"v1={V1}",
        f"t={T}",
        f"t=soon,v1={V1}",
        f"t={T},v1={V1[1:]}",
        f"t=١٢,v1={V1}",
        f"t={T}=999,v1={V1}",
        f"t={T},v1={V1}=junk",
    ],
)
def test_verify_webhook_refuses_a_missing_or_malformed_header(header: str | None) -> None:
    with pytest.raises(novitora.WebhookVerificationError):
        novitora.verify_webhook(BODY, header, SECRET, now=T)


def test_verify_webhook_refuses_a_parsed_body_and_an_empty_secret() -> None:
    # What a framework hands over for a request it could not read is the sender's choice, so it is a 400.
    parsed_bodies: tuple[object, ...] = (json.loads(BODY), {}, None)
    for parsed in parsed_bodies:
        with pytest.raises(novitora.WebhookVerificationError, match="raw request body"):
            novitora.verify_webhook(parsed, HEADER, SECRET, now=T)  # type: ignore[arg-type]
    with pytest.raises(NovitoraError, match="secret"):
        novitora.verify_webhook(BODY, HEADER, "", now=T)


def _signed(raw: str) -> str:
    digest = hmac.new(SECRET.encode(), f"{T}.{raw}".encode(), hashlib.sha256).hexdigest()
    return f"t={T},v1={digest}"


def test_verify_webhook_refuses_a_signed_body_that_is_not_a_json_object() -> None:
    assert _signed(BODY) == HEADER
    for raw in ("[1]", "null"):
        with pytest.raises(novitora.WebhookVerificationError, match="not a webhook event"):
            novitora.verify_webhook(raw, _signed(raw), SECRET, now=T)
    for raw in ("{", "\ufeff" + BODY):
        with pytest.raises(novitora.WebhookVerificationError, match="not JSON"):
            novitora.verify_webhook(raw, _signed(raw), SECRET, now=T)


def test_verify_webhook_counts_the_tolerance_in_whole_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(novitora._webhooks.time, "time", lambda: T + 300.9)  # pyright: ignore[reportPrivateUsage]
    assert novitora.verify_webhook(BODY, HEADER, SECRET)["id"] == "evt_f_ab12"
    monkeypatch.setattr(novitora._webhooks.time, "time", lambda: T + 301.0)  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(novitora.WebhookVerificationError, match="301 s from now"):
        novitora.verify_webhook(BODY, HEADER, SECRET)


def test_reserved_option_names_are_refused() -> None:
    api = FakeAPI()
    with pytest.raises(NovitoraError, match="not a conversion option"):
        client_for(api).convert(SAMPLE, to="webp", options={"webhookUrl": "https://other.example/h"})  # type: ignore[arg-type]
    assert api.requests == []


def test_download_rejects_redirects_and_wraps_transport_errors_without_truncating(tmp_path: Path) -> None:
    target = tmp_path / "existing.webp"
    target.write_bytes(b"keep")

    api_302 = FakeAPI(ok(DONE), httpx.Response(302, headers={"location": "https://other.example/x"}))
    conv = client_for(api_302).convert(SAMPLE, to="webp")
    with pytest.raises(NovitoraError, match="answered 302"):
        conv.save(target)
    assert target.read_bytes() == b"keep"

    api_timeout = FakeAPI(ok(DONE), httpx.ReadTimeout("slow"))
    conv2 = client_for(api_timeout).convert(SAMPLE, to="webp")
    with pytest.raises(APITimeoutError):
        conv2.save(target)
    assert target.read_bytes() == b"keep"

    fresh = tmp_path / "saved.webp"
    plain = tmp_path / "plain.webp"
    plain.write_bytes(b"x")
    api_ok = FakeAPI(ok(DONE), httpx.Response(200, content=b"webp-bytes"))
    client_for(api_ok).convert(SAMPLE, to="webp").save(fresh)
    assert fresh.read_bytes() == b"webp-bytes"
    assert (fresh.stat().st_mode & 0o777) == (plain.stat().st_mode & 0o777)


async def test_async_download_rejects_redirects_and_wraps_timeout(tmp_path: Path) -> None:
    target = tmp_path / "async.webp"
    target.write_bytes(b"keep")
    api = FakeAPI(ok(DONE), httpx.Response(302, headers={"location": "https://other.example/x"}))
    conv = await async_client_for(api).convert(SAMPLE, to="webp")
    with pytest.raises(NovitoraError, match="answered 302"):
        await conv.save(target)
    assert target.read_bytes() == b"keep"


def test_verify_webhook_rejects_lone_surrogate_str() -> None:
    with pytest.raises(novitora.WebhookVerificationError, match="UTF-8"):
        novitora.verify_webhook("\ud800", HEADER, SECRET, now=T)
    with pytest.raises(NovitoraError, match="UTF-8"):
        novitora.verify_webhook(BODY, HEADER, "\ud800", now=T)
