# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import sys
from typing import Any, Dict

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from novitora import NovitoraError, WebhookVerificationError, verify_webhook

NOW = 1_798_000_000
ID = "evt_1"
BODY = json.dumps({"id": ID, "type": "job.succeeded", "data": {"id": "job_1", "note": "ж"}}, ensure_ascii=False)
PRIVATE = Ed25519PrivateKey.generate()


def text_of(data: bytes) -> str:
    return base64.b64encode(data).decode()


def secret_of(text: str) -> str:
    return f"whsec_{text_of(text.encode())}"


def v1(secret: str, body: str = BODY, time: int = NOW) -> str:
    key = base64.b64decode(secret[6:])
    return f"v1,{text_of(hmac.new(key, f'{ID}.{time}.{body}'.encode(), hashlib.sha256).digest())}"


def v2a(endpoint: str) -> str:
    return f"v2a,{text_of(PRIVATE.sign(hashlib.sha256(f'{endpoint}.{ID}.{NOW}.{BODY}'.encode()).digest()))}"


def headers(signature: str, time: object = NOW) -> Dict[str, str]:
    return {"Webhook-Id": ID, "webhook-timestamp": str(time), "webhook-signature": signature}


SECRET = secret_of("a secret of one webhook")
PUBLIC = f"whpk_{text_of(PRIVATE.public_key().public_bytes_raw())}"
OTHER = f"whpk_{text_of(Ed25519PrivateKey.generate().public_key().public_bytes_raw())}"
OLD = [v1(secret_of(f"old {i}")) for i in range(5)]


@pytest.mark.parametrize(
    ("given", "options"),
    [
        pytest.param(headers(v1(SECRET)), {"secret": SECRET}, id="the secret"),
        pytest.param(headers(" ".join([*OLD, v1(SECRET)])), {"secret": SECRET}, id="the last of six signatures"),
        pytest.param(headers(f"{v1(SECRET)} {v2a('wh_1')}"), {"secret": [secret_of("new"), SECRET]}, id="two secrets"),
        pytest.param(
            headers(f"v1,AAAA {v2a('wh_1')}"), {"public_keys": [OTHER, PUBLIC], "endpoint_id": "wh_1"}, id="public key"
        ),
        pytest.param(headers(v2a("wh_1")), {"public_keys": PUBLIC, "endpoint_id": "wh_1"}, id="a public key as text"),
    ],
)
def test_lets_in(given: Dict[str, str], options: Dict[str, Any]) -> None:
    event = verify_webhook(BODY, given, now=NOW, **options)
    assert event["data"]["id"] == "job_1"
    assert verify_webhook(BODY.encode(), given, now=NOW, **options) == event


@pytest.mark.parametrize("other", [{}, {"id": None}, {"id": ""}, {"id": "evt_2"}])
def test_gives_the_id_of_the_header_whatever_the_body_says(other: Dict[str, Any]) -> None:
    body = json.dumps({**other, "type": "job.succeeded", "data": {"id": "job_1"}})
    event = verify_webhook(body, headers(v1(SECRET, body)), secret=SECRET, now=NOW)
    assert event == {"id": ID, "type": "job.succeeded", "data": {"id": "job_1"}}


@pytest.mark.parametrize(
    ("body", "given", "options"),
    [
        pytest.param(BODY, headers(v1(secret_of("wrong"))), {}, id="another secret"),
        pytest.param(BODY.replace("job_1", "job_2"), headers(v1(SECRET)), {}, id="a changed body"),
        pytest.param(BODY, headers(v1(SECRET, time=NOW - 360), NOW - 360), {}, id="six minutes old"),
        pytest.param(BODY, headers(v1(SECRET, time=NOW - 360)), {}, id="a changed time"),
        pytest.param(
            BODY,
            headers(v2a("wh_2")),
            {"secret": None, "public_keys": [PUBLIC], "endpoint_id": "wh_1"},
            id="another webhook",
        ),
        pytest.param(BODY, headers(""), {}, id="no signature"),
        pytest.param(BODY, headers(v1(SECRET), "1e9"), {}, id="a time that is none"),
        pytest.param({}, headers(v1(SECRET)), {}, id="a body that somebody parsed"),
        pytest.param(BODY, headers("v1,%%% v2a,%%% v1a,x v1,ж"), {}, id="no base64"),
    ],
)
def test_refuses(body: Any, given: Dict[str, str], options: Dict[str, Any]) -> None:
    settings: Dict[str, Any] = {"now": NOW, "secret": SECRET, **options}
    with pytest.raises(WebhookVerificationError):
        verify_webhook(body, given, **settings)


def test_a_missing_package_is_said_whatever_the_call_brings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, Ed25519PrivateKey.__module__, None)
    for signature in (v2a("wh_1"), v1(SECRET)):
        with pytest.raises(NovitoraError, match=r"novitora\[public-keys\]"):
            verify_webhook(BODY, headers(signature), public_keys=[PUBLIC], endpoint_id="wh_1", now=NOW)


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"secret": ""},
        {"secret": "abc"},
        {"public_keys": [PUBLIC]},
        {"public_keys": ["x"], "endpoint_id": "wh_1"},
        # With these, an old call would pass.
        {"secret": SECRET, "tolerance": math.nan},
        {"secret": SECRET, "tolerance": math.inf},
        {"secret": SECRET, "tolerance": -1},
        {"secret": SECRET, "tolerance": "300"},
        {"secret": SECRET, "tolerance": False},
        {"secret": SECRET, "now": math.nan},
    ],
)
def test_a_mistake_in_the_setup_is_no_false_call(options: Dict[str, Any]) -> None:
    settings: Dict[str, Any] = {"now": NOW, **options}
    with pytest.raises(NovitoraError) as caught:
        verify_webhook(BODY, headers(v1(SECRET)), **settings)
    assert not isinstance(caught.value, WebhookVerificationError)
