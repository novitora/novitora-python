# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501

from __future__ import annotations

import hashlib
import hmac
import json
import re
import sys
import time
from typing import List, Optional, Union, cast

from ._errors import NovitoraError, WebhookVerificationError

if sys.version_info >= (3, 11):
    from typing import Literal, Required, TypedDict
else:
    from typing_extensions import Literal, Required, TypedDict

__all__ = [
    "WEBHOOK_SIGNATURE_HEADER",
    "WEBHOOK_TOLERANCE",
    "WebhookEvent",
    "WebhookEventData",
    "verify_webhook",
]

WEBHOOK_TOLERANCE = 300
"""Seconds a signature's timestamp may differ from now before ``verify_webhook()`` refuses it: the API's 5 minutes."""

WEBHOOK_SIGNATURE_HEADER = "X-Novitora-Signature"
"""The header that carries a webhook's signature: ``t=<unix seconds>,v1=<hex HMAC-SHA256>``."""

_TIMESTAMP = re.compile(r"[0-9]{1,12}")
_SIGNATURE = re.compile(r"[0-9a-fA-F]{64}")


class WebhookEventData(TypedDict, total=False):
    """The job the event is about. A completed job has ``fileName``, ``downloadLink`` and ``downloadExpiresAt``;
    a failed one has ``reason`` and ``message``."""

    fileId: Required[str]
    status: Required[Literal["completed", "failed"]]
    fileName: str
    downloadLink: str
    downloadExpiresAt: str
    reason: str
    message: str


class WebhookEvent(TypedDict):
    """What a webhook request carries. ``id`` stays the same when a delivery is retried."""

    id: str
    type: Literal["job.completed", "job.failed"]
    createdAt: str
    data: WebhookEventData


def verify_webhook(
    raw_body: Union[str, bytes, bytearray, memoryview],
    header: Optional[str],
    secret: str,
    *,
    tolerance: float = WEBHOOK_TOLERANCE,
    now: Optional[float] = None,
) -> WebhookEvent:
    """Checks that a webhook request came from Novitora and returns its event.

    Pass the raw body exactly as it arrived, the ``X-Novitora-Signature`` header and the endpoint's secret
    (``whsec_...``, from ``webhooks.create()``) or the job's ``webhook_secret``. Raises
    ``WebhookVerificationError`` when the request must be refused: answer it with 400 and do not act on it.
    Deliveries can repeat, so skip an event whose ``id`` you have already handled.

    >>> event = verify_webhook(request.body, request.headers.get("x-novitora-signature"), secret)
    >>> if event["type"] == "job.completed":
    ...     print(event["data"]["downloadLink"])
    """
    # Typed callers cannot pass anything else, but a parsed dict from an untyped one must fail loudly.
    given, given_secret, given_header = cast(object, raw_body), cast(object, secret), cast(object, header)
    if not isinstance(given_secret, str) or not given_secret:
        raise NovitoraError("Pass verify_webhook() the endpoint's or the job's webhook secret.")
    if isinstance(given, str):
        try:
            body = given.encode("utf-8")
        except UnicodeEncodeError as error:
            raise WebhookVerificationError("The raw request body is not valid UTF-8.") from error
    elif isinstance(given, (bytes, bytearray)):
        body = bytes(given)
    elif isinstance(given, memoryview):
        body = given.tobytes()
    else:
        # A verification error, so a receiver answers 400: what a framework hands over for a request it could not
        # read is the sender's choice, not the receiver's code.
        raise WebhookVerificationError(
            "Pass verify_webhook() the raw request body as str or bytes, before any JSON parsing: a parsed and "
            "re-serialised body no longer matches its signature."
        )
    if not isinstance(given_header, str) or not given_header.strip():
        raise WebhookVerificationError("The request has no X-Novitora-Signature header.")

    timestamp: Optional[int] = None
    signatures: List[str] = []
    for part in given_header.split(","):
        key, _, value = part.strip().partition("=")
        if key == "t" and _TIMESTAMP.fullmatch(value):
            timestamp = int(value)
        elif key == "v1" and _SIGNATURE.fullmatch(value):
            signatures.append(value.lower())
    if timestamp is None or not signatures:
        raise WebhookVerificationError("The X-Novitora-Signature header is not t=<seconds>,v1=<signature>.")

    # Whole seconds, like the header's timestamp, so the edge of the tolerance is the same in every client.
    current = int(time.time()) if now is None else now
    if abs(current - timestamp) > tolerance:
        raise WebhookVerificationError(
            f"The signature's timestamp is {round(abs(current - timestamp))} s from now, "
            f"more than the {tolerance:g} s allowed."
        )

    try:
        secret_bytes = secret.encode("utf-8")
    except UnicodeEncodeError as error:
        raise NovitoraError("The webhook secret is not valid UTF-8.") from error
    expected = hmac.new(secret_bytes, f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    # Every signature is compared, not only until the first match, so the time taken says nothing either.
    matched = False
    for signature in signatures:
        matched = hmac.compare_digest(signature, expected) or matched
    if not matched:
        raise WebhookVerificationError("No signature matches this body and secret.")

    try:
        event = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        raise WebhookVerificationError("The signed body is not JSON.") from error
    if not isinstance(event, dict):
        raise WebhookVerificationError("The signed body is not a webhook event.")
    return cast(WebhookEvent, event)
