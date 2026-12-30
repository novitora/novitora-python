# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import math
import re
import time
from typing import TYPE_CHECKING, Any, List, Mapping, Optional, Sequence, Union, cast

from ._errors import NovitoraError, WebhookVerificationError
from ._runners import without_our_way
from ._steps import is_number

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    from .types import WebhookEvent

MOST_SIGNATURES = 20


def verify_webhook(
    body: Union[str, bytes, bytearray, memoryview],
    headers: Mapping[str, str],
    *,
    secret: Union[str, Sequence[str], None] = None,
    public_keys: Union[str, Sequence[str], None] = None,
    endpoint_id: Optional[str] = None,
    tolerance: float = 300,
    now: Optional[float] = None,
) -> WebhookEvent:
    """Checks that a call to your webhook came from Novitora, and gives its event.

    Raises ``WebhookVerificationError`` when it did not: answer 400 and do nothing else. The same event can come twice,
    so skip an ``id`` you have had.

    >>> event = verify_webhook(request.get_data(), request.headers, secret=secret)
    >>> if event["type"] == "job.succeeded":
    ...     print(event["data"]["download_url"])

    :param body: The body as it arrived, before anything parses it.
    :param headers: The headers of the call. Upper or lower case does not matter.
    :param secret: The webhook's secret (``whsec_…``), or several while you change it.
    :param public_keys: Instead of a secret: the list in ``webhooks.public_keys()["public_keys"]``. One that fits is
        enough. Needs ``pip install "novitora[public-keys]"``.
    :param endpoint_id: Goes with ``public_keys``: the webhook's id, or ``webhook_endpoint_id`` of ``account.get()`` for
        a job's own ``webhook_url``.
    :param tolerance: Seconds the call may be old, or early: 0 or more. Leave it out: each try is signed with the time
        it goes out, also one that comes hours later or by hand, so the 300 fit all of them. With more, somebody who has
        seen an old call can send it to you again.
    :param now: The time in Unix seconds, for tests.
    """
    try:
        return _checked(body, headers, secret, public_keys, endpoint_id, tolerance, now)
    except Exception as error:
        found = error
    # Anybody can send a false call, and many programs log the variables of an error: here the secret would be one.
    del secret, headers, body
    raise without_our_way(found)


def _checked(
    body: Union[str, bytes, bytearray, memoryview],
    headers: Mapping[str, str],
    secret: Union[str, Sequence[str], None],
    public_keys: Union[str, Sequence[str], None],
    endpoint_id: Optional[str],
    tolerance: float,
    now: Optional[float],
) -> WebhookEvent:
    clock = time.time() if now is None else now
    # With "not a number" every comparison is false, so an old call would pass.
    if not (is_number(clock) and is_number(tolerance) and math.isfinite(clock) and 0 <= tolerance < math.inf):
        raise NovitoraError("tolerance is a number of seconds, 0 or more, and now is a time in Unix seconds.")
    secrets = [secret] if isinstance(secret, str) else list(secret or ())
    public_keys = [public_keys] if isinstance(public_keys, str) else public_keys or ()
    if not secrets and not public_keys:
        raise NovitoraError("verify_webhook() needs the webhook's `secret`, or `public_keys` with `endpoint_id`.")
    if public_keys and not endpoint_id:
        raise NovitoraError(
            "With `public_keys`, verify_webhook() needs `endpoint_id`: a call for another webhook would pass too."
        )
    # A key of ours that is wrong is a mistake in the setup, not a false call: it has to be seen, not answered with 400.
    hmac_keys = [decode(one[6:]) if one.startswith("whsec_") else None for one in secrets]
    if not all(hmac_keys):
        raise NovitoraError("A webhook secret starts with whsec_ and is copied whole.")
    verify_keys = [public_key_of(one) for one in public_keys]

    given = cast(object, body)
    if isinstance(given, str):
        raw = given.encode(errors="surrogatepass")
    elif isinstance(given, (bytes, bytearray, memoryview)):
        raw = bytes(cast(bytes, given))
    else:
        raise WebhookVerificationError(
            "Give verify_webhook() the body as it arrived, as text or bytes, before anything parses it as JSON."
        )
    id = header_in(headers, "webhook-id")
    sent = header_in(headers, "webhook-timestamp")
    signatures = header_in(headers, "webhook-signature").split()[:MOST_SIGNATURES]
    if not re.fullmatch(r"[0-9]{1,12}", sent):
        raise WebhookVerificationError("The webhook-timestamp header is no time.")
    if abs(clock - int(sent)) > tolerance:
        raise WebhookVerificationError("The call is too old, or this server's clock is wrong.")

    good = False
    text = f"{id}.{sent}.".encode(errors="surrogatepass") + raw
    for key in hmac_keys:
        expected = hmac.new(cast(bytes, key), text, hashlib.sha256).digest()
        for value in values_of(signatures, "v1,"):
            good = hmac.compare_digest(expected, value) or good
    if verify_keys:
        digest = hashlib.sha256(f"{endpoint_id}.".encode() + text).digest()
        for key in verify_keys:
            for value in values_of(signatures, "v2a,"):
                good = fits(key, value, digest) or good
    if not good:
        raise WebhookVerificationError("No signature of this call fits.")

    try:
        event = json.loads(raw)
    except ValueError as error:
        raise WebhookVerificationError("The body of the call is no event.") from error
    if not isinstance(event, dict):
        raise WebhookVerificationError("The body of the call is no event.")
    # The id that counts is the one in the header.
    return cast(Any, {**event, "id": id})


def header_in(headers: Mapping[str, str], name: str) -> str:
    for key, value in headers.items():
        if key.lower() == name and isinstance(cast(object, value), str) and value:
            return value
    raise WebhookVerificationError(f"The call has no {name} header.")


def values_of(signatures: List[str], kind: str) -> List[bytes]:
    return [value for one in signatures if one.startswith(kind) and (value := decode(one[len(kind) :]))]


def decode(text: str) -> Optional[bytes]:
    try:
        return base64.b64decode(text + "=" * (-len(text) % 4), validate=True)
    except (binascii.Error, ValueError):
        return None


def public_key_of(text: str) -> Ed25519PublicKey:
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    except ImportError as error:
        raise NovitoraError('Public keys need one more package: pip install "novitora[public-keys]".') from error
    key = decode(text[5:]) if text.startswith("whpk_") else None
    if key is None or len(key) != 32:
        raise NovitoraError("A public key starts with whpk_ and is copied whole.")
    return Ed25519PublicKey.from_public_bytes(key)


def fits(key: Ed25519PublicKey, signature: bytes, digest: bytes) -> bool:
    from cryptography.exceptions import InvalidSignature

    try:
        key.verify(signature, digest)
    except InvalidSignature:
        return False
    return True
