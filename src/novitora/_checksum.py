# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""SHA-256 checksums for uploads and downloads (``sha256``, ``sha256_parts``, RFC 9530 digests)."""

from __future__ import annotations

import base64
import binascii
import hashlib
import re
from typing import Any, Mapping, Optional, Sequence

REPR_DIGEST = re.compile(r"(?:^|,)\s*sha-256=:([A-Za-z0-9+/]{43}=):\s*(?=,|$)")


def hex_sha256(value: object) -> Optional[str]:
    """A SHA-256 checksum from an API object, or None when absent."""
    if not isinstance(value, str):
        return None
    text = value.strip().lower()
    return text or None


def content_digest(digest: bytes) -> str:
    """RFC 9530 ``Content-Digest`` header value for a 32-byte SHA-256 digest."""
    return f"sha-256=:{base64.b64encode(digest).decode('ascii')}:"


def repr_digest(header: Optional[str]) -> Optional[str]:
    """The SHA-256 hex digest from an RFC 9530 ``Repr-Digest`` header, or None when absent."""
    if not header:
        return None
    found = REPR_DIGEST.search(header)
    if not found:
        return None
    try:
        raw = base64.b64decode(found[1], validate=True)
    except (binascii.Error, ValueError):
        return None
    return raw.hex() if len(raw) == 32 else None


def parts_sha256(digests: Sequence[bytes]) -> str:
    """The SHA-256 hex digest of concatenated 32-byte part digests, in part order."""
    return hashlib.sha256(b"".join(digests)).hexdigest()


def has_checksum(uploaded: Mapping[str, Any]) -> bool:
    """Whether the API object carries a checksum field to verify."""
    return hex_sha256(uploaded.get("sha256")) is not None or hex_sha256(uploaded.get("sha256_parts")) is not None


def matches_file(
    uploaded: Mapping[str, Any],
    whole: Optional[bytes],
    parts: Optional[Sequence[bytes]],
    size: Optional[int] = None,
) -> bool:
    """Whether a ``FileObject`` from the API matches our locally computed checksums.

    Falls back to comparing ``size`` when the server did not include a comparable checksum.
    """
    server_sha = hex_sha256(uploaded.get("sha256"))
    server_parts = hex_sha256(uploaded.get("sha256_parts"))
    if server_sha is not None and whole is not None:
        return server_sha == whole.hex()
    if server_parts is not None and parts is not None:
        return server_parts == parts_sha256(parts)
    if size is not None and isinstance(uploaded.get("size"), int):
        return uploaded["size"] == size
    return True
