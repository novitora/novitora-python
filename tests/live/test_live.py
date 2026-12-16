# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Calls the production API. Runs only with NOVITORA_API_KEY set: `uv run pytest -m live tests/live`."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from novitora import AsyncNovitora, AuthenticationError, Conversion, NotFoundError, Novitora

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(not os.environ.get("NOVITORA_API_KEY"), reason="needs NOVITORA_API_KEY"),
]

SAMPLE = Path(__file__).parent.parent / "fixtures" / "sample.png"


def is_webp(data: bytes) -> bool:
    return data[:4] == b"RIFF" and data[8:12] == b"WEBP"


def test_formats_lists_png_to_webp() -> None:
    with Novitora() as client:
        pairs = client.formats.list()["conversions"]
    assert any(p["source"] == "png" and p["target"] == "webp" for p in pairs)


def test_converts_the_sample_and_cleans_up(tmp_path: Path) -> None:
    with Novitora() as client:
        result = client.convert(SAMPLE, to="webp")
        assert isinstance(result, Conversion)
        saved = result.save(tmp_path / "sample.webp")
        assert is_webp(saved.read_bytes())
        assert client.jobs.retrieve(result.file_id)["status"] == "completed"
        assert client.jobs.delete_files(result.file_id)["status"] in ("DELETED", "ALREADY_GONE")


def test_a_signed_url_converts_without_a_key() -> None:
    with Novitora() as client:
        signed = client.sign(from_="png", to="webp", expires_in=300)
    with Novitora(api_key="") as keyless:
        result = keyless.convert(SAMPLE, signed_url=signed["url"])
        assert is_webp(result.read())


async def test_the_async_client_converts() -> None:
    async with AsyncNovitora() as client:
        result = await client.convert(SAMPLE.read_bytes(), filename="sample.png", to="webp")
        assert is_webp(await result.read())


def test_errors_are_named() -> None:
    with Novitora(api_key="ak_not_a_real_key") as client, pytest.raises(AuthenticationError):
        client.convert(SAMPLE, to="webp")
    with Novitora() as client, pytest.raises(NotFoundError):
        client.convert(SAMPLE, to="notaformat")
