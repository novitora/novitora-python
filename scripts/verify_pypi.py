#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Checks that PyPI serves exactly the files in dist/ for a release.

Usage: python scripts/verify_pypi.py <version>

Run by the publish job after the upload. It reads https://pypi.org/pypi/novitora/<version>/json, waiting up to
three minutes for the release to appear, and fails unless every file in dist/ is listed there with the same
SHA-256 digest. A re-run of the publish job skips files that are already up, so this is what proves the
release on PyPI is the one this workflow built.
"""

from __future__ import annotations

import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

DIST = Path(__file__).resolve().parent.parent / "dist"


def fail(message: str) -> None:
    print(f"verify-pypi: {message}", file=sys.stderr)
    sys.exit(1)


def dist_files() -> list[Path]:
    return [p for p in DIST.iterdir() if p.name.endswith((".whl", ".tar.gz"))]


def published(version: str) -> dict[str, str]:
    url = f"https://pypi.org/pypi/novitora/{version}/json"
    request = urllib.request.Request(url, headers={"accept": "application/json", "user-agent": "novitora-release"})
    for _ in range(18):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                files = json.load(response)["urls"]
            listed = {f["filename"]: f["digests"]["sha256"] for f in files}
            if all(p.name in listed for p in dist_files()):
                return listed
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
        time.sleep(10)
    fail(f"{url} did not list every file in dist/ within three minutes")
    return {}


def main() -> None:
    if len(sys.argv) != 2:
        fail("usage: verify_pypi.py <version>")
    local = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in dist_files()}
    if not local:
        fail("dist/ is empty")
    remote = published(sys.argv[1])
    for name, digest in sorted(local.items()):
        if remote[name] != digest:
            fail(f"{name} on PyPI has SHA-256 {remote[name]}, the built file {digest}")
        print(f"verify-pypi: {name} on PyPI matches the built file")


if __name__ == "__main__":
    main()
