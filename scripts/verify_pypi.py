#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Checks that PyPI serves exactly the files in dist/ for a release.

Usage: python scripts/verify_pypi.py [--before] <version>

Run by the publish job after the upload. It reads https://pypi.org/pypi/novitora/<version>/json, waiting up to
three minutes for the release to appear, and fails unless every file in dist/ is listed there with the same
SHA-256 digest. A re-run of the publish job skips files that are already up, so this is what proves the
release on PyPI is the one this workflow built.

With --before it runs ahead of the upload and does not wait: it fails when PyPI already holds a file of this version
that is not in dist/ with the same digest, so that an upload that broke off is never completed with other files. It
also fails when a newer version is out, for an old run that somebody starts again.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterable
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


def on_pypi() -> dict[str, str]:
    """Every file that PyPI holds of the library. The page of all versions always exists, so no "not found" is kept
    by a cache on the way and seen again after the upload."""
    request = urllib.request.Request(
        "https://pypi.org/simple/novitora/",
        headers={"accept": "application/vnd.pypi.simple.v1+json", "user-agent": "novitora-release"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        files = json.load(response)["files"]
    return {f["filename"]: f["hashes"]["sha256"] for f in files}


def newer_than(version: str, files: Iterable[str]) -> str | None:
    """The newest version among these files, when it is newer than this one."""
    found = (re.fullmatch(r"novitora-(\d+)\.(\d+)\.(\d+)(?:\.tar\.gz|-.+\.whl)", name) for name in files)
    newest = max((tuple(int(part) for part in one.groups()) for one in found if one), default=(0,))
    numbers = re.match(r"\d+\.\d+\.\d+", version)  # 1.9.0rc1 is a trial of 1.9.0
    mine = tuple(map(int, numbers[0].split("."))) if numbers else (0,)
    return ".".join(map(str, newest)) if newest > mine else None


def main() -> None:
    before = sys.argv[1:2] == ["--before"]
    if len(sys.argv) != (3 if before else 2):
        fail("usage: verify_pypi.py [--before] <version>")
    local = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in dist_files()}
    if not local:
        fail("dist/ is empty")
    if before:
        version, files = sys.argv[2], on_pypi()
        names = (f"novitora-{version}-", f"novitora-{version}.tar.gz")
        there = {name: digest for name, digest in files.items() if name.startswith(names)}
        newer = newer_than(version, files)
        if newer and not there:
            fail(f"{newer} is out already and holds these changes, so {version} does not go out any more")
        for name, digest in sorted(there.items()):
            if local.get(name) != digest:
                fail(f"{name} is on PyPI already with SHA-256 {digest}, the built file has {local.get(name)}")
        print(f"verify-pypi: {len(there)} of {len(local)} files are on PyPI already, and they are the built ones")
        return
    remote = published(sys.argv[1])
    for name, digest in sorted(local.items()):
        if remote[name] != digest:
            fail(f"{name} on PyPI has SHA-256 {remote[name]}, the built file {digest}")
        print(f"verify-pypi: {name} on PyPI matches the built file")


if __name__ == "__main__":
    main()
