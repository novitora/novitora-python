#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Checks the built wheel and sdist before they are published.

Usage: scripts/build.sh && python scripts/dist_check.py [<version> [<folder>]]

Fails loudly unless the folder (default: dist/) holds exactly one wheel and one sdist of that version (default:
the version in src/novitora/_version.py), each with the files a user needs and nothing else, and the wheel installs
into an empty virtual environment and imports with that version.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIST = ROOT / "dist"
SDIST_FILES = re.compile(r"^(src/novitora/.+|README\.md|LICENSE|NOTICE|pyproject\.toml|PKG-INFO|\.gitignore)$")


def fail(message: str) -> None:
    print(f"dist-check: {message}", file=sys.stderr)
    sys.exit(1)


def repo_version() -> str:
    match = re.search(r'__version__ = "([^"]+)"', (ROOT / "src" / "novitora" / "_version.py").read_text())
    if not match:
        fail("no __version__ in src/novitora/_version.py")
    return match.group(1) if match else ""


def main() -> None:
    version = sys.argv[1] if len(sys.argv) > 1 else repo_version()
    folder = Path(sys.argv[2]).resolve() if len(sys.argv) > 2 else DIST
    wheels = sorted(folder.glob("*.whl"))
    sdists = sorted(folder.glob("*.tar.gz"))
    if [p.name for p in wheels] != [f"novitora-{version}-py3-none-any.whl"]:
        fail(f"expected one wheel novitora-{version}-py3-none-any.whl, found {[p.name for p in wheels]}")
    if [p.name for p in sdists] != [f"novitora-{version}.tar.gz"]:
        fail(f"expected one sdist novitora-{version}.tar.gz, found {[p.name for p in sdists]}")

    with zipfile.ZipFile(wheels[0]) as wheel:
        names = wheel.namelist()
        metadata = wheel.read(f"novitora-{version}.dist-info/METADATA").decode()
    for required in (
        "novitora/__init__.py",
        "novitora/_client.py",
        "novitora/types.py",
        "novitora/py.typed",
        f"novitora-{version}.dist-info/licenses/LICENSE",
        f"novitora-{version}.dist-info/licenses/NOTICE",
    ):
        if required not in names:
            fail(f"{required} is missing from the wheel")
    wheel_files = re.compile(rf"^(novitora/[^/]+\.(py|typed)|novitora-{re.escape(version)}\.dist-info/.+)$")
    stray = [n for n in names if not wheel_files.match(n)]
    if stray:
        fail(f"files that should not ship in the wheel: {', '.join(stray)}")
    for header in (f"Version: {version}", "Requires-Python: >=3.11", "License-Expression: MIT"):
        if header not in metadata:
            fail(f"wheel METADATA lacks '{header}'")
    if "# Novitora Python library" not in metadata:
        fail("wheel METADATA does not carry the README as its description")

    with tarfile.open(sdists[0]) as sdist:
        members = [m.name.split("/", 1)[1] for m in sdist.getmembers() if "/" in m.name and m.isfile()]
    stray = [m for m in members if not SDIST_FILES.match(m)]
    if stray:
        fail(f"files that should not ship in the sdist: {', '.join(stray)}")

    with tempfile.TemporaryDirectory(prefix="novitora-dist-") as scratch:
        venv = Path(scratch) / "venv"
        subprocess.run(["uv", "venv", "--quiet", "--python", "3.11", str(venv)], check=True)
        python = venv / "bin" / "python"
        # The dependencies come from uv.lock with their hashes and the wheel brings none of its own, so the check
        # never runs a package the lock does not pin; `uv pip check` then proves the lock covers the wheel's needs.
        locked = Path(scratch) / "requirements.txt"
        export = ["uv", "export", "--frozen", "--no-dev", "--no-emit-project", "--quiet", "--output-file", str(locked)]
        subprocess.run(export, check=True, cwd=ROOT)
        install = ["uv", "pip", "install", "--quiet", "--python", str(python)]
        subprocess.run([*install, "--require-hashes", "-r", str(locked)], check=True)
        subprocess.run([*install, "--no-deps", str(wheels[0])], check=True)
        subprocess.run(["uv", "pip", "check", "--quiet", "--python", str(python)], check=True)
        imported = subprocess.run(
            [str(python), "-I", "-c", "import novitora; print(novitora.__version__); novitora.Novitora(api_key='')"],
            check=True,
            capture_output=True,
            text=True,
            cwd=scratch,
        ).stdout.strip()
    if imported != version:
        fail(f"the installed wheel reports version {imported}, expected {version}")

    print(f"dist-check: {wheels[0].name} and {sdists[0].name} ok, {len(names)} wheel files, imports on Python 3.11")


if __name__ == "__main__":
    main()
