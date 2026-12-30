#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Compares the public names of this library with those of the last release.

Usage: python scripts/check_names.py [ref]

It looks at names.json, at what ``novitora`` exports, and at the tools with their fields. A name that is gone breaks
somebody's code, so it needs a new first number (a commit with a line "BREAKING CHANGE: ..."). ``ref`` is another
commit or tag to compare with.
"""

from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Callable, Optional, Set

ROOT = Path(__file__).resolve().parent.parent


def git(*arguments: str) -> Optional[str]:
    done = subprocess.run(["git", *arguments], cwd=ROOT, capture_output=True, encoding="utf-8")
    return done.stdout.strip() if done.returncode == 0 else None


def names_of(read: Callable[[str], str]) -> Set[str]:
    table = json.loads(read("names.json"))
    names = {*table["helpers"], *(f"option {one}" for one in table["options"])}
    names |= {f"event {one}" for one in table.get("events", [])}
    names |= {one for one in table["calls"].values() if one}
    for node in ast.parse(read("src/novitora/__init__.py")).body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "__all__":
            names |= {f"novitora.{one}" for one in ast.literal_eval(node.value)}
    spec = json.loads(read("openapi/openapi.json"))
    for path, methods in spec["paths"].items():
        if "post" in methods and (tool := re.fullmatch(r"/v1/(?:tools/|(?=batches/))([a-z0-9/-]+)", path)):
            schema = methods["post"]["requestBody"]["content"]["application/json"]["schema"]["$ref"].split("/")[-1]
            names |= {f"{tool[1]} {field}" for field in spec["components"]["schemas"][schema]["properties"]}
    return names


def main() -> None:
    ref = sys.argv[1] if len(sys.argv) > 1 else git("describe", "--tags", "--abbrev=0", "--match", "v*")
    if not ref or git("show", f"{ref}:names.json") is None:
        print(f"check-names: {ref or 'no release'} has no names.json, so there is nothing to compare with")
        return
    now = names_of(lambda path: (ROOT / path).read_text(encoding="utf-8"))
    before = names_of(lambda path: git("show", f"{ref}:{path}") or "")
    if added := sorted(now - before):
        print(f"check-names: new since {ref}: {', '.join(added)}")
    if gone := sorted(before - now):
        print(f"check-names: gone since {ref}: {', '.join(gone)}", file=sys.stderr)
        log = git("log", "--format=%B", f"{ref}..HEAD") or ""
        # As the release reads it: only at the beginning of a line, and with a colon.
        if not re.search(r"^(\w*(\(.*\))?!: |(\* +)?BREAKING[ -]CHANGE:)", log, re.MULTILINE):
            raise SystemExit(1)
    print(f"check-names: {len(now)} names, {len(before - now)} gone since {ref}")


if __name__ == "__main__":
    main()
