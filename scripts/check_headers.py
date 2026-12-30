#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Checks or idempotently inserts canonical SPDX/copyright headers on Python and shell source files.

Usage:
    python scripts/check_headers.py --check   fail unless every source file carries the canonical header
    python scripts/check_headers.py --write   idempotently insert missing headers into authored source files

Reads the canonical header lines from notices/ownership-notice.json. Never edits the generated files
directly; regenerate them with `python scripts/generate.py`.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MANIFEST_PATH = ROOT / "notices" / "ownership-notice.json"
GENERATED_FILES = {"src/novitora/types.py", "src/novitora/_resources.py", "src/novitora/_tools.py"}
IGNORE_DIRS = {".git", ".venv", "__pycache__", "dist", "build", ".pytest_cache"}
TARGET_DIRS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("src/novitora", (".py",)),
    ("scripts", (".py", ".sh", ".mjs")),
    ("tests", (".py",)),
)


def load_header_lines() -> list[str]:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    notice = manifest.get("notice") or {}
    spdx = notice.get("spdxLicense")
    lines = notice.get("sourceHeaderLines")
    if not isinstance(spdx, str) or not isinstance(lines, list) or not lines:
        print(
            "check_headers: notices/ownership-notice.json is missing spdxLicense or sourceHeaderLines",
            file=sys.stderr,
        )
        sys.exit(1)
    return [f"SPDX-License-Identifier: {spdx}", *(str(line) for line in lines)]


def expected_block_for(rel: str, raw_lines: list[str]) -> str:
    rendered: list[str] = []
    for line in raw_lines:
        comment = f"// {line}" if rel.endswith(".mjs") else f"# {line}"
        if rel.endswith(".py") and len(comment) > 120:
            comment = f"{comment}  # noqa: E501"
        rendered.append(comment)
    return "\n".join(rendered)


def collect_files() -> list[str]:
    found: list[str] = []
    for rel_dir, extensions in TARGET_DIRS:
        start = ROOT / rel_dir
        if not start.exists():
            continue
        for path in sorted(start.rglob("*")):
            if any(part in IGNORE_DIRS for part in path.parts):
                continue
            if path.is_file() and any(path.name.endswith(ext) for ext in extensions):
                found.append(path.relative_to(ROOT).as_posix())
    return sorted(found)


def has_header_at_top(content: str, block: str) -> bool:
    normalized = content.replace("\r\n", "\n")
    if normalized.startswith("#!"):
        nl = normalized.find("\n")
        rest = "" if nl == -1 else normalized[nl + 1 :]
        return rest.startswith(f"{block}\n") or rest == block
    return normalized.startswith(f"{block}\n") or normalized == block


def strip_existing_header(rest: str) -> str:
    if not rest.startswith("# SPDX-License-Identifier:"):
        return rest
    lines = rest.split("\n")
    idx = 1
    while idx < len(lines) and (
        lines[idx].startswith("# Copyright (c) ") or lines[idx].startswith("# MIT applies to ")
    ):
        idx += 1
    return "\n".join(lines[idx:])


def insert_header(content: str, block: str) -> str:
    normalized = content.replace("\r\n", "\n")
    if normalized.startswith("#!"):
        nl = normalized.find("\n")
        if nl == -1:
            return f"{normalized}\n{block}\n"
        shebang = normalized[: nl + 1]
        rest = strip_existing_header(normalized[nl + 1 :])
        return f"{shebang}{block}\n{rest}"
    had_header = normalized.startswith("# SPDX-License-Identifier:")
    rest = strip_existing_header(normalized)
    if had_header:
        return f"{block}\n{rest}"
    separator = "\n" if rest.startswith(("#", '"""', "'''")) else "\n\n"
    return f"{block}{separator}{rest}"


def main() -> None:
    write_mode = "--write" in sys.argv[1:]
    raw_lines = load_header_lines()
    files = collect_files()
    missing: list[str] = []
    updated: list[str] = []
    skipped_generated: list[str] = []

    for rel in files:
        path = ROOT / rel
        content = path.read_text(encoding="utf-8")
        block = expected_block_for(rel, raw_lines)
        if has_header_at_top(content, block):
            continue
        if write_mode:
            if rel in GENERATED_FILES:
                skipped_generated.append(rel)
                continue
            path.write_text(insert_header(content, block), encoding="utf-8")
            updated.append(rel)
        else:
            missing.append(rel)

    if write_mode:
        print(f"check_headers: updated {len(updated)} file(s) ({len(files)} checked)")
        if skipped_generated:
            joined = ", ".join(skipped_generated)
            print(
                f"check_headers: skipped generated file(s) ({joined}); run `python scripts/generate.py` to regenerate"
            )
        return

    if missing:
        for rel in missing:
            print(f"ERROR: {rel} is missing the canonical SPDX/copyright header", file=sys.stderr)
        print(
            "Run `python scripts/check_headers.py --write` (and `python scripts/generate.py` for the generated files).",
            file=sys.stderr,
        )
        sys.exit(1)

    print(f"check_headers: all {len(files)} source files carry the canonical header")


if __name__ == "__main__":
    main()
