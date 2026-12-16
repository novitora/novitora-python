#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Verifies the vendored SDK ownership notice manifest and surface files offline.

Usage:
    python scripts/check_ownership_notices.py --verify-vendored notices/ownership-notice.json \\
        --repo-dir . --checks notices/surface-checks.json
"""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import Any

DEFAULT_IGNORE_DIRS = {"node_modules", "dist", ".git", ".build", ".venv", "__pycache__"}


def canonical_stringify(value: Any) -> str:
    """Recursively sort object keys so JSON hashing is deterministic across formatters."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compute_canonical_hash(value: Any) -> str:
    """Deterministic SHA-256 hex digest of any JSON-serialisable value."""
    return hashlib.sha256(canonical_stringify(value).encode("utf-8")).hexdigest()


def compute_channel_digest(owner: Any, notice: Any) -> str:
    """Canonical digest covering both owner metadata and channel wording."""
    return compute_canonical_hash({"owner": owner, "notice": notice})


def resolve_expected_strings(check: dict[str, Any], channel_notice: dict[str, Any]) -> list[str]:
    expected: list[str] = []
    substrings = check.get("requiredSubstrings")
    if isinstance(substrings, list):
        expected.extend(item for item in substrings if isinstance(item, str))
    fields = check.get("requiredFromChannel")
    if isinstance(fields, list):
        for field in fields:
            if not isinstance(field, str):
                continue
            val = channel_notice.get(field)
            if isinstance(val, str):
                expected.append(val)
            elif isinstance(val, list):
                expected.extend(item for item in val if isinstance(item, str))
            else:
                raise ValueError(f'check references missing channel field "{field}"')
    return expected


def list_files_with_extensions(
    root_dir: Path,
    dir_relative: str,
    extensions: list[str],
    ignore_dirs: set[str],
) -> list[Path]:
    start = root_dir / dir_relative
    if not start.exists():
        return []
    found: list[Path] = []

    def walk(directory: Path) -> None:
        for entry in sorted(directory.iterdir()):
            if entry.name in ignore_dirs:
                continue
            if entry.is_dir():
                walk(entry)
            elif any(entry.name.endswith(ext) for ext in extensions):
                found.append(entry)

    walk(start)
    return found


def check_surface_files(
    repo_dir: Path,
    checks: list[dict[str, Any]],
    channel_notice: dict[str, Any],
    surface_id: str,
) -> list[str]:
    errors: list[str] = []
    for check in checks:
        expected = resolve_expected_strings(check, channel_notice)
        file_rel = check.get("file")
        header_dir = check.get("headerDir")
        extensions = check.get("extensions")
        if isinstance(file_rel, str):
            target = repo_dir / file_rel
            if not target.exists():
                errors.append(f"{surface_id}: missing required file {file_rel}")
                continue
            content = target.read_text(encoding="utf-8")
            for snippet in expected:
                if snippet not in content:
                    preview = f"{snippet[:77]}..." if len(snippet) > 80 else snippet
                    errors.append(f"{surface_id}: {file_rel} is missing required notice text ({json.dumps(preview)})")
        elif isinstance(header_dir, str) and isinstance(extensions, list):
            ext_list = [e for e in extensions if isinstance(e, str)]
            ignore_raw = check.get("ignoreDirs")
            ignore = (
                {d for d in ignore_raw if isinstance(d, str)} if isinstance(ignore_raw, list) else DEFAULT_IGNORE_DIRS
            )
            files = list_files_with_extensions(repo_dir, header_dir, ext_list, ignore)
            if not files:
                errors.append(
                    f'{surface_id}: headerDir "{header_dir}" matched 0 files for extensions {",".join(ext_list)}'
                )
                continue
            for file_path in files:
                head = file_path.read_text(encoding="utf-8")[:1024]
                for snippet in expected:
                    if snippet not in head:
                        rel = file_path.relative_to(repo_dir).as_posix()
                        errors.append(
                            f"{surface_id}: {rel} is missing source copyright header line {json.dumps(snippet)}"
                        )
    return errors


def verify_vendored_manifest(
    manifest: Any,
    repo_dir: Path | None,
    checks: list[dict[str, Any]],
) -> list[str]:
    if not isinstance(manifest, dict):
        return ["vendored manifest must be a JSON object"]
    errors: list[str] = []
    if manifest.get("schemaVersion") != 1:
        errors.append(f"unsupported schemaVersion: {json.dumps(manifest.get('schemaVersion'))} (expected 1)")
    channel = manifest.get("channel")
    if channel != "sdk":
        errors.append(f'expected channel "sdk", got {json.dumps(channel)}')
        return errors
    owner = manifest.get("owner")
    if (
        not isinstance(owner, dict)
        or owner.get("legalName") != "Uptraff Ltd"
        or owner.get("companyNumber") != "16153901"
    ):
        errors.append("owner must specify Uptraff Ltd and company number 16153901")
    notice = manifest.get("notice")
    if not isinstance(notice, dict):
        errors.append("vendored manifest missing notice object")
        return errors
    if notice.get("spdxLicense") != "MIT":
        errors.append("notice.spdxLicense must be MIT")
    actual_hash = compute_channel_digest(owner, notice)
    recorded_hash = manifest.get("sha256")
    if recorded_hash != actual_hash:
        errors.append(f"vendored manifest sha256 mismatch: recorded {recorded_hash}, computed {actual_hash}")
    if repo_dir is not None and checks:
        errors.extend(check_surface_files(repo_dir, checks, notice, channel))
    return errors


def _arg_value(args: list[str], flag: str) -> str | None:
    if flag not in args:
        return None
    idx = args.index(flag)
    return args[idx + 1] if idx + 1 < len(args) else None


def main() -> None:
    args = sys.argv[1:]
    if "--verify-vendored" not in args:
        print(
            "Usage: python scripts/check_ownership_notices.py --verify-vendored <manifest.json> "
            "--repo-dir <dir> [--checks <checks.json>]",
            file=sys.stderr,
        )
        sys.exit(2)
    manifest_arg = _arg_value(args, "--verify-vendored")
    if not manifest_arg:
        print("Missing path after --verify-vendored", file=sys.stderr)
        sys.exit(2)
    repo_dir = Path(_arg_value(args, "--repo-dir") or ".")
    checks_arg = _arg_value(args, "--checks")

    manifest = json.loads(Path(manifest_arg).read_text(encoding="utf-8"))
    checks: list[dict[str, Any]] = json.loads(Path(checks_arg).read_text(encoding="utf-8")) if checks_arg else []
    errors = verify_vendored_manifest(manifest, repo_dir, checks)
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        sys.exit(1)
    sha_prefix = str(manifest["sha256"])[:12]
    print(f"ownership-notices: verified vendored {manifest['channel']} manifest ({sha_prefix})")


if __name__ == "__main__":
    main()
