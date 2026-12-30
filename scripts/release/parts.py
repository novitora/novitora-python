#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Writes the list of parts (SPDX 2.3, JSON) of a release into the folder with its files.

Usage: python3 scripts/release/parts.py <release.json> <folder with the files that go out>

The list names the files with their checksums and the packages that come along when somebody installs the library, with
the versions that pyproject.toml allows. Nothing of others is inside our files. The same commit gives the same list. It
needs only Python 3.11 or later, no package.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import tomllib

ROOT = Path(__file__).resolve().parent.parent.parent


def package(spdx_id: str, name: str, version: str, purl: str, **more: str) -> dict[str, Any]:
    return {
        "SPDXID": spdx_id,
        "name": name,
        "versionInfo": version,
        "downloadLocation": "NOASSERTION",
        "filesAnalyzed": False,
        "licenseConcluded": "NOASSERTION",
        "licenseDeclared": "NOASSERTION",
        "copyrightText": "NOASSERTION",
        "externalRefs": [
            {"referenceCategory": "PACKAGE-MANAGER", "referenceType": "purl", "referenceLocator": purl},
        ],
        **more,
    }


def needs_of(requirements: list[str]) -> list[dict[str, Any]]:
    """Each line of `dependencies`, such as "httpx2>=2.12,<3; python_version < '3.11'"."""
    needs: list[dict[str, Any]] = []
    for number, line in enumerate(requirements, 1):
        requirement, _, marker = (part.strip() for part in line.partition(";"))
        match = re.fullmatch(r"([A-Za-z0-9._-]+)\s*((?:[<>=!~][^@]*)?)", requirement)
        if not match:
            sys.exit(f"parts: cannot read the dependency {line!r}")
        name, versions = match.groups()
        more = {"comment": f"Only when {marker}"} if marker else {}
        spdx_id = f"SPDXRef-Package-{name.replace('_', '-')}-{number}"
        needs.append(package(spdx_id, name, versions or "any", f"pkg:pypi/{name}", **more))
    return needs


def list_of_parts(
    release: dict[str, Any], repository: str, files: dict[str, bytes], requirements: list[str]
) -> dict[str, Any]:
    name, version, commit = release["package"], release["version"], release["commit"]
    own = package(
        f"SPDXRef-Package-{name}-{version}",
        name,
        version,
        f"pkg:pypi/{name}@{version}",
        downloadLocation=f"git+https://github.com/{repository}.git@{commit}",
        supplier="Organization: Uptraff Ltd (api@novitora.com)",
        licenseDeclared="MIT",
        copyrightText="Copyright (c) 2026 Uptraff Ltd",
    )
    listed = [
        {
            "SPDXID": f"SPDXRef-File-{number}",
            "fileName": f"./{file}",
            "checksums": [
                {"algorithm": one.upper(), "checksumValue": hashlib.new(one, content).hexdigest()}
                for one in ("sha1", "sha256", "sha512")
            ],
            "licenseConcluded": "NOASSERTION",
            "copyrightText": "NOASSERTION",
        }
        for number, (file, content) in enumerate(sorted(files.items()), 1)
    ]
    needs = needs_of(requirements)
    pairs = [
        ("SPDXRef-DOCUMENT", "DESCRIBES", own["SPDXID"]),
        *((own["SPDXID"], "GENERATES", one["SPDXID"]) for one in listed),
        *((own["SPDXID"], "DEPENDS_ON", one["SPDXID"]) for one in needs),
    ]
    created = datetime.fromtimestamp(release["commit_time"], timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "spdxVersion": "SPDX-2.3",
        "dataLicense": "CC0-1.0",
        "SPDXID": "SPDXRef-DOCUMENT",
        "name": f"{name}-{version}",
        "documentNamespace": f"https://github.com/{repository}/releases/tag/v{version}/parts/{commit}",
        "creationInfo": {
            "created": created,
            "creators": ["Organization: Uptraff Ltd", "Tool: scripts/release/parts.py"],
        },
        "packages": [own, *needs],
        "files": listed,
        "relationships": [
            {"spdxElementId": one, "relationshipType": kind, "relatedSpdxElement": other} for one, kind, other in pairs
        ],
    }


def main() -> None:
    if len(sys.argv) != 3:
        sys.exit("usage: parts.py <release.json> <folder with the files that go out>")
    release = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    folder = Path(sys.argv[2])
    expected = os.environ.get("VERSION", release["version"])
    if not release["version"] or release["version"] != expected:
        sys.exit(f"parts: {sys.argv[1]} plans {release['version']}, and this run makes {expected}")
    repository = json.loads((ROOT / "scripts/release/about.json").read_text(encoding="utf-8"))["repository"]
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    files = {path.name: path.read_bytes() for path in folder.iterdir()}
    parts = list_of_parts(release, repository, files, project["dependencies"])
    target = folder / f"{repository.split('/')[1]}-{release['version']}.spdx.json"
    target.write_text(json.dumps(parts, indent=2) + "\n", encoding="utf-8")
    print(f"parts: {target.name}, {len(parts['packages']) - 1} come along")


if __name__ == "__main__":
    main()
