# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import sys
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 11), reason="a release is made with a newer Python")
SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "release" / "parts.py"
RELEASE: dict[str, Any] = {
    "package": "novitora",
    "version": "1.8.0",
    "commit": "c" * 40,
    "commit_time": 1_798_858_805,
}


def make(requirements: list[str]) -> dict[str, Any]:
    spec = importlib.util.spec_from_file_location("parts", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.list_of_parts(RELEASE, "novitora/novitora-python", {"a.whl": b"abc"}, requirements)


def test_the_list_names_the_files_and_what_comes_along() -> None:
    requirements = ["certifi>=2026.10.18", "httpx2>=2.12,<3; python_version < '3.11'", "httpx2>=2.18; os_name == 'x'"]
    parts = make(requirements)
    assert parts == make(requirements)
    assert parts["creationInfo"]["created"] == "2027-01-02T03:00:05Z"
    assert [one["versionInfo"] for one in parts["packages"]] == ["1.8.0", ">=2026.10.18", ">=2.12,<3", ">=2.18"]
    assert parts["packages"][2]["comment"] == "Only when python_version < '3.11'"
    assert parts["files"][0]["checksums"][1]["checksumValue"].startswith("ba7816bf8f01cfea")
    ids = [one["SPDXID"] for one in [*parts["packages"], *parts["files"]]]
    assert len(set(ids)) == len(ids)
    kinds = [one["relationshipType"] for one in parts["relationships"]]
    assert kinds == ["DESCRIBES", "GENERATES", "DEPENDS_ON", "DEPENDS_ON", "DEPENDS_ON"]


def test_a_dependency_it_cannot_read_stops_it() -> None:
    with pytest.raises(SystemExit):
        make(["https://example.com/a.whl"])


def test_a_dependency_with_an_underscore_gets_a_valid_id() -> None:
    assert make(["typing_extensions>=4"])["packages"][1]["SPDXID"] == "SPDXRef-Package-typing-extensions-1"


def verify_pypi(monkeypatch: pytest.MonkeyPatch, folder: Path, there: dict[str, str]) -> Any:
    spec = importlib.util.spec_from_file_location("verify_pypi", SCRIPT.parent.parent / "verify_pypi.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    files = [{"filename": name, "hashes": {"sha256": digest}} for name, digest in there.items()]
    answer = json.dumps({"files": files}).encode()
    monkeypatch.setattr(module, "DIST", folder)

    def urlopen(_request: object, timeout: float) -> io.BytesIO:
        return io.BytesIO(answer)

    monkeypatch.setattr(module.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(module.sys, "argv", ["verify_pypi.py", "--before", "1.8.0"])
    return module


def test_an_upload_that_broke_off_is_completed_only_with_the_same_files(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    wheel, sdist = "novitora-1.8.0-py3-none-any.whl", "novitora-1.8.0.tar.gz"
    (tmp_path / wheel).write_bytes(b"wheel")
    (tmp_path / sdist).write_bytes(b"sdist")
    same = hashlib.sha256(b"wheel").hexdigest()
    older = {"novitora-1.7.0.tar.gz": "0", "novitora-1.8.0.1.tar.gz": "0"}
    verify_pypi(monkeypatch, tmp_path, older).main()
    verify_pypi(monkeypatch, tmp_path, {**older, wheel: same}).main()
    for other in ({wheel: "0"}, {"novitora-1.8.0-cp313-none-any.whl": same}):
        with pytest.raises(SystemExit):
            verify_pypi(monkeypatch, tmp_path, other).main()


def test_an_old_run_that_is_started_again_puts_no_old_version_out(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    wheel = "novitora-1.8.0-py3-none-any.whl"
    (tmp_path / wheel).write_bytes(b"wheel")
    for newer in ("1.8.1.tar.gz", "1.10.0.tar.gz", "2.0.0-py3-none-any.whl"):
        there = {f"novitora-{newer}": "0"}
        with pytest.raises(SystemExit):
            verify_pypi(monkeypatch, tmp_path, there).main()
        # What had gone out in part may still be completed.
        verify_pypi(monkeypatch, tmp_path, {**there, wheel: hashlib.sha256(b"wheel").hexdigest()}).main()
