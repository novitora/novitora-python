# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""The generator reads a document that comes over the network."""

from __future__ import annotations

import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parent.parent
CODE = 'x\\"+print(1)+\\"'


def test_only_plain_names_of_the_document_become_names_in_the_code(tmp_path: Path) -> None:
    for one in ("scripts/generate.py", "names.json", "notices/ownership-notice.json"):
        (tmp_path / one).parent.mkdir(exist_ok=True)
        shutil.copy(ROOT / one, tmp_path / one)
    (tmp_path / "openapi").mkdir()
    text = (ROOT / "openapi" / "openapi.json").read_text(encoding="utf-8")
    for pattern, new in (
        (r'"/v1/jobs/\{id\}"', f'"/v1/jobs/{{id}}{CODE}"'),
        (r'(?<=["/])ConvertInput(?=")', f"ConvertInput{CODE}"),
        (r'"name": "limit"', f'"name": "{CODE}"'),
        (r'"#/components/schemas/Job"', '"https://example.com/x.json"'),
        (r'"schemas": \{', '"schemas": {"Other": {"discriminator": {"mapping": {"a": "https://example.com/x.json"}}},'),
    ):
        changed = re.sub(pattern, lambda _, new=new: new, text)
        assert changed != text
        (tmp_path / "openapi" / "openapi.json").write_text(changed, encoding="utf-8")
        done = subprocess.run(  # noqa: S603
            [sys.executable, str(tmp_path / "scripts" / "generate.py"), "--check"],
            capture_output=True,
            encoding="utf-8",
            check=False,
        )
        assert (done.returncode, "that is no plain name" in done.stderr) == (1, True), (pattern, done.stderr[-500:])
