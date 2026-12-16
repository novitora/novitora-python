# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501

from __future__ import annotations

import copy
import importlib.util
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parent.parent


def _render() -> Callable[[dict[str, Any]], str]:
    found = importlib.util.spec_from_file_location("generate", ROOT / "scripts" / "generate.py")
    assert found is not None and found.loader is not None
    module = importlib.util.module_from_spec(found)
    found.loader.exec_module(module)
    render: Callable[[dict[str, Any]], str] = module.render
    return render


def _spec() -> dict[str, Any]:
    spec: dict[str, Any] = json.loads((ROOT / "openapi" / "openapi.json").read_text())
    return spec


def test_the_committed_types_are_what_the_committed_spec_renders() -> None:
    assert _render()(_spec()) == (ROOT / "src" / "novitora" / "_types.py").read_text()


@pytest.mark.parametrize("path", ["/v1/operations/pdf_to_text", "/v1/operations/Rotate", "/v1/operations/{name}/x"])
def test_an_operation_operations_run_cannot_call_fails_the_run(path: str) -> None:
    spec = _spec()
    spec["paths"][path] = copy.deepcopy(spec["paths"]["/v1/operations/merge"])
    with pytest.raises(SystemExit):
        _render()(spec)
