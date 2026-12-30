# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).  # noqa: E501
"""Texts and names that come from outside: from the API, from what stands between, or from whoever named a file."""

from __future__ import annotations

import re
from typing import Optional

UNSEEN = re.compile("[\x00-\x1f\x7f-\x9f\u061c\u200e\u200f\u2028-\u202e\u2066-\u2069]")
"""What a terminal or a log takes for a command, and what turns the direction of reading."""
LONGEST_TEXT = 2000
LONGEST_NAME = 255
"""What a file system takes, in bytes."""
DEVICE = re.compile(r"(con|prn|aux|nul|com[0-9¹²³]|lpt[0-9¹²³])\s*(\.|\Z)", re.IGNORECASE)
"""Names that Windows keeps for devices, whatever their ending."""


def one_line(text: str) -> str:
    """A text for a message: one line, and not a whole page."""
    return UNSEEN.sub(" ", f"{text[:LONGEST_TEXT]}…" if len(text) > LONGEST_TEXT else text)


def text_in(value: object) -> Optional[str]:
    """The same for something that may be no text at all."""
    return one_line(value) if isinstance(value, str) else None


def _no_device(name: str) -> str:
    return f"_{name}" if DEVICE.match(name) else name


def safe_name(given: object, unnamed: str) -> str:
    """A plain file name, the same on every system: no folder, nothing that a system refuses or reads as something else,
    no hidden file, and no longer than a disk takes. The API's own names are like that already."""
    last = re.split(r"[\\/]", given)[-1] if isinstance(given, str) and len(given) <= 4000 else ""
    name = re.sub("[\ud800-\udfff]", "\ufffd", UNSEEN.sub("", last))
    name = re.sub(r"[\s.]+\Z", "", re.sub(r'[<>:"|?*]', "_", name).lstrip())
    name = re.sub(r"\A\.+", "_", name)
    name = _no_device(name)
    if len(name.encode()) <= LONGEST_NAME:
        return name or unnamed
    found = re.search(r"\.[^.\s]{1,20}\Z", name)
    ending = found[0] if found else ""
    room = LONGEST_NAME - len(ending.encode())
    # The last letter may be cut in the middle: then it goes as a whole.
    stem = name[: len(name) - len(ending)].encode()[:room].decode(errors="ignore")
    return _no_device(re.sub(r"[\s.]+\Z", "", stem) + ending)
