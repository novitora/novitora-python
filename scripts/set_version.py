#!/usr/bin/env python3
"""Sets the package version for a release build.

Usage: python scripts/set_version.py <version>

semantic-release calls it with the version it computed; the repository keeps "0.0.0.dev0" so a
build from a plain checkout can never be mistaken for a release.
"""

import re
import sys
from pathlib import Path

VERSION_FILE = Path(__file__).resolve().parent.parent / "src" / "novitora" / "_version.py"

if len(sys.argv) != 2 or not re.fullmatch(r"\d+\.\d+\.\d+([.-]?(a|b|rc)\d+)?", sys.argv[1]):
    sys.exit("usage: set_version.py <major.minor.patch>")
version = sys.argv[1]
text = VERSION_FILE.read_text(encoding="utf-8")
new = re.sub(r'__version__ = "[^"]*"', f'__version__ = "{version}"', text)
if new == text and f'"{version}"' not in text:
    sys.exit(f"set_version: no __version__ line in {VERSION_FILE}")
VERSION_FILE.write_text(new, encoding="utf-8")
print(f"set_version: {version}")
