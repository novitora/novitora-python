#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
# Usage: scripts/release/take-packages.sh
# Puts the wheel and the sdist from out/, where the plan and the list of parts lie beside them, alone into dist/: PyPI's
# upload takes everything in its folder.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
mkdir dist
cp out/*.whl out/*.tar.gz dist/
ls dist
