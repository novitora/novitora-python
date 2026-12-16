#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
# Usage: scripts/build.sh [uv build options]
# Builds the wheel and sdist into dist/ with the build backend and its dependencies pinned by hash in
# build-constraints.txt, so no build, the release's included, runs a hatchling the lock does not name. To move
# hatchling, run the command at the top of build-constraints.txt with the new version.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
exec uv build --build-constraints build-constraints.txt --require-hashes "$@"
