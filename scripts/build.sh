#!/usr/bin/env bash
# Usage: scripts/build.sh [uv build options]
# Builds the wheel and sdist into dist/ with the build backend and its dependencies pinned by hash in
# build-constraints.txt, so no build, the release's included, runs a hatchling the lock does not name. To move
# hatchling, run the command at the top of build-constraints.txt with the new version.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
exec uv build --build-constraints build-constraints.txt --require-hashes "$@"
