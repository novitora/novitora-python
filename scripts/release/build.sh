#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
# Usage: scripts/release/build.sh fetch
#        scripts/release/build.sh build <version> <output folder>
# Runs inside the image of image.txt; in-container.sh starts it. `fetch` puts the build tool and what it needs, each with
# the checksum in build-constraints.txt, into uv's cache at /cache/uv, as ready wheels, so nothing of them runs. `build`
# needs no network, only that cache: it sets the version and makes the wheel and the sdist.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
export UV_CACHE_DIR=/cache/uv UV_LINK_MODE=copy UV_NO_PROGRESS=1 UV_PYTHON_DOWNLOADS=never
case "${1:-}" in
fetch)
  uv venv --quiet /tmp/fetch
  uv pip install --python /tmp/fetch --only-binary :all: --require-hashes -r build-constraints.txt
  ;;
build)
  python3 scripts/set_version.py "${2:?version}"
  # Only a trial can be broken on purpose, to see that nothing broken gets out.
  [[ "${BROKEN_ON_PURPOSE:-none}" == none || "$2" == *rc* ]] || { echo "build: $2 is no trial" >&2; exit 1; }
  case "${BROKEN_ON_PURPOSE:-}" in
  "" | none) ;;
  changed-files) echo "# changed on purpose" >> src/novitora/_version.py ;;
  cannot-be-imported) echo 'raise RuntimeError("broken on purpose")' >> src/novitora/_version.py ;;
  *) echo "build: BROKEN_ON_PURPOSE=$BROKEN_ON_PURPOSE?" >&2; exit 1 ;;
  esac
  UV_OFFLINE=1 scripts/build.sh --out-dir "${3:?output folder}"
  rm -f "$3/.gitignore"
  ;;
*) echo "usage: build.sh fetch | build <version> <output folder>" >&2; exit 1 ;;
esac
