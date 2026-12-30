#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
# Usage: scripts/release/in-container.sh <version> <empty folder>
# Builds a version from what is committed at HEAD and puts the files that go out into the folder. The release and our own
# machine both build this way, so the same commit gives the same bytes: the same image (image.txt), the same time (the
# commit's), and no file that is not committed. What runs in there has no key and sees nothing else of the machine. It has
# a network only while it fetches the packages that the lock file names.
set -euo pipefail
version="${1:?usage: in-container.sh <version> <empty folder>}"
out="${2:?usage: in-container.sh <version> <empty folder>}"
umask 022
mkdir -p "$out"
out="$(realpath "$out")"
[[ -z "$(ls -A "$out")" ]] || { echo "in-container: $out is not empty" >&2; exit 1; }
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
image="$(cat scripts/release/image.txt)"
[[ "$image" =~ @sha256:[0-9a-f]{64}$ ]] || { echo "in-container: image.txt names no checksum" >&2; exit 1; }
work="$(mktemp -d)"
trap 'rm -rf -- "${work:?}"' EXIT
mkdir "$work/source" "$work/cache"
git archive --format=tar HEAD | tar -x -C "$work/source"
epoch="$(git log -1 --format=%ct)"

inside() { # <docker options> -- <arguments of build.sh>
  local options=()
  while [[ "$1" != -- ]]; do options+=("$1"); shift; done
  shift
  docker run --rm --platform linux/amd64 --user "$(id -u):$(id -g)" --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp:exec,mode=1777 --volume "$work/source:/source" --volume "$work/cache:/cache" --workdir /source \
    --env HOME=/tmp --env TZ=UTC --env LC_ALL=C.UTF-8 --env "SOURCE_DATE_EPOCH=$epoch" \
    --env "BROKEN_ON_PURPOSE=${BROKEN_ON_PURPOSE:-}" "${options[@]}" \
    "$image" bash scripts/release/build.sh "$@"
}
inside -- fetch
inside --network none --volume "$out:/out" -- build "$version" /out
(cd "$out" && sha256sum -- *)
