#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Uptraff Ltd (Novitora). Licensed under the MIT License (see LICENSE).
# MIT applies to this client software and its associated documentation only; the Novitora service, API, and brand remain proprietary to Uptraff Ltd (https://novitora.com/terms).
# Usage: GH_TOKEN=... scripts/report-spec-drift.sh
# Run by .github/workflows/spec-drift.yml when openapi/openapi.json differs from the live spec. Opens one
# issue titled "The API's OpenAPI spec changed", or comments on it when it is already open, then fails the
# job so the run shows red.
set -euo pipefail
: "${GITHUB_REPOSITORY:?}" "${GITHUB_SERVER_URL:?}" "${GITHUB_RUN_ID:?}"
title="The API's OpenAPI spec changed"
run_url="$GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID"
body="The live spec at https://api.novitora.com/v1/openapi.json differs from openapi/openapi.json ($run_url).

Run \`uv run python scripts/generate.py --fetch\`, update the client for anything new, and release."
existing=$(gh issue list --repo "$GITHUB_REPOSITORY" --state open --search "\"$title\" in:title" --json number --jq '.[0].number // empty')
if [[ -n "$existing" ]]; then
  gh issue comment "$existing" --repo "$GITHUB_REPOSITORY" --body "Still different: $run_url"
else
  gh issue create --repo "$GITHUB_REPOSITORY" --title "$title" --body "$body"
fi
echo "report-spec-drift: the live spec differs from openapi/openapi.json" >&2
exit 1
