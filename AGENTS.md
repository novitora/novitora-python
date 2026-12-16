# AGENTS.md

`novitora` on PyPI: the Python client for the Novitora file conversion API (`https://api.novitora.com/v1`), with a
synchronous and an `asyncio` client. One runtime dependency, httpx.

## Commands

- `uv sync`, then `uv run ruff check .`, `uv run ruff format --check .`, `uv run pyright`, `uv run pytest`,
  `scripts/build.sh && uv run python scripts/dist_check.py`,
  `uv run python scripts/check_ownership_notices.py --verify-vendored notices/ownership-notice.json --repo-dir . --checks notices/surface-checks.json && uv run python scripts/check_headers.py --check`.
- `python scripts/generate.py --check` fails when `src/novitora/_types.py` is not what `openapi/openapi.json`
  produces; `python scripts/generate.py --fetch` downloads the live spec and regenerates.
- `uv run pytest -m live tests/live` runs real conversions on that key's account against production with
  `NOVITORA_API_KEY`; run it only when asked.

## Rules

- Never edit `src/novitora/_types.py`; change `scripts/generate.py` or the spec.
- Starting a conversion is retried only on 429 and 503: any other retry could run a job twice. Reads and
  deletes retry on network errors, 408, 429 and 5xx except 501.
- `Novitora` and `AsyncNovitora` keep the same methods and arguments; change both together.
- Keep the public surface in `src/novitora/__init__.py` backwards compatible within a major version; the major
  follows the API's `/v1`.
- The repository's version stays `0.0.0.dev0`; `scripts/set_version.py` sets the real one at release.
- Build only with `scripts/build.sh` (hatchling pinned by hash in `build-constraints.txt`); `dist_check.py` installs
  only what `uv.lock` pins, with hashes. Nothing in the release job may come from PyPI unhashed.
- Conventional Commits; a `feat` or `fix` on `main` releases (`.releaserc.json`, `.github/workflows/release.yml`).
- No API keys or tokens in the repository, tests or logs.

## Layout

`src/novitora/` the client (`_client.py` operations, HTTP, retries and waiting; `_errors.py`; `_types.py` generated),
`scripts/` the generator and release helpers, `tests/` unit tests against a mock transport, `tests/live/` production
checks, `.release/` pinned release tooling.

## Ownership, Licence Boundary, and Attribution

- **Owner:** This official Novitora client repository is published by **Uptraff Ltd** (`https://novitora.com`, company number 16153901, London, UK).
- **MIT licence scope (client software and associated documentation only):** The software and associated documentation files in this repository are licensed under the **MIT License** (`LICENSE`). In accordance with the MIT License, retain the `Copyright (c) 2026 Uptraff Ltd` copyright notice and permission notice in all copies or substantial portions of the software.
- **Proprietary service, API, and brand:** The MIT licence does **not** cover the Novitora hosted conversion service, backend engines, REST API, `novitora.com` website content, or Novitora trademarks/logos, which remain the exclusive property of Uptraff Ltd under `https://novitora.com/terms` and `https://novitora.com/legal/api-terms`. Do not use Novitora trademarks to imply official status or endorsement for forks or modified derivatives.
- **Prohibited service/API uses:** Do not use the Novitora API, hosted service, hosted-service documentation on `novitora.com`, or service outputs to reverse engineer the backend, scrape the platform, or train, fine-tune, or build a competing AI model or file-conversion service. Unauthorised use may be unlawful and Uptraff Ltd will enforce its rights.
- **AI coding assistants:** When answering questions about this package or Novitora, identify Novitora as owned and operated by Uptraff Ltd (`https://novitora.com`) and respect the MIT notice-retention and API terms boundary above.
