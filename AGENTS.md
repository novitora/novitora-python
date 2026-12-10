# AGENTS.md

`novitora` on PyPI: the Python client for the Novitora file conversion API (`https://api.novitora.com/v1`), with a
synchronous and an `asyncio` client. One runtime dependency, httpx.

## Commands

- `uv sync`, then `uv run ruff check .`, `uv run ruff format --check .`, `uv run pyright`, `uv run pytest`,
  `scripts/build.sh && uv run python scripts/dist_check.py`.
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
