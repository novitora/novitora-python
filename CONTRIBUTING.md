# Contributing

Bug reports and pull requests are welcome. For anything larger than a fix, open an issue first so we can agree on
the approach.

## Working on the library

The project uses [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run pytest
scripts/build.sh && uv run python scripts/dist_check.py
```

`uv run pytest -m live tests/live` runs real conversions on that key's account against the production API and needs
`NOVITORA_API_KEY`.

The wire types in `src/novitora/_types.py` come from `openapi/openapi.json` and are never edited by hand. When the API
changes, run `python scripts/generate.py --fetch` and update the client to match.

## Commits and releases

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/): `feat:` for a new feature,
`fix:` for a bug fix, `docs:`, `test:`, `chore:` and so on. Releases are made from `main` automatically: a `feat`
publishes a minor version, a `fix` a patch.
