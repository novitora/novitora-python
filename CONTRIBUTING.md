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
uv run pytest -n 4
scripts/build.sh && uv run python scripts/dist_check.py
```

`uv run pytest -m live tests/live` runs real jobs against the production API. It needs `NOVITORA_API_KEY`; a test key is
enough and costs nothing.

`types.py`, `_resources.py` and `_tools.py` in `src/novitora/` come from `openapi/openapi.json` and `names.json` and are
never edited by hand. When the API changes, run `uv run python scripts/generate.py --fetch`.

## Commits and releases

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/): `feat:` for a new feature,
`fix:` for a bug fix, `docs:`, `test:`, `chore:` and so on. A `feat` on `main` makes a minor version, a `fix` a patch.
Before anybody gets it, we build it once more on another machine and compare the files, so it comes out a while after the
merge. A breaking change stops the release: a new first number is decided by a person first.

What more there is to say about a release goes into `release-notes/<version>.md`. It becomes part of its notes.
