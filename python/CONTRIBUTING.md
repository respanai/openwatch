# Contributing

## Setup

```bash
python3.12 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -e . --group dev
.venv/bin/pre-commit install
```

## Checks

All of these run in CI and must pass before merging:

```bash
ruff check .
ruff format --check .
pyright
pytest
```

## Tests

- `tests/unit`: pure logic, with no I/O.
- `tests/integration`: runs against the in-process fake Span-03 server (`tests/fakes`).
- `tests/live`: calls the real preview. These tests are opt-in and excluded by default:

  ```bash
  cp .env.example .env.local
  op run --env-file=.env.local -- pytest -m live
  ```

  The preview is shared (8 stream slots, and a span-03-v14 stream costs 4). Live tests open one
  stream at a time and always close it.

## Conventions

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/).
- Public API changes go in `CHANGELOG.md`.
- Keep scratch scripts, recordings and run output out of the repository.
- Never commit secrets. Configuration uses `op://` references.
