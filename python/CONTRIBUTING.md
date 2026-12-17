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
- `tests/integration` runs against local HTTP and WebSocket servers.
- `tests/spec` reads the cases under `spec/signals`.
- `tests/live` is opt-in. Set `RESPAN_API_KEY`, `OPENWATCH_BASE_URL` and `OPENWATCH_LIVE_IMAGE` to a test JPEG. Use a protocol v2 gateway with image support. This sends one image and may incur a charge. Run `pytest -m live`.

## Conventions

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/).
- Public API changes go in `CHANGELOG.md`.
- Keep scratch scripts, recordings and run output out of the repository.
- Never commit secrets. Configuration uses `op://` references.
