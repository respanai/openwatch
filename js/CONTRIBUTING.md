# Contributing

## Setup

```bash
npm install          # Node 22.4+
```

## Checks

All of these run in CI and must pass before merging:

```bash
npm run typecheck
npm run lint
npm run format:check
npm test
npm run build
```

`npm run check` runs the first four.

## Tests

- `tests/unit`: pure logic, with no I/O.
- `tests/integration` runs against local HTTP and WebSocket servers.
- `tests/spec` reads the cases under `spec/signals`.
- `tests/live` is opt-in. Set `RESPAN_API_KEY`, `OPENWATCH_BASE_URL` and `OPENWATCH_LIVE_IMAGE` to a test JPEG. Use a protocol v2 gateway with image support. This sends one image and may incur a charge. Run `npm run test:live`.

## Conventions

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/).
- Public API changes go in `CHANGELOG.md`.
- Use milliseconds for transport timeouts and seconds for filter windows.
- Keep scratch scripts, recordings and run output out of the repository.
- Never commit secrets. Configuration uses `op://` references.
