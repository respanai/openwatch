# Contributing

## Setup

```bash
npm install          # Node 20+ (Node 22+ recommended for development)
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
- `tests/integration`: runs against the in-process fake Span-03 server (`tests/fakes`), a
  `fetch` function, so no sockets are opened.
- `tests/spec`: runs the shared signal conformance cases in `spec/signals` at the repository root. The Python SDK runs
  the same JSON files; both SDKs must produce the same events. The Python SDK is the reference.
- `tests/live`: calls the real preview. These tests are opt-in and excluded by default:

  ```bash
  cp .env.example .env.local
  op run --env-file=.env.local -- npm run test:live
  ```

  The preview is shared (8 stream slots, and a span-03-v14 stream costs 4). Live tests open one
  stream at a time and always close it.

## Conventions

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/).
- Public API changes go in `CHANGELOG.md`.
- Every duration in the public API is in seconds, like the Python SDK.
- Keep scratch scripts, recordings and run output out of the repository.
- Never commit secrets. Configuration uses `op://` references.
