# Writing docs

Everything a reader needs to use OpenWatch lives in `docs/`. It is published at
[openwatch.dev/docs](https://openwatch.dev/docs/) from each release tag, and it reads the same on GitHub.

## Where a page goes

| Folder | What belongs there |
|---|---|
| `docs/` | `README.md` (the docs home), `quickstart.md` and `SUMMARY.md` |
| `docs/concepts/` | Ideas that hold across every SDK: watches, events, filters |
| `docs/guides/` | How to do one job: capture, encoding, the browser proxy |
| `docs/sdks/` | One complete guide per SDK |
| `docs/reference/` | Architecture and the shared spec |
| `docs/contributing/` | How the project is built and released |

The hosted service (API keys, billing, quotas, model limits, the raw HTTP and WebSocket API reference) is documented
at [respan.ai/docs](https://respan.ai/docs), not here.

## Rules

- Every page starts with one `# Title` and is listed exactly once in [`SUMMARY.md`](../SUMMARY.md), under the group
  it belongs to. The link text there is the page's name in the sidebar.
- Link to other pages and to files in the repo with relative paths, such as `../concepts/filters.md` or
  `../../python/examples/vp9_camera.py`. Don't link to `github.com/respanai/openwatch/blob/main/...` from inside
  `docs/`.
- Change an SDK and its page in the same pull request.
- Each SDK's own `README.md` stays short, because PyPI, npm, crates.io and pkg.go.dev show it: what the package is,
  install, one example and links here. Those READMEs use absolute links, since relative links break on the registries.

## Preview

The site in [`site/`](../../site/) builds these pages with Interspan's docs layout. To read a change as it will be
published, run `npm install` and `npm run dev` in `site/`, then open `localhost:3000/docs`. `npm run build` writes the
static site to `site/out/`.

`node scripts/check-docs.mjs` checks the rules that can be checked: every page has a title and is in `SUMMARY.md`,
and every relative link in `docs/` and in each README points at a file that exists. CI runs it on every pull
request that touches Markdown.
