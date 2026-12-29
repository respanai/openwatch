# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

- OpenWatch now shares the Respan Span-03 client, streams, and errors. Keep catching `instanceof OpenWatchError` and checking `error.code`. The error name is now `SpanError`.
- Video files upload to `/v1/streams/videos` (and `/uploads`, `/{id}`, `/results`), the uploads' own path under the streams API, instead of `/v1/videos`, which the gateway shares with the OpenAI Videos API. Request and response shapes are unchanged; `/v1/videos` stays served for earlier releases.

## [0.1.0-alpha.11]

- `watch()` on a video file no longer stops on a numbered `{"type":"dropped","seq":N}` line. The dropped frame is skipped and the upload reads on to `ended`, for single-request and multipart uploads.

## [0.1.0-alpha.10]

- Ask a yes/no question by passing a string to `watch`. Helpers for all six question types assign IDs in order and skip any explicit IDs.
- Pass questions directly to `watch` with optional settings as the third argument. Existing options objects still work. `connect` accepts the same question forms.

## [0.1.0-alpha.9]

- Add `watch()` for files, images and live sources (HTTP(S), RTSP) with the OpenWatch Media runtime, and pipeline compressed live input under a negotiated count and size window.

## [0.1.0-alpha.8]

- Ack results every 32 results as well as every second, keep acking while draining, and ack once more before `end`. Close `4408` (no ack for 60 s) is final and keeps its reason; close codes this SDK does not know now reconnect within the hold window.
- Receive deadlines now reject with code `timeout`. Zero polls immediately. Only clean end resolves to `null`.
- AnswerValue accepts exactly one answer kind. Filter aliases are normalized once and incompatible signal declarations fail before stream creation.
- Brief negative samples following a rejected onset respect the off debounce and no longer trigger repeated verification.
- Preserve results arriving with the attach acknowledgement. Propagate standalone server errors through result and event readers.

## [0.1.0-alpha.7]

- Breaking change. Use `OpenWatch.connect` for streaming. The old session client, upload and follow-up question APIs have been removed. Replace `V3Client` with `OpenWatch`.
- Required verification now suppresses rejected events and their corresponding state endings.
- Read `RESPAN_API_KEY` in Node and keep final state endings available to slow consumers.
- Protocol v2 requires a compatible gateway. Each new VP9 frame carries a strictly increasing timestamp in milliseconds. Replays retain the original time.
- Track image results by input index across reconnects, expose drop counts and report abnormal closes while draining.

## [0.1.0-alpha.6]

- Install only the GStreamer runtime for the host OS and Node.js architecture with `npm install openwatch openwatch-media`. The SDK also supports the earlier combined media package.

## [0.1.0-alpha.5]

- Ship the optional `openwatch-media` runtime and SDK through the same tagged release. The workflow checks a clean installation and local VP9 capture before publishing.

## [0.1.0-alpha.4]

### Added

- Node.js can import `Vp9Source` from `openwatch/node` for file and RTSP capture. Browser imports stay independent of Node.js. Auto mode can switch to FFmpeg only before the first frame.

### Changed

- TypeScript clients, including `V3Client`, and the Next.js proxy now use `baseUrl`, then `OPENWATCH_BASE_URL`, then `https://gateway.respan.ai`. Blank values are ignored. Migrate `SPAN03_BASE_URL` to `OPENWATCH_BASE_URL` before upgrading.

## [0.1.0-alpha.3]

- Coordinated release with the other five SDKs. The [local VP9 guide](https://github.com/respanai/openwatch/blob/v0.1.0-alpha.3/docs/local-vp9.md) covers browser encoding with `WebCodecsVp9Encoder`. The TypeScript API is unchanged.

## [0.1.0-alpha.2]

### Fixed

- All clients now default to the public API at `https://gateway.respan.ai`. Explicit endpoint overrides still take precedence.

### Added

- `Span03`, a fetch-only client for Node 20+, edge runtimes and browsers, with one method per
  endpoint (`createStream`, `sendFrame`, `ask`, `getStream`, `closeStream`, `models`, `health`,
  `waitUntilReady`). Typed errors keyed by the API's error code, and the Python SDK's retry
  policy: cold starts (`503 engine_starting`) and busy servers on open (`429`, `409 model_busy`)
  are waited out, idempotent requests are retried after transport errors, and a frame upload is
  never resent once it may have reached the server. `baseUrl` may point at a proxy, in which
  case no key is needed in the browser.
- Response parsers that keep unknown fields and treat `null` lists as empty, with model alias
  helpers (`resolveModel`, `weightOf`, `qualifyModel`, `sameWeight`).
- `openwatch/next`: `createOpenWatchProxy()`, route handlers that forward Span-03 endpoints with
  the server's `SPAN03_API_KEY` behind a required `authorize(request)` hook. It forwards only
  Span-03 endpoints, never forwards cookies, caps request bodies and can add upstream headers
  (for example a Cloudflare Access service token).
- Watches named for what they mean: `Event`, `Condition`, `Category`, `Count` and `Location`
  (box or point), with templates and `[name=]type:text|option` specs that accept SDK names and
  API types.
- Signals with the Python SDK's semantics: `EventSignal` (`throttle` applied at delivery, after
  verification), `StateSignal` (`debounce`, `hysteresis`, `minConf`, `maxGap`, backdated starts),
  `CountSignal` (median `window`, `deadband`, round-half-to-even levels) and `LocationSignal`.
- Shared conformance cases in `spec/signals/*.json`, run by both SDKs.
- `Session`: live, exhaustive and replay_realtime send modes, the stream lease state machine,
  transparent reopen on the same weight, optional following of the latest weight, shortcuts
  (`event`, `condition`, `category`, `count`, `locate`), handlers (`parallel`, `serial`,
  `skip_if_busy`), custom events, ask-based and custom verification, `subscribe()` iterators,
  a `Timeline` with `toText()`, snapshots and stats. `FrameAnswered` carries the answered frame.
- Sources: `VideoElementSource` (samples a playing `<video>` at the playhead, or extracts every
  frame of a file by seeking; `fromFile()` for uploads) and `Images`, plus a frame bus and a
  ring buffer of recent frames.
