# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

- Video files upload to `/v1/streams/videos` (and `/uploads`, `/{id}`, `/results`), the uploads' own path under the streams API, instead of `/v1/videos`, which the gateway shares with the OpenAI Videos API. Request and response shapes are unchanged; `/v1/videos` stays served for earlier releases.

## [0.1.0a11]

- `watch()` on a video file no longer stops on a numbered `{"type":"dropped","seq":N}` line. The dropped frame is skipped and the upload reads on to `ended`, for single-request and multipart uploads.

## [0.1.0a10]

- Ask a yes/no question by passing a string to `watch`. Helpers for all six question types assign IDs in order and skip any explicit IDs.
- Use `OpenWatch.watch()` in a regular loop or `AsyncOpenWatch.watch()` in an async loop. Existing async calls on `OpenWatch` still work. Read `FrameResult.t` and `FrameResult.answers` or keep using dictionary keys.

## [0.1.0a9]

- Add `watch()` for files, images and live sources (HTTP(S), RTSP) with the OpenWatch Media runtime, and pipeline compressed live input under a negotiated count and size window.

## [0.1.0a8]

- Ack results every 32 results as well as every second, keep acking while draining, and ack once more before `end`. Close `4408` (no ack for 60 s) is final and keeps its reason; close codes this SDK does not know now reconnect within the hold window.
- Receive deadlines now raise `TimeoutError`. A zero wait polls the queue. Only clean end returns `None`.
- Import Where and VerifierContext from openwatch. Use selectors on signals. Custom WebSocket connectors now receive only the attachment URL.
- Rejected states remain hidden and respect the off debounce. Brief negative samples no longer cause repeated verification.
- Preserve queued events when closing and propagate terminal errors to readers. HTTP upgrade failures keep their status and retry information.

## [0.1.0a7]

- Breaking change. Use `OpenWatch.connect` for streaming. The old session client, upload and follow-up question APIs have been removed. Replace `V3Client` with `OpenWatch`.
- Required verification now suppresses rejected events and their corresponding state endings.
- Protocol v2 requires a compatible gateway. Each new VP9 frame carries a strictly increasing timestamp in milliseconds. Replays retain the original time.
- Track image results by input index across reconnects, expose drop counts and report abnormal closes while draining.

## [0.1.0a6]

- Align the SDK and optional media wheels with the six-SDK release. Python capture behavior is unchanged.

## [0.1.0a5]

- Ship the optional `openwatch-media` runtime and SDK through the same tagged release. The workflow checks a clean installation and local VP9 capture before publishing.

## [0.1.0a4]

### Added

- Use `Vp9Source` for file and RTSP capture. The existing `GStreamerVp9Source` name remains available. If set, `gst_bin` must now point to the native `openwatch-gst-vp9` worker. Auto mode can switch to FFmpeg only before the first frame.

### Changed

- Python clients, including `V3Client`, now use `base_url`, then `OPENWATCH_BASE_URL`, then `https://gateway.respan.ai`. Blank values are ignored. Migrate `SPAN03_BASE_URL` to `OPENWATCH_BASE_URL` before upgrading.

## [0.1.0a3]

### Added

- `Vp9FrameEncoder` streams OpenCV, NumPy and Pillow frames through a local FFmpeg process for `V3Stream.send_vp9()`.

## [0.1.0a2]

### Fixed

- All clients now default to the public API at `https://gateway.respan.ai`. Explicit endpoint overrides still take precedence.

### Added

- Async and sync Span-03 clients (`AsyncSpan03`, `Span03`) with typed errors, and retries
  for cold starts, busy slots and transport failures. A frame upload is never retried
  once it may have reached the server.
- Watches named for what they mean: `Event` (something happens), `Condition` (true or false
  over time), `Category` (one of several options), `Count` (how many) and `Location` (where, as
  a box or point). They support templates and `kind:text` specs, and map to the API's answer
  types (moment, yes_no, choice, number, box, point).
- Response models that tolerate unknown fields and `null` collections, with model alias
  resolution.
- `Session`: a long-running loop from a video source through a Span-03 stream, with three
  send modes (`live`, `exhaustive`, `replay_realtime`), a stream lease state machine
  (`warming`, `waiting_for_slot`, `live`, `reopening`, `closed`), transparent reopen on the same
  weight, optional following of the latest weight, and capture/answer clocks with lag.
- Sources: `VideoFile`, `LiveStream`, `Webcam` (via the `ffmpeg` binary), plus `Images` and
  `ImageFolder`. A `FrameBus` decodes once and fans out with `latest` or `all` delivery.
- `RingBuffer` of recent frames with `clip(start, end)` that waits for future frames.
- Events (`FrameAnswered`, `SessionStateChanged`, `WeightChanged`, `SessionEnded`, all
  `SessionEvent`s), available as listeners or through `Session.subscribe()`.
- Signals that turn per-frame answers into lifecycle events, with every duration in
  video-time seconds:
  - `EventSignal`: `EventFired` at onset, once per occurrence, with an optional `throttle`
    (at most one notification per interval; off by default). It applies at delivery, after
    verification, so a rejected fire never holds back the next real one.
  - `StateSignal` for conditions and categories: `StateStarted` and `StateEnded` with stable ids, a
    `debounce` (one time, or separate on/off times), optional confidence `hysteresis`, and
    stale-gap handling.
  - `CountSignal` for counts: `CountChanged` after median smoothing and a deadband.
  - `LocationSignal` for locations: kept as current state.
- Session shortcuts `event()`, `condition()`, `category()`, `count()` and `locate()`; most
  programs need only `from openwatch import Session`. `Session` takes a URL, a video path,
  a camera index or a source object.
- `Session.watch()` returns the signal. Its selectors (`.fired`, `.started`, `.ended`,
  `.changed`, `.became(value)`) identify events for handlers.
- `Timeline`: client-side memory with time queries, state segments and a compact text log;
  `Session.snapshot()` gives the current state of every watch.
- Recording (`Session(record=...)`) and offline `replay()` to retune signals without
  re-running inference.
- Handlers: `@session.on(selector | EventType | "custom-name", mode=...)` runs async functions
  as tasks (`parallel`, `serial`, `skip_if_busy`). Failures are reported as `HandlerFailed`.
  Sessions wait for handlers before closing the stream, so handlers can still `ask`.
- `session.emit(name, **data)` publishes application events.
- Verification: `signal.verify(question, require=...)` confirms onset events with a follow-up
  `ask` (or any `Verifier`) before handlers see them. Rejected states and their ends are
  suppressed when required.
- `Where.box_pixels()` / `Where.point_pixels()`.
- Examples: robot success detection, a verified fall alert with keyframes and simulated live
  mode, and offline hysteresis tuning from a recording.

- `LiveStream` reconnects with backoff when a feed drops after it has produced frames, and
  starts HLS playlists at the newest segment.
- `FrameAnswered.frame`: the exact image that was answered, so UIs and snapshots show pixels
  and answers from the same moment.
- Examples: a live traffic camera, and a live page that shows each answered frame with its
  answers and box.

### Fixed

- HLS feeds are read at native speed so frames arrive evenly. Before this, whole 8–12 s
  segments arrived at once, which left long gaps that broke state hysteresis.
- In live mode the first answered frame is the newest one after the stream opens, not one
  captured before a minute-long cold start.
- `SignalEvent.t` is always a float.

- Point and box `instances` without a time (as sent by the live preview) no longer fail
  response validation and end the session.
- The frame bus closes its source when the session stops or fails, so `ffmpeg` exits promptly
  instead of at interpreter shutdown.
