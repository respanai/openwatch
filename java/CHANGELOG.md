# Changelog

## [Unreleased]

- Video files upload to `/v1/streams/videos` (and `/uploads`, `/{id}`, `/results`), the uploads' own path under the streams API, instead of `/v1/videos`, which the gateway shares with the OpenAI Videos API. Request and response shapes are unchanged; `/v1/videos` stays served for earlier releases.

## [0.1.0-alpha.11]

- No changes. Version aligned with the Python and TypeScript fix release.

## [0.1.0-alpha.10]

- Ask a yes/no question by passing a string to `watch`. Helpers for all six question types assign IDs in order and skip any explicit IDs.
- Use `Protocol.Question` factories with or without IDs. File, camera and image-sequence overloads accept one question or a list.

## [0.1.0-alpha.9]

- Add `watch()` for files, images and live sources (HTTP(S), RTSP) with the OpenWatch Media runtime, and pipeline compressed live input under a negotiated count and size window.

## [0.1.0-alpha.8]

- Zero polls, negative waits indefinitely, and expired reads throw `TIMEOUT`. Both readers drain before reporting terminal errors. Use event record constructors in place of static factories.
- Use typed results and events in place of JSON convenience methods. Read answer and event fields on the matching record. Successful sendVp9 calls return a long.
- The JSON codec, replay buffer, close-code policy and individual filter machines are package-private.
- The socket session handles heartbeat, reconnect and replay. A socket that completes after a timeout or interruption is closed.
