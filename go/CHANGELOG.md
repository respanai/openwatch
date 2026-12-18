# Changelog

## [0.1.0-alpha.8] (unreleased)

- Use the stream and filter APIs instead of replay buffers, raw messages, transition tables and test-only observation helpers. Use IsHTTPRetryStatus to check retry policy.
- One worker now owns reconnect, replay and shutdown. Frame submission uses a bounded channel and preserves sequence order across senders.
- Standalone server errors fail the stream. Unknown WebSocket close codes stop retries.
