# Ingress changes for original media forwarding

This contract is implemented in the six development SDKs, the
[loopback gateway](mock-server/watch.mjs) and the development Ingress Worker
and container. Public gateway support has not been verified. Deploy and verify the receiver before advertising
that path. The published alpha.8 SDKs do not negotiate it.

## What crosses the network

The SDK opens every source locally. Camera addresses, source credentials, HLS
playlist URLs and local file paths stay on the client. Ingress never dials a
camera or follows a playlist.

Budget uplink and decoder capacity for the full input bitrate. For example,
a 30 fps H.264 camera targeting 5 fps inference still sends all 30 compressed
frames each second. Dropping frames before decoding can break inter-frame
references. Users who want to sample before upload can opt into local VP9.

| Source | Bytes sent by the SDK | Ingress work |
|---|---|---|
| RTSP or RTSPS with AVC | H.264 Annex B access units | Add a live H.264 decoder |
| RTSP or RTSPS with HEVC | H.265 Annex B access units | Add a live H.265 decoder |
| HLS with TS, continuous HTTP transport stream | MPEG-TS segments or integral groups of 188-byte packets | Add an incremental TS demuxer and video decoder |
| HLS with fragmented MP4 | Initialization segment followed by media segments | Add a fragmented MP4 demuxer and video decoder |
| RTSP MJPEG, HTTP MJPEG, snapshots, browser or OpenCV JPEG | Independent encoded images | Keep the image endpoint and add opt-in time-based sampling for live images |
| Local file or finite HTTP video, including animated GIF | Original file bytes | Keep the single upload and multipart job APIs |
| Explicit local VP9 or existing VP9 frames | Existing v2 frame header and raw VP9 | Keep the fast path unchanged |

The first four rows use the compressed live attachment. Supporting
video files in a batch decoder does not enable a continuous WebSocket decoder.
HLS playlists, RTP, RTMP, SRT, WHIP and camera passwords are outside this wire
contract. For now, SDKs reject unsupported live encodings. Local VP9 remains
an explicit choice for files and RTSP cameras.

## 1. Negotiate the input before receiving bytes

Keep the existing authenticated `POST /v1/streams` request and the returned
WebSocket URL. The SDK adds `encoding`, `fps` and `res` to the authenticated
attachment, preserving the routing query, stream token and result ACK cursor.
For example, a camera can use this query suffix.

```text
&encoding=h264&fps=5&res=640
```

Use integer `fps` from 1 to 30 and `res` from 64 to 1920 for this attachment.
Route `h264`, `h265`, `mpegts` and `fmp4` explicitly before image sniffing or
VP9 passthrough. Reject unsupported combinations before accepting the body.
Authenticate the existing stream once before allocating a decoder. The first
server message must confirm the selected input and the initial input cursor.

```json
{"type":"ack","seq":0,"encoding":"h264","input_next":0,"input_window":8,"input_window_bytes":16777216}
```

A missing or different encoding, or a nonzero cursor on a new attachment, is
an error. No compressed bytes may be sent on a legacy VP9 attachment. Do not
change the existing VP9 or image handshake.

## 2. Consume one binary message per input unit

All header fields use big-endian byte order. Payloads contain at most 16 MiB of
data and must be nonempty. Set the WebSocket message
limit to 16 MiB **plus the 17-byte header** on this route. Keep the image and
VP9 limits separate.

| Offset | Field | Meaning |
|---|---|---|
| 0 | u64 input index | Starts at zero and advances by one, including initialization units |
| 8 | u64 PTS in milliseconds | Relative presentation time for H.264/H.265. For TS/fMP4 use zero and read timestamps from the container |
| 16 | u8 flags | Bit 0 indicates a known random access point, bit 1 initialization, bit 2 discontinuity. Reserve the other bits |
| 17 | payload | One access unit, TS segment or chunk, MP4 init segment or media segment |

The SDK strips RTP and starts cameras at a keyframe with parameter sets.
Treat bit 0 as a hint. Parse later access units for keyframes and retain
SPS/PPS or VPS/SPS/PPS. Access units arrive in decode order, so the decoder
can see reordered presentation timestamps. Preserve state across chunks.
For fMP4, install the init segment before consuming fragments. On discontinuity,
flush the old decoder safely and require usable configuration and a fresh
random access point. A discontinuity on an init segment (flags 6) starts a
new timeline for the following media. Retain that reset across the init
segment even when the next media unit has flags 0. Preserve the last
outgoing timestamp as the lower bound for the new timeline. Reject input
index gaps, bad sizes and invalid headers explicitly.

## 3. Separate input flow control from model results

The receiver grants a sliding window of up to 8 unacknowledged units and
16 MiB of unacknowledged payload, excluding the headers. Both limits apply
simultaneously. The SDK reserves credit before each write. When either
limit would be exceeded, it continues reading results while waiting for
credit. A new attachment can advertise 1–32 units and 16–32 MiB. When
both fields are absent, the SDK uses one unit and 16 MiB. A partial or
invalid announcement fails the handshake.

After validating input and writing it to the decoder pipe, Ingress can
acknowledge several units at once. It sends credit after four writes or
about 4 ms, whichever comes first. It never waits for a decoded frame.
For example, this message releases input indices 0 through 3.

```json
{"type":"input_ack","next":4}
```

Each acknowledgement must advance the input cursor without exceeding
the number of units sent. The sender refunds the exact payload lengths
in that range. At EOF, wait for all input credit before sending `end`.

One input may produce zero, one or many results. Result acknowledgements
`{"type":"ack","seq":N}` cover output sequences below N. Keep these two
counters independent. The container pauses after 32 VP9 outputs awaiting
model results. Never silently drop a referenced compressed frame.

## 4. Sample and transcode once

Use one persistent decoder and VP9 encoder per live stream. Start with
H.264 and H.265. Reuse them for TS and fMP4 after demuxing. Ignore audio.
Sample decoded frames by presentation time, targeting 5 fps by default.
Keep genuine gaps and avoid duplicating sparse input. Scale the long edge to
at most `res`, preserve aspect ratio, avoid upscaling and use even dimensions.
Start VP9 with a keyframe and keep each frame at or below 1 MiB.

Send the existing v2 `seq:u64 | t_ms:u64 | vp9` to the model. Assign contiguous
output sequences from zero, with nondecreasing timestamps relative to stream
start. Return the output position in `video_ms` on result messages so uneven
sampling is represented correctly. SDKs fall back to the nominal sample clock
where the field is absent.

The transparent image route still delivers ordinary snapshots one-for-one.
A live image producer can opt into arrival-time sampling with `sample_fps=5`.
Each skipped input gets `{"type":"dropped","reason":"sampled","count":1,"client_seq":N}`.
Only enable this for consumers handling skipped indices. The SDK image
helpers leave sampling off. The separate `fps` parameter on this path sets
encoder and replay settings.

## 5. Finish and recover

On `{"type":"end"}` drain queued inputs, decoder and encoder before sending
upstream end. Forward remaining results and then `ended`. Surface errors
and premature closure. Tear down subprocesses, sockets and buffers on
failure, cancellation, idle timeout and disconnect.

Existing VP9 replay stays in place. The first compressed relay implementation
fails closed if its attachment is lost. A new watch starts at a fresh keyframe.
Transparent resume would require both peers to retain input state, agree on
`input_next`, and replay from a safe random access point with the original
timestamps. Do not infer a compressed input cursor from a VP9 output ACK.

## Acceptance before rollout

- Run six SDKs against a local receiver with a simulated model. Verify the
  first attachment, legacy refusal, early exit, delayed results during an idle
  source, and zero or multiple results per input. The SDK mock tests framing
  and delivery only. It does not perform live decoding.
- Use real H.264 and HEVC cameras or recordings, TS and fragmented MP4 HLS
  fixtures with audio, initialization, discontinuities and variable frame
  rates. Check decodability, first keyframe, output timestamps, scale and
  zero sequence gaps. Verify 10 seconds of 30 fps input yields about 50
  sampled frames at 5 fps, even when input arrives in bursts.
- Exercise malformed inputs, oversize messages, slow upstream, disconnect,
  token rejection and shutdown. Check bounded memory and no orphan processes.
- Re-run image, VP9, single upload and multipart regression suites. Confirm
  direct VP9 bypasses the transcoder. Verify public routing separately from
  local container tests before enabling the new modes.
