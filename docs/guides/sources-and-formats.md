# Sources and formats

In the [source preview](../quickstart.md), pass a file or camera URL to `watch()`. The SDK opens the source on your machine. The gateway receives media bytes. Camera credentials and playlist URLs stay local.

| Source | Default upload | When to encode locally |
|---|---|---|
| Local video or finite HTTP video | Original file | For a local file, choose VP9 to control sampling before upload |
| RTSP with H.264 or H.265 | Original compressed frames | Choose VP9 for limited uplink bandwidth or a gateway without compressed forwarding |
| HLS or continuous MPEG-TS | Original segments or transport packets | Use unencrypted full segments. Local VP9 capture from HLS is not supported |
| MJPEG | Individual JPEGs | Use the image path directly |
| Browser camera | Captured JPEGs | Choose VP9 on browsers with a compatible WebCodecs encoder |

**Gateway requirement** · Compressed live forwarding requires [Ingress support](../../spec/ingress-forwarding.md) and a matching [media runtime](vp9-source.md#install-openwatch-media) for RTSP. The SDK stops if the gateway refuses the requested encoding. It never silently changes to local VP9.

Forwarding a 30 fps H.264 camera at a requested 5 fps sends all compressed frames over your uplink. Ingress samples the decoded stream for inference. To sample before upload, use local VP9 capture (`encode_locally=True` in Python).

## Send frames yourself

Choose one input format per stream. Use a separate stream to change between images and VP9.

| Input | Python | TypeScript |
|---|---|---|
| Raw VP9 packet | `await stream.send_vp9(packet)` | `stream.sendVp9(packet)` |
| JPEG, PNG or WebP bytes | `await stream.send_image(data)` | `stream.sendImage(data)` |
| RTSP or file | `Vp9Source` from `openwatch` | `Vp9Source` from `openwatch/node` |
| Uncompressed pixels | `Vp9FrameEncoder` | `WebCodecsVp9Encoder` in supported browsers |

## Send encoded images

The gateway must support image transcoding. Use your own capture loop to supply JPEG, PNG or WebP bytes. For example, to send one image from disk in Python, use the following code inside an open stream.

```python
from pathlib import Path

seq = await stream.send_image(Path("door.jpg").read_bytes())
```

Match answers to inputs with [client_seq](../reference/spec.md#matching-results-to-input-images).

## Send VP9 directly

Use [Vp9Source](vp9-source.md) for files and cameras, or [encode local frames](local-vp9.md). Send one raw packet per call, starting with a keyframe. Strip any IVF or WebM container first. For prerecorded material, supply elapsed milliseconds from the media timestamps so the timeline follows the recording even when you send faster than playback.
