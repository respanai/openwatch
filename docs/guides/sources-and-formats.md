# Sources and formats

Choose one input format per stream. Use a separate stream to change between images and VP9.

| Input | Python | TypeScript |
|---|---|---|
| Raw VP9 packet | `await stream.send_vp9(packet)` | `stream.sendVp9(packet)` |
| JPEG, PNG or WebP bytes | `await stream.send_image(data)` | `stream.sendImage(data)` |
| RTSP or file | `Vp9Source` from `openwatch` | `Vp9Source` from `openwatch/node` |
| Uncompressed pixels | `Vp9FrameEncoder` | `WebCodecsVp9Encoder` in supported browsers |

## Send encoded images

The gateway must support image transcoding. In Python, `OpenCVSource` can read from a webcam or a file. It yields encoded frames.

```python
from openwatch import OpenCVSource

async for frame in OpenCVSource(0).frames(fps=5):
    await stream.send_image(frame.data)
```

Match answers to inputs with [client_seq](../reference/spec.md#matching-results-to-input-images). The [OpenCV example](../../python/examples/cv2_pipeline.py) applies a crop before encoding.

## Send VP9 directly

Use [Vp9Source](vp9-source.md) for files and cameras, or [encode local frames](local-vp9.md). Send one raw packet per call, starting with a keyframe. Strip any IVF or WebM container first. For prerecorded material, supply elapsed milliseconds from the media timestamps so the timeline follows the recording even when you send faster than playback.
