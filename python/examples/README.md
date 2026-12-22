# Stream webcam frames as VP9

Install OpenCV and the SDK from the Python directory with `python -m pip install "openwatch==0.1.0a10" opencv-python`.
Install FFmpeg with `libvpx-vp9` support, set `RESPAN_API_KEY`, then run
`python examples/vp9_camera.py`.

The [camera example](vp9_camera.py) reads frames with OpenCV, encodes them with
`Vp9FrameEncoder` and sends them to the stream. For other inputs, see
[local VP9](../../docs/guides/local-vp9.md) and [sending images](../../docs/guides/sources-and-formats.md).
