# OpenWatch Media

The optional native GStreamer worker, `openwatch-gst-vp9`, that `Vp9Source` uses to read RTSP cameras and local video
files and produce raw VP9 frames. All six SDKs can use it, with FFmpeg as a fallback.

How to install it, pick a backend, build it from source and stream from each SDK: see
[Capture with Vp9Source](../docs/guides/vp9-source.md), also at
[openwatch.dev](https://openwatch.dev/docs/guides/vp9-source/).

This folder holds the worker's source (`gst_vp9.cpp`, `CMakeLists.txt`) and its release packaging (`packaging/`).
