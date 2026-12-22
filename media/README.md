# OpenWatch Media

OpenWatch alpha.10 sets up Media automatically. The SDKs use a shared GStreamer process for RTSP camera capture and optional local VP9 encoding. The worker can either extract compressed H.264, H.265 or JPEG from RTP, or decode and encode video to VP9. Camera credentials stay on the client.

See [capture and installation](../docs/guides/vp9-source.md) for runtime discovery, offline builds and local tests. See the [compressed forwarding contract](../spec/ingress-forwarding.md) for the required gateway changes.

The worker lives in [gst_vp9.cpp](gst_vp9.cpp). [Packaging](packaging/) builds platform wheels, npm packages and native archives from the same payload.
