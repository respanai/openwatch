#!/bin/sh
# Supply FFmpeg input options, e.g. -re -i video.mp4 or -rtsp_transport tcp -i "$RTSP_URL".
# Keep the frame rate, resolution and keyframe interval in sync with the SDK examples.
set -eu
exec ffmpeg -hide_banner -loglevel error -nostdin "$@" \
  -map 0:v:0 -an \
  -vf "fps=5,scale='min(iw,640)':'min(ih,640)':force_original_aspect_ratio=decrease:force_divisible_by=2" \
  -pix_fmt yuv420p -c:v libvpx-vp9 -deadline realtime -cpu-used 8 \
  -lag-in-frames 0 -auto-alt-ref 0 -g 10 -flush_packets 1 -f ivf pipe:1
