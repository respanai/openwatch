# Python streaming examples

From the Python directory, install `pip install -e ".[examples]"` and set `RESPAN_API_KEY`. Use a gateway that supports protocol v2. The image examples also require gateway transcoding.

| Run with `python` | Purpose |
|---|---|
| `examples/vp9_camera.py` | Use OpenCV and local FFmpeg for VP9. |
| `examples/cv2_pipeline.py 0` | Crop webcam frames before sending JPEGs. |
| `examples/traffic_live.py --url CAMERA_URL` | Watch traffic and record answers. |
| `examples/robot_success.py clip.mp4 --record run.jsonl` | Follow a robot task. |
| `examples/replay_tuning.py run.jsonl --watch inside` | Compare thresholds offline. |
| `examples/fall_alert.py clip.mp4` | Save candidate images for review. |
| `-m examples.live_dashboard.server --url CAMERA_URL` | Serve an answered-frame dashboard on port 8765. |

The [shared image loop](image_loop.py) matches results by sequence and holds up to 64 recent images. Older unmatched images are evicted. See [VP9 capture](../../docs/guides/local-vp9.md) for direct streaming.
