# Examples

Live examples need `RESPAN_API_KEY`.
Clips are passed as paths and are not stored in this repository.

| Example | Shows |
|---|---|
| [`vp9_camera.py`](vp9_camera.py) | Encode OpenCV frames locally with FFmpeg and stream raw VP9 via `V3Client`. See [setup](../../docs/guides/local-vp9.md). |
| [`cv2_pipeline.py`](cv2_pipeline.py) | Full end-to-end pipeline: OpenCV capture, dynamic `max_fps` pacing, `transform` hook, built-in `stream.ring` FrameSync, `watches`/`filters`/`events`/`stream.values`, `stream.ask()`, `timeline`, and offline `replay()` |
| [`robot_success.py`](robot_success.py) | Pushing frames from a video file with `watches`, `filters`, `timeline`, and `record=` |
| [`fall_alert.py`](fall_alert.py) | Follow-up `stream.ask()` verification, `RingBuffer` keyframe snapshots, live or exhaustive mode |
| [`replay_tuning.py`](replay_tuning.py) | Re-tuning filter thresholds offline from a recording with zero extra inference |
| [`traffic_live.py`](traffic_live.py) | Live HLS/RTSP camera (`LiveStream`) pushed into `client.live.connect(...)` with follow-up `stream.ask()` |
| [`live_dashboard/`](live_dashboard/) | Local SSE dashboard showing answered frames alongside model answers (`pip install -e ".[examples]"`) |

```bash
RESPAN_API_KEY=... python examples/robot_success.py robot.mp4 --record runs/robot.jsonl
python examples/replay_tuning.py runs/robot.jsonl --watch inside --debounce 0.2 0.6 1.5
RESPAN_API_KEY=... python examples/fall_alert.py cctv.mp4 --live
RESPAN_API_KEY=... python examples/traffic_live.py --minutes 3
RESPAN_API_KEY=... python examples/live_dashboard/server.py   # then open http://localhost:8765
```

Output from runs (recordings, snapshots) goes to `runs/`, which git ignores.
