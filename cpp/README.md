# OpenWatch C++17 SDK

Native C++17 SDK for streaming VP9 video to Span-03, Respan's real-time video understanding model. It needs CMake, a C++17 compiler and OpenSSL, and turns answers into filtered events, current values and a timeline.

> **Status:** alpha pre-release (`0.1.0-alpha.6`). The API is stabilizing.

## Build

```bash
cmake -S cpp -B cpp/build -DCMAKE_BUILD_TYPE=Release
cmake --build cpp/build -j
ctest --test-dir cpp/build --output-on-failure
```

## Quickstart

```cpp
#include "openwatch.hpp"
#include <iostream>

int main() {
    openwatch::OpenWatchClient client("your_respan_api_key");
    auto stream = client.connect(
        R"({
            "model": "span-03",
            "fps": 5,
            "res": 640,
            "questions": [
                {"id": "door", "text": "is the door open?", "type": "yes_no"},
                {"id": "people", "text": "how many people?", "type": "count"}
            ]
        })",
        R"({
            "door": {"debounce": [0.4, 0.8]},
            "people": {"window": 1.0, "deadband": 0.5, "integer": true}
        })"
    );

    // Push raw VP9 frames from GStreamer, FFmpeg/libavcodec, or libvpx
    stream.send_vp9(vp9_keyframe_bytes);
    if (auto res = stream.receive_result_json(5000)) {
        std::cout << *res << "\n";
    }
    std::cout << "Values: " << stream.values_json() << "\n";
    std::cout << "Timeline:\n" << stream.timeline_text() << "\n";
    stream.close();
}
```

## Documentation

- [Full C++ guide](https://openwatch.dev/docs/sdks/cpp/): every option, input and example
- [Quickstart](https://openwatch.dev/docs/quickstart/), [Watches](https://openwatch.dev/docs/concepts/watches/), [Events and values](https://openwatch.dev/docs/concepts/events/) and [Filters](https://openwatch.dev/docs/concepts/filters/)
- [Capture RTSP cameras and files with Vp9Source](https://openwatch.dev/docs/guides/vp9-source/)
- Source of these docs: [`docs/`](https://github.com/respanai/openwatch/tree/main/docs) in respanai/openwatch

## License

Apache-2.0
