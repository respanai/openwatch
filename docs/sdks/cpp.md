# OpenWatch C++17 SDK

For files and RTSP cameras, use [`client.watch()` with OpenWatch Media](../quickstart.md#c). Use the lower-level API below for custom frame handling.

C++17 SDK for the OpenWatch Span-03 protocol v2 real-time video perception API. Build with CMake, a C++17 compiler, OpenSSL and libcurl 7.62 or newer.

For RTSP cameras or files, see the [VP9 source guide](../guides/vp9-source.md)
for the shared native GStreamer worker and FFmpeg fallback.

See [runtime setup](../guides/vp9-source.md#install-openwatch-media) for automatic installation, supported platforms and offline builds. The SDK forwards original video files by default. Compressed live forwarding requires gateway support.

## Features

- **Span-03 protocol v2 HTTP + WebSocket transport**: `POST /v1/streams`, `GET /v1/streams/{id}`, `DELETE /v1/streams/{id}`, binary `seq:u64 | t_ms:u64 | vp9` framing, raw `send_image()` for gateway, bidirectional acks, keyframe-aligned VP9 replay on transient disconnects (`1001`, `1006`, `1011`), zero duplicate sequence numbers across reconnects, and fail-fast handling of permanent close codes (`4001`, `4004`, `4009`, `4400`, `4402`).
- **Native VP9 header inspection**: Pure C++17 bitstream parser validating VP9 frame markers, profiles, keyframe sync codes (`0x49 0x83 0x42`), and dimensions.
- **Complete 8-Filter perception engine**: Conforms to all 50 shared cases in `spec/signals/*.json` (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer` with round-half-to-even, and `min_conf`), plus `values_json()`, `events_json()`, and `timeline_text()` bounded at 10,000 events.
- **Modern CMake integration**: Static library target `openwatch` with `openwatch::openwatch` alias, pinned `FetchContent` dependencies (`nlohmann/json` v3.11.3 and `IXWebSocket` v11.4.5 with OpenSSL), and cross-platform macOS + Linux support.

## Prerequisites

- CMake >= 3.16
- C++17 compiler (Clang, GCC, or MSVC)
- OpenSSL 3 (auto-discovered from `/opt/homebrew/opt/openssl@3` on macOS or system OpenSSL on Linux)
- libcurl 7.62 or newer

## Install with CMake

Use CMake 3.18 or newer for `SOURCE_SUBDIR`. Add the following to your project and replace `my_app` with your executable target.

```cmake
include(FetchContent)
FetchContent_Declare(openwatch
  URL https://github.com/respanai/openwatch/releases/download/v0.1.0-alpha.9/openwatch-cpp-0.1.0-alpha.9.tar.gz
  SOURCE_SUBDIR cpp)
FetchContent_MakeAvailable(openwatch)
target_link_libraries(my_app PRIVATE openwatch::openwatch)
```

## Build & Run Tests

```bash
cmake -S cpp -B cpp/build -DCMAKE_BUILD_TYPE=Release
cmake --build cpp/build -j
ctest --test-dir cpp/build --output-on-failure
```

If `gstreamer-1.0` and `gstreamer-app-1.0` are available via `pkg-config`, `examples/gstreamer_stream.cpp` is built automatically.

## Quickstart (C++17)

`OpenWatchClient(key)` reads `OPENWATCH_BASE_URL`
and defaults to `https://gateway.respan.ai`. A nonblank URL passed as the second argument takes precedence.

```cpp
#include "openwatch.hpp"
#include <iostream>

int main() {
    openwatch::OpenWatchClient client("your_respan_api_key");
    auto stream = client.connect(
        R"({
            "model": "span-03",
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

See [`examples/basic_stream.cpp`](../../cpp/examples/basic_stream.cpp) and [`examples/gstreamer_stream.cpp`](../../cpp/examples/gstreamer_stream.cpp) for complete working programs.
