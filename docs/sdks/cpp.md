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
- **Modern CMake integration**: Static library target `openwatch` with `openwatch::openwatch` alias, a pinned Respan archive fetched by CMake, IXWebSocket and OpenSSL, and cross-platform macOS + Linux support.

## Prerequisites

- CMake >= 3.18
- C++17 compiler (Clang, GCC, or MSVC)
- OpenSSL 3 (auto-discovered from `/opt/homebrew/opt/openssl@3` on macOS or system OpenSSL on Linux)
- libcurl 7.62 or newer

## Install with CMake

Use CMake 3.18 or newer for `SOURCE_SUBDIR`. Add the following to your project and replace `my_app` with your executable target.

```cmake
include(FetchContent)
FetchContent_Declare(openwatch
  URL https://github.com/respanai/openwatch/releases/download/v0.1.0-alpha.12/openwatch-cpp-0.1.0-alpha.12.tar.gz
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

## Ask a question with watch

Set `RESPAN_API_KEY` and save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory.

```cpp
#include "openwatch.hpp"
#include <cstdlib>
#include <iostream>

int main() {
    const char* api_key = std::getenv("RESPAN_API_KEY");
    if (!api_key) return 1;
    const std::string source = "wildlife.mp4";
    openwatch::OpenWatchClient client(api_key);
    auto on_result = [](const openwatch::FrameResult& frame) {
        for (const auto& answer : frame.answers) {
            std::cout << frame.t << "s " << answer.question << " " << answer.kind;
            if (auto value = std::get_if<bool>(&answer.value)) std::cout << " " << std::boolalpha << *value;
            if (auto count = std::get_if<double>(&answer.value)) std::cout << " " << *count;
            std::cout << "\n";
        }
        return true;
    };
    client.watch(source, "Is an animal visible?", on_result);
}
```

Plain text asks a yes/no question with ID `q1`. Return `false` to stop. For several questions, give each one an ID in the JSON config. Replace the watch call in the program above with the following block. Here `answer.question` distinguishes the two counts.

```cpp
const auto config = R"({
  "questions": [
    {"id": "people", "text": "How many people are visible?", "type": "count"},
    {"id": "cars", "text": "How many cars are visible?", "type": "count"}
  ]
})";
client.watch(source, config, on_result);
```

If you prefer typed questions, pass `openwatch::Question::count("How many people are visible?").with_id("people")` or a list of questions. The six helpers are `yes_no`, `count`, `moment`, `choice`, `points` and `boxes`.

IDs start at `q1` and skip all explicit IDs, including later ones. Points and boxes request heatmaps only when you pass `true`. Use `Question::yes_no(text)` for text that looks like JSON. The same question forms work with `watch_images` and with local encoding via `client.watch(source, question, on_result, true)`.

## Quickstart (C++17)

`OpenWatchClient(key)` reads `OPENWATCH_BASE_URL`
and defaults to `https://gateway.respan.ai`. A nonblank URL passed as the second argument takes precedence.

```cpp
#include "openwatch.hpp"
#include <cstdlib>
#include <iostream>

int main() {
    const char* key = std::getenv("RESPAN_API_KEY");
    if (!key) return 1;
    openwatch::OpenWatchClient client(key);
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

    openwatch::Vp9Source source("wildlife.mp4");
    if (auto first = source.next_frame()) stream.send_vp9(*first);
    if (auto res = stream.receive_result_json(5000)) {
        std::cout << *res << "\n";
    }
    std::cout << "Values: " << stream.values_json() << "\n";
    std::cout << "Timeline:\n" << stream.timeline_text() << "\n";
    stream.close();
}
```

See [`examples/basic_stream.cpp`](../../cpp/examples/basic_stream.cpp) and [`examples/gstreamer_stream.cpp`](../../cpp/examples/gstreamer_stream.cpp) for complete working programs.
