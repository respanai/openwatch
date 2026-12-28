# OpenWatch C++17 SDK

C++17 SDK for Span-03, Respan's real-time video understanding model. Build with CMake, a C++17 compiler, OpenSSL and libcurl 7.62 or newer.

> **Status:** alpha pre-release (`0.1.0-alpha.10`). The API is stabilizing.

## Install with CMake

Use CMake 3.18 or newer for `SOURCE_SUBDIR`. Add the following to your project and replace `my_app` with your executable target.

```cmake
include(FetchContent)
FetchContent_Declare(openwatch
  URL https://github.com/respanai/openwatch/releases/download/v0.1.0-alpha.10/openwatch-cpp-0.1.0-alpha.10.tar.gz
  SOURCE_SUBDIR cpp)
FetchContent_MakeAvailable(openwatch)
target_link_libraries(my_app PRIVATE openwatch::openwatch)
```

## Build from source

The source build fetches a checksum-pinned Respan C++ SDK for Span-03. To supply that dependency locally, set `-DFETCHCONTENT_SOURCE_DIR_RESPAN=/path/to/unpacked/respan-cpp`. The installed `openwatch::openwatch` target includes the required Respan library and headers.

```bash
cmake -S cpp -B cpp/build -DCMAKE_BUILD_TYPE=Release
cmake --build cpp/build -j
ctest --test-dir cpp/build --output-on-failure
```

The default build installs the media worker under `bin/openwatch-media`. Use `-DOPENWATCH_MEDIA_DIR=/path/to/unpacked/bin` for a local runtime or `-DOPENWATCH_INSTALL_MEDIA=OFF` to omit it. At runtime, set `OPENWATCH_MEDIA_BIN` to override discovery. The SDK also checks the executable directory, its `openwatch-media` subdirectory, the configured install path and PATH.

## Ask a question with watch

```cpp
#include "openwatch.hpp"
#include <iostream>

void watch_lobby(const std::string& api_key) {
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
    client.watch("lobby.mp4", "Is anyone here?", on_result);
}
```

Plain text asks a yes/no question with ID `q1`. Return `false` to stop. For several questions, give each one an ID in the JSON config. Here `answer.question` distinguishes the two counts.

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

## Watch a video with a config

```cpp
#include "openwatch.hpp"
#include <iostream>

void watch_lobby(const std::string& api_key) {
    openwatch::OpenWatchClient client(api_key);
    const auto config = R"({"model":"span-03","res":640,"questions":[
        {"id":"people","type":"count","text":"How many people are visible?"}
    ]})";
    client.watch("lobby.mp4", config, [](const auto& frame) {
        std::cout << frame.t << " " << frame.answers.size() << "\n";
        return true;
    });
}
```

Return `false` to stop. Video files upload in their original format. Large videos use multipart transfer, job polling and paginated results. HTTP(S) files use local temporary storage. Still images, `watch_images(next, config, handler)` and HTTP MJPEG send one encoded image at a time. For images and locally encoded VP9, sending continues independently of decisions. A receiver thread runs callbacks serially, possibly while the next input is being read. At EOF, watch drains remaining results before returning. The image supplier returns an optional byte vector, with an empty optional marking the end.

Pass an RTSP or RTSPS camera URL to forward H.264, H.265 or JPEG via the worker without re-encoding. HLS accepts unencrypted TS and fMP4 playlists without byte ranges. Chunked HTTP `video/mp2t` sends groups of TS packets. Compressed streams require gateway support, checked before transmitting data. Callbacks for these streams run serially on a receiver thread.

Use `client.watch(input, config, handler, true)` to encode a local file or RTSP source as VP9. The worker can fall back to a local FFmpeg executable for this mode.

## Low-level streaming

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

## Documentation

- [Full C++ guide](https://openwatch.dev/docs/sdks/cpp/): every option, input and example
- [Quickstart](https://openwatch.dev/docs/quickstart/), [Watches](https://openwatch.dev/docs/concepts/watches/), [Events and values](https://openwatch.dev/docs/concepts/events/) and [Filters](https://openwatch.dev/docs/concepts/filters/)
- [Capture RTSP cameras and files with Vp9Source](https://openwatch.dev/docs/guides/vp9-source/)
- Source of these docs: [`docs/`](https://github.com/respanai/openwatch/tree/main/docs) in respanai/openwatch

## License

Apache-2.0
