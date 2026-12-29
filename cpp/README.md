# OpenWatch C++17 SDK

C++17 SDK for Span-03, Respan's real-time video understanding model. Build with CMake, a C++17 compiler, OpenSSL and libcurl 7.62 or newer.

> **Status:** alpha pre-release (`0.1.0-alpha.12`). The API is stabilizing.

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

## Build from source

The source build fetches a checksum-pinned Respan C++ SDK for Span-03. To supply that dependency locally, set `-DFETCHCONTENT_SOURCE_DIR_RESPAN=/path/to/unpacked/respan-cpp`. The installed `openwatch::openwatch` target includes the required Respan library and headers.

```bash
cmake -S cpp -B cpp/build -DCMAKE_BUILD_TYPE=Release
cmake --build cpp/build -j
ctest --test-dir cpp/build --output-on-failure
```

The default build installs the media worker under `bin/openwatch-media`. Use `-DOPENWATCH_MEDIA_DIR=/path/to/unpacked/bin` for a local runtime or `-DOPENWATCH_INSTALL_MEDIA=OFF` to omit it. At runtime, set `OPENWATCH_MEDIA_BIN` to override discovery. The SDK also checks the executable directory, its `openwatch-media` subdirectory, the configured install path and PATH.

OpenWatch alpha.12 uses the Respan SDK for Span-03 requests. `watch()` uploads the original file to `/v1/streams/videos` by default. Set `RESPAN_API_KEY` on the server.

## Ask a question with watch

Save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory.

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

[Full C++ guide](https://openwatch.dev/docs/sdks/cpp/) · [Multiple questions](https://openwatch.dev/docs/quickstart/#ask-several-questions-at-once) · [Media setup](https://openwatch.dev/docs/guides/vp9-source/) · [Migration guide](https://openwatch.dev/docs/quickstart/#upgrading-to-alpha12)

## License

Apache-2.0
