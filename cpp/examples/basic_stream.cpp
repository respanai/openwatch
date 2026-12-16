#include "openwatch.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

int main() {
    const char* key = std::getenv("RESPAN_API_KEY");
    if (!key || !*key) {
        std::cerr << "Set RESPAN_API_KEY before running basic_stream.\n";
        return 1;
    }

    const char* base_env = std::getenv("OPENWATCH_BASE_URL");
    std::string base_url = base_env ? std::string(base_env) : openwatch::DEFAULT_BASE_URL;

    openwatch::OpenWatchClient client(key, base_url);

    const std::string config = R"({
        "model": "span-03",
        "fps": 5,
        "res": 640,
        "questions": [
            {"id": "door", "text": "is the door open?", "type": "yes_no"},
            {"id": "people", "text": "how many people?", "type": "count"}
        ]
    })";
    const std::string filters = R"({
        "door": {"debounce": [0.4, 0.8]},
        "people": {"window": 1.0, "deadband": 0.5, "integer": true}
    })";

    auto stream = client.connect(config, filters);
    std::cout << "Connected stream: " << stream.stream_id() << "\n";

    // Push raw VP9 frames (seq=0 must be a keyframe; in production feed frames from GStreamer/FFmpeg/libvpx).
    auto kf = openwatch::synthetic_vp9_keyframe(640, 360);
    auto delta = openwatch::synthetic_vp9_delta();
    stream.send_vp9(kf);
    stream.send_vp9(delta);

    if (auto res = stream.receive_result_json(5000)) {
        std::cout << "Result: " << *res << "\n";
    }
    std::cout << "Values: " << stream.values_json() << "\n";
    std::cout << "Timeline:\n" << stream.timeline_text() << "\n";

    stream.close();
    return 0;
}
