#include "openwatch.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "Usage: basic_stream <video-file-or-rtsp-url>\n";
        return 1;
    }
    const char* key = std::getenv("RESPAN_API_KEY");
    if (!key || !*key) {
        std::cerr << "Set RESPAN_API_KEY before running basic_stream.\n";
        return 1;
    }

    openwatch::OpenWatchClient client(key);

    const std::string config = R"({
        "model": "span-03",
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

    openwatch::Vp9Source source(argv[1]);
    auto stream = client.connect(config, filters);
    std::cout << "Connected stream: " << stream.stream_id() << "\n";

    for (int i = 0; i < 2; ++i) {
        auto frame = source.next_frame();
        if (!frame) break;
        stream.send_vp9(*frame);
    }

    if (auto res = stream.receive_result_json(5000)) {
        std::cout << "Result: " << *res << "\n";
    }
    std::cout << "Values: " << stream.values_json() << "\n";
    std::cout << "Timeline:\n" << stream.timeline_text() << "\n";

    stream.close();
    return 0;
}
