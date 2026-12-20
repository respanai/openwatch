#include "openwatch.hpp"
#include <iostream>
#include <regex>
#include <string>

// Loopback only. Never use a production API key for this harness.
int main(int argc, char** argv) {
    if (argc != 3 || !std::regex_match(argv[1], std::regex(R"(https?://(localhost|127\.0\.0\.1|\[::1\])(:[0-9]+)?(/.*)?)"))) {
        std::cerr << "usage: watch_e2e http://127.0.0.1:PORT INPUT\n";
        return 2;
    }
    try {
        openwatch::OpenWatchClient client("test", argv[1]);
        const char* cfg = R"({"model":"span-03","res":640,"questions":[{"id":"door","text":"door open?","type":"yes_no"}]})";
        size_t count = 0;
        client.watch(argv[2], cfg, [&](const auto& frame) {
            std::cout << "{\"seq\":" << frame.seq << ",\"t\":" << frame.t << "}" << std::endl;
            ++count;
            return true;
        });
        std::cout << "{\"count\":" << count << "}" << std::endl;
        return count ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
