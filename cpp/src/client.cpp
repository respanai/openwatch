#include "openwatch/client.hpp"

#include <cstdlib>

namespace openwatch {
namespace {
std::string endpoint(const std::string& url) {
    constexpr auto whitespace = " \t\r\n\f\v";
    if (url.find_first_not_of(whitespace) != std::string::npos) return url;
    if (const auto* env = std::getenv("OPENWATCH_BASE_URL")) {
        if (std::string(env).find_first_not_of(whitespace) != std::string::npos) return env;
    }
    return DEFAULT_BASE_URL;
}
} // namespace

OpenWatchClient::OpenWatchClient(const std::string& api_key, const std::string& base_url)
    : SpanClient(api_key, endpoint(base_url)) {}
} // namespace openwatch
