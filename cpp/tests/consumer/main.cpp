#include <openwatch.hpp>
#include <type_traits>

static_assert(std::is_same_v<openwatch::Question, respan::span03::Question>);
static_assert(std::is_same_v<openwatch::OpenWatchError, respan::span03::SpanError>);
static_assert(std::is_same_v<openwatch::FrameResult, respan::span03::FrameResult>);
static_assert(std::is_same_v<openwatch::LiveStream, respan::span03::LiveStream>);

int main() {
    openwatch::OpenWatchClient client("test", "https://example.org");
    openwatch::FilterEngine engine(R"([{"id":"n","type":"count","text":"Count?"}])");
    engine.process_frame(R"({"seq":0,"t":0.0,"answers":[{"question":"n","value":{"count":3},"confidence":0.99}]})");
    return std::get<double>(engine.values().at("n")) == 3.0 ? 0 : 1;
}
