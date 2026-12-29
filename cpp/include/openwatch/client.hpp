#pragma once

#include "openwatch/engine.hpp"
#include "openwatch/error.hpp"
#include <respan/span03/client.hpp>

namespace openwatch {
using respan::span03::DEFAULT_BASE_URL;
using respan::span03::DEFAULT_MODEL;
using respan::span03::MIN_CHOICE_OPTIONS;
using respan::span03::MAX_CHOICE_OPTIONS;
using respan::span03::HTTP_REQUEST_TIMEOUT_S;
using respan::span03::WS_CONNECT_TIMEOUT_S;
using respan::span03::END_DRAIN_TIMEOUT_S;
using respan::span03::ACK_INTERVAL_S;
using respan::span03::DEFAULT_HOLD_SECONDS;
using respan::span03::MAX_RESULT_QUEUE;
using respan::span03::MAX_EVENT_QUEUE;
using respan::span03::MAX_OUTBOUND_QUEUE;
using respan::span03::MAX_WS_TX_BUFFER_BYTES;
using respan::span03::StreamState;
using respan::span03::stream_state_to_string;
using respan::span03::CreateStreamResponse;
using respan::span03::StreamStatus;
using respan::span03::Question;
using respan::span03::Answer;
using respan::span03::FrameResult;
using respan::span03::LiveStream;

// Keep OpenWatch's URL precedence independent of the Respan environment.
class OpenWatchClient : public respan::span03::SpanClient {
public:
    explicit OpenWatchClient(const std::string& api_key, const std::string& base_url = "");
};
} // namespace openwatch
