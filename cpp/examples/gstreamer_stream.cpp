#include "openwatch.hpp"

#include <gst/app/gstappsink.h>
#include <gst/gst.h>

#include <chrono>
#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <vector>
#include <iostream>
#include <string>

/**
 * Real-time GStreamer -> OpenWatch Span-03 protocol v2 VP9 streaming example (pure C++17 SDK).
 *
 * Pulls RTSP, a video file, or videotestsrc, encodes
 * directly to raw VP9 with a 2-second keyframe cadence (`keyframe-max-dist=2*fps`),
 * and pushes GstBuffer payloads directly into `openwatch::LiveStream::send_vp9`.
 *
 * Usage:
 *   RESPAN_API_KEY=... ./gstreamer_stream rtsp://camera/stream1
 *   RESPAN_API_KEY=... ./gstreamer_stream videotestsrc
 */
int main(int argc, char** argv) try {
    const char* key = std::getenv("RESPAN_API_KEY");
    if (!key || !*key) {
        std::cerr << "Set RESPAN_API_KEY before running gstreamer_stream.\n";
        return 1;
    }

    const std::string source = argc > 1 ? argv[1] : "videotestsrc";
    const int fps = 5;
    const int res = 640;
    const int keyint = fps * 2;

    gst_init(&argc, &argv);

    const bool live = source.rfind("rtsp://", 0) == 0 || source.rfind("rtsps://", 0) == 0;
    const bool test = source == "videotestsrc";
    // The input is a property, never part of the pipeline language.
    const std::string src_desc = test ? "videotestsrc num-buffers=25" :
        (live ? "rtspsrc name=input protocols=tcp latency=100 ! decodebin"
              : "filesrc name=input ! decodebin");

    const std::string pipeline_desc =
        src_desc +
        " ! videorate ! video/x-raw,framerate=" + std::to_string(fps) + "/1" +
        " ! videoconvert ! videoscale ! video/x-raw,width=" + std::to_string(res) +
        " ! vp9enc deadline=1 cpu-used=8 keyframe-max-dist=" + std::to_string(keyint) +
        " ! appsink name=ow_sink emit-signals=false sync=false max-buffers=4 drop=false";

    GError* err = nullptr;
    auto stop = [](GstElement* pipeline) {
        gst_element_set_state(pipeline, GST_STATE_NULL);
        gst_object_unref(pipeline);
    };
    std::unique_ptr<GstElement, decltype(stop)> pipeline(
        gst_parse_launch(pipeline_desc.c_str(), &err), stop);
    if (!pipeline || err) {
        std::cerr << "Failed to build GStreamer pipeline: "
                  << (err ? err->message : "unknown") << "\n";
        if (err) {
            g_error_free(err);
        }
        return 1;
    }

    using Element = std::unique_ptr<GstElement, decltype(&gst_object_unref)>;
    auto element = [&](const char* name) {
        Element item(gst_bin_get_by_name(GST_BIN(pipeline.get()), name), gst_object_unref);
        if (!item) throw std::runtime_error("missing GStreamer element");
        return item;
    };
    if (!test) {
        auto input = element("input");
        g_object_set(input.get(), "location", source.c_str(), nullptr);
    }
    auto output = element("ow_sink");
    auto* sink = GST_APP_SINK(output.get());
    std::unique_ptr<GstBus, decltype(&gst_object_unref)> bus(
        gst_element_get_bus(pipeline.get()), gst_object_unref);
    if (gst_element_set_state(pipeline.get(), GST_STATE_PLAYING) == GST_STATE_CHANGE_FAILURE)
        throw std::runtime_error("cannot start GStreamer pipeline");

    openwatch::OpenWatchClient client(key);
    auto stream = client.connect(
        R"({
            "model": "span-03",
            "res": 640,
            "questions": [
                {"id": "door", "text": "is the door open?", "type": "yes_no"}
            ]
        })",
        R"({
            "door": {"debounce": [0.4, 0.8]}
        })"
    );

    auto drain = [](auto receive, const char* prefix) {
        try {
            while (auto item = receive()) {
                std::cout << prefix << *item << "\n";
            }
        } catch (const openwatch::OpenWatchError& e) {
            if (e.code() != openwatch::ErrorCode::Timeout) throw;
        }
    };
    auto read_available = [&] {
        drain([&] { return stream.receive_result_json(0); }, "");
        drain([&] { return stream.receive_event_json(0); }, "[EVENT] ");
    };

    using Clock = std::chrono::steady_clock;
    auto last = Clock::now();
    bool sent = false;
    for (;;) {
        std::unique_ptr<GstSample, decltype(&gst_sample_unref)> sample(
            gst_app_sink_try_pull_sample(sink, 100 * GST_MSECOND), gst_sample_unref);
        if (auto* error = gst_bus_pop_filtered(bus.get(), GST_MESSAGE_ERROR)) {
            gst_message_unref(error);
            throw std::runtime_error("GStreamer source or encoder failed");
        }
        if (sample) {
            auto* buffer = gst_sample_get_buffer(sample.get());
            if (!buffer) throw std::runtime_error("missing VP9 buffer");
            std::vector<uint8_t> bytes(gst_buffer_get_size(buffer));
            if (gst_buffer_extract(buffer, 0, bytes.data(), bytes.size()) != bytes.size())
                throw std::runtime_error("incomplete VP9 buffer");
            stream.send_vp9(bytes);
            sent = true;
            last = Clock::now();
        } else if (gst_app_sink_is_eos(sink)) {
            if (!sent || live) throw std::runtime_error("unexpected end of video");
            break;
        } else if (Clock::now() - last > std::chrono::seconds(15)) {
            throw std::runtime_error("GStreamer frame timeout");
        }
        read_available();
    }
    pipeline.reset();
    stream.close();
    read_available();

    std::cout << "Final values: " << stream.values_json() << "\n";
    std::cout << "Timeline:\n" << stream.timeline_text() << "\n";
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
}
