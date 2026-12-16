#include "openwatch.hpp"

#include <gst/app/gstappsink.h>
#include <gst/gst.h>

#include <cstdlib>
#include <iostream>
#include <string>

/**
 * Real-time GStreamer -> OpenWatch Span-03 v3 VP9 streaming example (pure C++17 SDK).
 *
 * Pulls RTSP (H.264/H.265), V4L2/AVFoundation webcam, or videotestsrc, encodes
 * directly to raw VP9 with a 2-second keyframe cadence (`keyframe-max-dist=2*fps`),
 * and pushes GstBuffer payloads directly into `openwatch::LiveStream::send_vp9`.
 *
 * Usage:
 *   RESPAN_API_KEY=... ./gstreamer_stream rtsp://camera/stream1
 *   RESPAN_API_KEY=... ./gstreamer_stream videotestsrc
 */
int main(int argc, char** argv) {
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
    GstElement* pipeline = gst_parse_launch(pipeline_desc.c_str(), &err);
    if (!pipeline || err) {
        if (pipeline) gst_object_unref(pipeline);
        std::cerr << "Failed to build GStreamer pipeline: "
                  << (err ? err->message : "unknown") << "\n";
        if (err) {
            g_error_free(err);
        }
        return 1;
    }

    if (!test) {
        GstElement* input = gst_bin_get_by_name(GST_BIN(pipeline), "input");
        g_object_set(input, "location", source.c_str(), nullptr);
        gst_object_unref(input);
    }
    GstElement* sink = gst_bin_get_by_name(GST_BIN(pipeline), "ow_sink");
    openwatch::OpenWatchClient client(key);
    auto stream = client.connect(
        R"({
            "model": "span-03",
            "fps": 5,
            "res": 640,
            "questions": [
                {"id": "door", "text": "is the door open?", "type": "yes_no"}
            ]
        })",
        R"({
            "door": {"debounce": [0.4, 0.8]}
        })"
    );

    gst_element_set_state(pipeline, GST_STATE_PLAYING);

    while (GstSample* sample = gst_app_sink_pull_sample(GST_APP_SINK(sink))) {
        GstBuffer* buf = gst_sample_get_buffer(sample);
        GstMapInfo map{};
        if (buf && gst_buffer_map(buf, &map, GST_MAP_READ)) {
            stream.send_vp9(map.data, map.size);
            gst_buffer_unmap(buf, &map);
        }
        gst_sample_unref(sample);

        if (auto res_json = stream.receive_result_json(10)) {
            std::cout << *res_json << "\n";
        }
        while (auto ev = stream.receive_event_json(0)) {
            std::cout << "[EVENT] " << *ev << "\n";
        }
    }

    gst_element_set_state(pipeline, GST_STATE_NULL);
    gst_object_unref(sink);
    gst_object_unref(pipeline);
    stream.close();

    std::cout << "Final values: " << stream.values_json() << "\n";
    std::cout << "Timeline:\n" << stream.timeline_text() << "\n";
    return 0;
}
