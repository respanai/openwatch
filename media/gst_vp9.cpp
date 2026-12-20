// Optional local media worker. GStreamer runs in this process. Stdout carries framed video only.
#include <gst/app/gstappsink.h>
#include <gst/gst.h>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#endif
#ifdef OPENWATCH_BUNDLE
#include <filesystem>
#if defined(_WIN32)
#include <windows.h>
#elif defined(__APPLE__)
#include <mach-o/dyld.h>
#endif
#endif

namespace {
using Clock = std::chrono::steady_clock;

#ifdef OPENWATCH_BUNDLE
// Locate plugins relative to the actual executable, even via PATH or a symlink.
void use_bundled_plugins() {
    namespace fs = std::filesystem;
#ifdef _WIN32
    std::wstring path(32768, L'\0');
    auto n = GetModuleFileNameW(nullptr, path.data(), static_cast<DWORD>(path.size()));
    if (!n || n >= path.size()) throw std::runtime_error("cannot locate media worker");
    path.resize(n);
#elif defined(__APPLE__)
    uint32_t size = 0;
    _NSGetExecutablePath(nullptr, &size);
    std::string path(size, '\0');
    if (_NSGetExecutablePath(path.data(), &size)) throw std::runtime_error("cannot locate media worker");
#else
    auto path = fs::read_symlink("/proc/self/exe");
#endif
    auto base = fs::canonical(path.c_str()).parent_path();
    auto plugins = (base / "plugins").u8string();
    g_setenv("GST_PLUGIN_SYSTEM_PATH_1_0", plugins.c_str(), TRUE);
    g_setenv("GST_PLUGIN_PATH_1_0", "", TRUE);
    g_setenv("GST_PLUGIN_PATH", "", TRUE);
    g_setenv("GST_REGISTRY_FORK", "no", TRUE);
    // Do not use or rewrite the host's system-wide plugin registry.
    const auto cache = fs::u8path(g_get_user_cache_dir()) / "openwatch" /
        ("registry-" + std::to_string(g_str_hash(plugins.c_str())) + ".bin");
    g_setenv("GST_REGISTRY_1_0", cache.u8string().c_str(), TRUE);
}
#endif

int number(const char* s, int min, int max) {
    int n = 0;
    const char* end = s + std::strlen(s);
    auto result = std::from_chars(s, end, n);
    if (result.ec != std::errc() || result.ptr != end || n < min || n > max)
        throw std::runtime_error("invalid capture settings");
    return n;
}

struct Stop {
    void operator()(GstElement* pipeline) const {
        gst_element_set_state(pipeline, GST_STATE_NULL);
        gst_object_unref(pipeline);
    }
};

void configure_rtsp(GstElement*, GstElement* source, gpointer) {
    if (g_object_class_find_property(G_OBJECT_GET_CLASS(source), "protocols")) {
        gst_util_set_object_arg(G_OBJECT(source), "protocols", "tcp");
        g_object_set(source, "latency", 100u, "tcp-timeout", guint64(10000000), nullptr);
    }
}

void write_bytes(const void* data, size_t len) {
    if (std::fwrite(data, 1, len, stdout) != len)
        throw std::runtime_error("media pipe closed");
}

// Attach one video track. GStreamer's depayloaders handle SDP parameter sets,
// fragmented NALs and RTP/JPEG tables. Never decode in copy mode.
void link_track(GstElement* input, GstPad* pad, gpointer output) {
    std::unique_ptr<GstPad, decltype(&gst_object_unref)> sink(
        gst_element_get_static_pad(GST_ELEMENT(output), "sink"), gst_object_unref);
    if (gst_pad_is_linked(sink.get())) return;
    std::unique_ptr<GstCaps, decltype(&gst_caps_unref)> caps(
        gst_pad_get_current_caps(pad), gst_caps_unref);
    if (!caps || gst_caps_is_empty(caps.get())) return;
    const auto* info = gst_caps_get_structure(caps.get(), 0);
    if (g_strcmp0(gst_structure_get_string(info, "media"), "video") != 0) return;
    const auto* codec = gst_structure_get_string(info, "encoding-name");
    if (!codec) return;
    const char* chain = nullptr;
    if (g_ascii_strcasecmp(codec, "H264") == 0)
        chain = "rtph264depay ! h264parse config-interval=-1 ! "
                "video/x-h264,stream-format=byte-stream,alignment=au ! identity";
    else if (g_ascii_strcasecmp(codec, "H265") == 0)
        chain = "rtph265depay ! h265parse config-interval=-1 ! "
                "video/x-h265,stream-format=byte-stream,alignment=au ! identity";
    else if (g_ascii_strcasecmp(codec, "JPEG") == 0)
        chain = "rtpjpegdepay";
    if (!chain) return;

    GError* error = nullptr;
    auto* track = gst_parse_bin_from_description(chain, TRUE, &error);
    if (error || !track) {
        if (track) gst_object_unref(track);
        g_clear_error(&error);
        return;
    }
    auto* pipeline = GST_BIN(GST_OBJECT_PARENT(input));
    if (!gst_bin_add(pipeline, track)) {
        gst_object_unref(track);
        return;
    }
    std::unique_ptr<GstPad, decltype(&gst_object_unref)> entry(
        gst_element_get_static_pad(track, "sink"), gst_object_unref);
    if (!entry || !gst_element_link(track, GST_ELEMENT(output)) ||
        !gst_element_sync_state_with_parent(track) ||
        gst_pad_link(pad, entry.get()) != GST_PAD_LINK_OK) {
        gst_element_set_state(track, GST_STATE_NULL);
        gst_bin_remove(pipeline, track);
    }
}

// Copy mode uses the worker's existing length-prefixed record layout, with
// a codec FourCC and a millisecond clock. This header stays inside the SDK.
void write_frame(GstSample* sample, int fps, uint64_t index, uint64_t pts, bool copy) {
    auto* buffer = gst_sample_get_buffer(sample);
    const auto size = gst_buffer_get_size(buffer);
    if (size == 0 || size > 16 * 1024 * 1024)
        throw std::runtime_error("invalid encoded frame length");
    if (!index) {
        int width = 0, height = 0;
        auto* caps = gst_sample_get_caps(sample);
        auto* info = caps ? gst_caps_get_structure(caps, 0) : nullptr;
        if (!info) throw std::runtime_error("missing video caps");
        gst_structure_get_int(info, "width", &width);
        gst_structure_get_int(info, "height", &height);
        if (!copy && (!width || !height || GST_BUFFER_FLAG_IS_SET(buffer, GST_BUFFER_FLAG_DELTA_UNIT)))
            throw std::runtime_error("missing initial VP9 keyframe");
        std::array<guint8, 32> header{'D','K','I','F',0,0,32,0,'V','P','9','0'};
        if (copy) {
            const auto* codec = gst_structure_has_name(info, "video/x-h264") ? "H264" :
                                gst_structure_has_name(info, "video/x-h265") ? "H265" :
                                gst_structure_has_name(info, "image/jpeg") ? "MJPG" : nullptr;
            if (!codec) throw std::runtime_error("unsupported camera format");
            std::memcpy(header.data() + 8, codec, 4);
        }
        GST_WRITE_UINT16_LE(header.data() + 12, width);
        GST_WRITE_UINT16_LE(header.data() + 14, height);
        GST_WRITE_UINT32_LE(header.data() + 16, copy ? 1000 : fps);
        GST_WRITE_UINT32_LE(header.data() + 20, 1);
        write_bytes(header.data(), header.size());
    }
    std::array<guint8, 12> packet{};
    GST_WRITE_UINT32_LE(packet.data(), size);
    GST_WRITE_UINT64_LE(packet.data() + 4, pts);
    write_bytes(packet.data(), packet.size());
    GstMapInfo map{};
    if (!gst_buffer_map(buffer, &map, GST_MAP_READ))
        throw std::runtime_error("could not map VP9 buffer");
    const size_t written = std::fwrite(map.data, 1, size, stdout);
    gst_buffer_unmap(buffer, &map);
    if (written != size || std::fflush(stdout) != 0)
        throw std::runtime_error("media pipe closed");
}

void capture(const std::string& source, int fps, int res, int keyint, bool copy = false) {
    const bool live = source.rfind("rtsp://", 0) == 0 || source.rfind("rtsps://", 0) == 0;
    const bool test = source == "videotestsrc";
    std::string desc;
    if (copy) {
        if (!live) throw std::runtime_error("copy mode requires an RTSP source");
        desc = "rtspsrc name=input protocols=tcp latency=100 tcp-timeout=10000000 "
               "appsink name=output sync=false max-buffers=2 drop=false";
    } else {
        // Only validated numbers enter the pipeline description. The URI is set as a property.
        desc = test ? "videotestsrc num-buffers=30" : "uridecodebin name=input";
        // Drop stale decoded frames on a slow live consumer, never encoded VP9 references.
        desc += " ! video/x-raw ! queue max-size-buffers=3 max-size-bytes=0 max-size-time=0";
        if (live) desc += " leaky=downstream";
        const auto cap = std::to_string(res);
        desc += " ! videorate ! videoconvert ! videoscale ! video/x-raw,format=I420,"
                "pixel-aspect-ratio=1/1,width=[2," + cap + "],height=[2," + cap +
                "],framerate=" + std::to_string(fps) + "/1"
                " ! vp9enc deadline=1 cpu-used=8 lag-in-frames=0 threads=2 keyframe-max-dist=" +
                std::to_string(keyint) +
                " ! appsink name=output sync=false max-buffers=2 drop=false";
    }
    GError* error = nullptr;
    std::unique_ptr<GstElement, Stop> pipeline(gst_parse_launch(desc.c_str(), &error));
    if (error || !pipeline) {
        g_clear_error(&error);
        throw std::runtime_error(copy ? "cannot build camera pipeline, check RTSP plugins"
                                      : "cannot build pipeline, check GStreamer plugins including vp9enc");
    }
    auto* bin = GST_BIN(pipeline.get());
    std::unique_ptr<GstElement, decltype(&gst_object_unref)> output(
        gst_bin_get_by_name(bin, "output"), gst_object_unref);
    if (copy) {
        std::unique_ptr<GstElement, decltype(&gst_object_unref)> input(
            gst_bin_get_by_name(bin, "input"), gst_object_unref);
        g_signal_connect(input.get(), "pad-added", G_CALLBACK(link_track), output.get());
        g_object_set(input.get(), "location", source.c_str(), nullptr);
    } else if (!test) {
        std::unique_ptr<GstElement, decltype(&gst_object_unref)> input(
            gst_bin_get_by_name(bin, "input"), gst_object_unref);
        std::unique_ptr<gchar, decltype(&g_free)> uri(
            live ? g_strdup(source.c_str()) : gst_filename_to_uri(source.c_str(), nullptr), g_free);
        if (!uri) throw std::runtime_error("invalid input path");
        if (live) g_signal_connect(input.get(), "source-setup", G_CALLBACK(configure_rtsp), nullptr);
        g_object_set(input.get(), "uri", uri.get(), nullptr);
    }
    auto* sink = GST_APP_SINK(output.get());
    std::unique_ptr<GstBus, decltype(&gst_object_unref)> bus(
        gst_element_get_bus(pipeline.get()), gst_object_unref);
    if (gst_element_set_state(pipeline.get(), GST_STATE_PLAYING) == GST_STATE_CHANGE_FAILURE)
        throw std::runtime_error("cannot start GStreamer pipeline");
    uint64_t count = 0;
    GstClockTime origin = GST_CLOCK_TIME_NONE;
    bool leading = true;
    auto last = Clock::now();
    for (;;) {
        std::unique_ptr<GstSample, decltype(&gst_sample_unref)> sample(
            gst_app_sink_try_pull_sample(sink, 100 * GST_MSECOND), gst_sample_unref);
        while (auto* msg = gst_bus_pop_filtered(bus.get(),
                static_cast<GstMessageType>(GST_MESSAGE_ERROR | GST_MESSAGE_WARNING))) {
            bool failed = GST_MESSAGE_TYPE(msg) == GST_MESSAGE_ERROR;
            if (!failed && live) {
                GError* warning = nullptr;
                gst_message_parse_warning(msg, &warning, nullptr);
                failed = g_error_matches(warning, GST_RESOURCE_ERROR, GST_RESOURCE_ERROR_READ);
                g_clear_error(&warning);
            }
            // GStreamer diagnostics may include camera credentials.
            gst_message_unref(msg);
            if (failed) throw std::runtime_error("GStreamer source, decoder or encoder failed");
        }
        if (sample) {
            auto pts = count;
            if (copy) {
                const auto* buffer = gst_sample_get_buffer(sample.get());
                if (!count && GST_BUFFER_FLAG_IS_SET(buffer, GST_BUFFER_FLAG_DELTA_UNIT)) {
                    if (Clock::now() - last > std::chrono::seconds(15))
                        throw std::runtime_error("camera keyframe timeout");
                    continue;
                }
                const auto time = GST_BUFFER_PTS(buffer);
                if (!GST_CLOCK_TIME_IS_VALID(time)) throw std::runtime_error("missing RTP timestamp");
                if (!count) origin = time;
                // An open GOP can include pictures before the first random
                // access point in presentation order. Skip only those pictures.
                if (time < origin) {
                    if (leading && Clock::now() - last < std::chrono::seconds(15)) continue;
                    throw std::runtime_error("camera clock reset");
                }
                if (time > origin) leading = false;
                pts = GST_TIME_AS_MSECONDS(time - origin);
            }
            write_frame(sample.get(), fps, count, pts, copy);
            ++count;
            last = Clock::now();
        } else if (gst_app_sink_is_eos(sink)) {
            if (!count || (live && !copy)) throw std::runtime_error("unexpected end of video");
            return;
        } else if (Clock::now() - last > std::chrono::seconds(15)) {
            throw std::runtime_error("GStreamer frame timeout");
        }
    }
}
} // namespace

#ifdef _WIN32
int wmain(int argc, wchar_t** wide) {
    _setmode(_fileno(stdout), _O_BINARY);
    if (argc != 5) return 1;
    std::array<std::string, 5> args;
    char* argv[5];
    for (int i = 0; i < argc; ++i) {
        gchar* value = g_utf16_to_utf8(reinterpret_cast<const gunichar2*>(wide[i]), -1, nullptr, nullptr, nullptr);
        if (!value) return 1;
        args[i] = value;
        g_free(value);
        argv[i] = args[i].data();
    }
#else
int main(int argc, char** argv) {
#endif
    try {
#ifdef OPENWATCH_BUNDLE
        use_bundled_plugins();
#endif
        if (argc != 5 || !*argv[4])
            throw std::runtime_error("usage: openwatch-gst-vp9 FPS MAX_EDGE KEYINT FILE_OR_RTSP");
        if (!gst_init_check(nullptr, nullptr, nullptr))
            throw std::runtime_error("cannot initialize GStreamer");
        if (std::strcmp(argv[1], "copy") == 0) {
            capture(argv[4], 0, 0, 0, true);
            return 0;
        }
        capture(argv[4], number(argv[1], 1, 240), number(argv[2], 64, 8192),
                number(argv[3], 1, 65535));
        return 0;
    } catch (const std::exception& error) {
        std::fprintf(stderr, "openwatch-gst-vp9: %s\n", error.what());
        return 1;
    }
}
