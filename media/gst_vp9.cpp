// Optional local media worker. GStreamer runs in this process. Only VP9 IVF goes to stdout.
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

void write_frame(GstSample* sample, int fps, uint64_t index) {
    auto* buffer = gst_sample_get_buffer(sample);
    const auto size = gst_buffer_get_size(buffer);
    if (size == 0 || size > 16 * 1024 * 1024)
        throw std::runtime_error("invalid encoded frame length");
    if (!index) {
        int width = 0, height = 0;
        auto* caps = gst_sample_get_caps(sample);
        auto* info = caps ? gst_caps_get_structure(caps, 0) : nullptr;
        if (!info || !gst_structure_get_int(info, "width", &width) ||
            !gst_structure_get_int(info, "height", &height) ||
            GST_BUFFER_FLAG_IS_SET(buffer, GST_BUFFER_FLAG_DELTA_UNIT))
            throw std::runtime_error("missing initial VP9 keyframe");
        std::array<guint8, 32> header{'D','K','I','F',0,0,32,0,'V','P','9','0'};
        GST_WRITE_UINT16_LE(header.data() + 12, width);
        GST_WRITE_UINT16_LE(header.data() + 14, height);
        GST_WRITE_UINT32_LE(header.data() + 16, fps);
        GST_WRITE_UINT32_LE(header.data() + 20, 1);
        write_bytes(header.data(), header.size());
    }
    std::array<guint8, 12> packet{};
    GST_WRITE_UINT32_LE(packet.data(), size);
    GST_WRITE_UINT64_LE(packet.data() + 4, index);
    write_bytes(packet.data(), packet.size());
    GstMapInfo map{};
    if (!gst_buffer_map(buffer, &map, GST_MAP_READ))
        throw std::runtime_error("could not map VP9 buffer");
    const size_t written = std::fwrite(map.data, 1, size, stdout);
    gst_buffer_unmap(buffer, &map);
    if (written != size || std::fflush(stdout) != 0)
        throw std::runtime_error("media pipe closed");
}

void capture(const std::string& source, int fps, int res, int keyint) {
    const bool live = source.rfind("rtsp://", 0) == 0 || source.rfind("rtsps://", 0) == 0;
    const bool test = source == "videotestsrc";
    // Only validated numbers enter the pipeline description. The URI is set as a property.
    std::string desc = test ? "videotestsrc num-buffers=30" : "uridecodebin name=input";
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
    GError* error = nullptr;
    std::unique_ptr<GstElement, Stop> pipeline(gst_parse_launch(desc.c_str(), &error));
    if (error || !pipeline) {
        g_clear_error(&error);
        throw std::runtime_error("cannot build pipeline, check GStreamer plugins including vp9enc");
    }
    auto* bin = GST_BIN(pipeline.get());
    if (!test) {
        std::unique_ptr<GstElement, decltype(&gst_object_unref)> input(
            gst_bin_get_by_name(bin, "input"), gst_object_unref);
        std::unique_ptr<gchar, decltype(&g_free)> uri(
            live ? g_strdup(source.c_str()) : gst_filename_to_uri(source.c_str(), nullptr), g_free);
        if (!uri) throw std::runtime_error("invalid input path");
        if (live) g_signal_connect(input.get(), "source-setup", G_CALLBACK(configure_rtsp), nullptr);
        g_object_set(input.get(), "uri", uri.get(), nullptr);
    }
    std::unique_ptr<GstElement, decltype(&gst_object_unref)> output(
        gst_bin_get_by_name(bin, "output"), gst_object_unref);
    auto* sink = GST_APP_SINK(output.get());
    std::unique_ptr<GstBus, decltype(&gst_object_unref)> bus(
        gst_element_get_bus(pipeline.get()), gst_object_unref);
    if (gst_element_set_state(pipeline.get(), GST_STATE_PLAYING) == GST_STATE_CHANGE_FAILURE)
        throw std::runtime_error("cannot start GStreamer pipeline");
    uint64_t count = 0;
    auto last = Clock::now();
    for (;;) {
        std::unique_ptr<GstSample, decltype(&gst_sample_unref)> sample(
            gst_app_sink_try_pull_sample(sink, 100 * GST_MSECOND), gst_sample_unref);
        if (GstMessage* msg = gst_bus_pop_filtered(bus.get(), GST_MESSAGE_ERROR)) {
            // GStreamer debug strings can include RTSP credentials.
            gst_message_unref(msg);
            throw std::runtime_error("GStreamer source, decoder or encoder failed");
        }
        if (sample) {
            write_frame(sample.get(), fps, count++);
            last = Clock::now();
        } else if (gst_app_sink_is_eos(sink)) {
            if (!count || live) throw std::runtime_error("unexpected end of video");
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
        capture(argv[4], number(argv[1], 1, 240), number(argv[2], 64, 8192),
                number(argv[3], 1, 65535));
        return 0;
    } catch (const std::exception& error) {
        std::fprintf(stderr, "openwatch-gst-vp9: %s\n", error.what());
        return 1;
    }
}
