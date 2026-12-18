#include "openwatch/vp9_source.hpp"
#include "openwatch/vp9.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <utility>
#ifdef _WIN32
#define NOMINMAX
#include <windows.h>
#include <filesystem>
#include <chrono>
#else
#include <csignal>
#include <fcntl.h>
#include <poll.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
extern char** environ;
#endif

namespace openwatch {

struct Vp9Source::Capture {
#ifdef _WIN32
    HANDLE process = nullptr;
    HANDLE pipeReader = nullptr;
    bool running() const { return process != nullptr; }
#else
    bool running() const { return pid > 0; }
    pid_t pid = -1;
    int fd = -1;
#endif
    Vp9Backend backend;
    std::optional<std::vector<uint8_t>> first;

    explicit Capture(Vp9Backend selected) : backend(selected) {}
    Capture(const Capture&) = delete;
    Capture& operator=(const Capture&) = delete;
    ~Capture() { stop(); }

#ifdef _WIN32
    void stop() noexcept {
        if (pipeReader) CloseHandle(std::exchange(pipeReader, nullptr));
        if (process) {
            if (WaitForSingleObject(process, 0) == WAIT_TIMEOUT) {
                TerminateProcess(process, 1);
                WaitForSingleObject(process, 5000);
            }
            CloseHandle(std::exchange(process, nullptr));
        }
    }

    // Quote using the Windows CRT convention. Never send input through a shell.
    static std::wstring quote(const std::string& arg) {
        std::wstring result(1, L'"');
        size_t slashes = 0;
        for (wchar_t c : std::filesystem::u8path(arg).wstring()) {
            if (c == L'\\') { ++slashes; continue; }
            result.append(c == L'"' ? slashes * 2 + 1 : slashes, L'\\');
            slashes = 0;
            result.push_back(c);
        }
        return result.append(slashes * 2, L'\\') + L'"';
    }

    void start(const std::vector<std::string>& args) {
        std::wstring line;
        for (const auto& item : args) {
            if (!line.empty()) line.push_back(L' ');
            line += quote(item);
        }
        SECURITY_ATTRIBUTES attrs{sizeof(SECURITY_ATTRIBUTES), nullptr, TRUE};
        HANDLE writer = nullptr;
        if (!CreatePipe(&pipeReader, &writer, &attrs, 0))
            throw std::runtime_error("cannot create capture pipe");
        HANDLE nullDevice = CreateFileW(L"NUL", GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE, &attrs, OPEN_EXISTING, 0, nullptr);
        STARTUPINFOEXW info{};
        info.StartupInfo.cb = sizeof(info);
        info.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        info.StartupInfo.hStdInput = info.StartupInfo.hStdError = nullDevice;
        info.StartupInfo.hStdOutput = writer;
        PROCESS_INFORMATION child{};
        SIZE_T bytes = 0;
        InitializeProcThreadAttributeList(nullptr, 1, 0, &bytes);
        auto list = static_cast<LPPROC_THREAD_ATTRIBUTE_LIST>(HeapAlloc(GetProcessHeap(), 0, bytes));
        info.lpAttributeList = list;
        HANDLE inherited[]{writer, nullDevice};
        bool started = false;
        if (list && InitializeProcThreadAttributeList(list, 1, 0, &bytes)) {
            started = nullDevice != INVALID_HANDLE_VALUE &&
                SetHandleInformation(pipeReader, HANDLE_FLAG_INHERIT, 0) &&
                UpdateProcThreadAttribute(list, 0, PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
                    inherited, sizeof(inherited), nullptr, nullptr) &&
                CreateProcessW(nullptr, line.data(), nullptr, nullptr, TRUE,
                    CREATE_NO_WINDOW | EXTENDED_STARTUPINFO_PRESENT, nullptr, nullptr,
                    &info.StartupInfo, &child);
            DeleteProcThreadAttributeList(list);
        }
        if (list) HeapFree(GetProcessHeap(), 0, list);
        CloseHandle(writer);
        if (nullDevice != INVALID_HANDLE_VALUE) CloseHandle(nullDevice);
        if (!started) throw std::runtime_error("cannot start media worker");
        CloseHandle(child.hThread);
        process = child.hProcess;
        header();
    }

    bool read_all(uint8_t* dest, size_t length) const {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
        for (size_t pos = 0; pos < length;) {
            DWORD available = 0, read = 0;
            if (!PeekNamedPipe(pipeReader, nullptr, 0, nullptr, &available, nullptr)) {
                if (!pos && GetLastError() == ERROR_BROKEN_PIPE) return false;
                throw std::runtime_error("truncated IVF packet");
            }
            if (std::chrono::steady_clock::now() >= deadline)
                throw std::runtime_error("VP9 source timed out");
            if (!available) { Sleep(2); continue; }
            if (!ReadFile(pipeReader, dest + pos, std::min(available, DWORD(length - pos)), &read, nullptr) || !read)
                throw std::runtime_error("cannot read VP9 worker");
            pos += read;
        }
        return true;
    }
#else
    void stop() noexcept {
        if (fd >= 0) {
            close(fd);
            fd = -1;
        }
        if (pid > 0) {
            kill(pid, SIGKILL);
            while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
            pid = -1;
        }
    }

    void start(std::vector<std::string> args) {
        std::vector<char*> argv;
        for (auto& arg : args) argv.push_back(arg.data());
        argv.push_back(nullptr);
        int fds[2];
        if (pipe(fds) != 0) throw std::runtime_error("could not open media pipe");
        fd = fds[0];
        posix_spawn_file_actions_t actions;
        int status = posix_spawn_file_actions_init(&actions);
        if (status == 0) {
            // No shell or interpolation of paths and camera URLs.
            status = posix_spawn_file_actions_addclose(&actions, fd);
            if (!status) status = posix_spawn_file_actions_adddup2(&actions, fds[1], STDOUT_FILENO);
            if (!status && fds[1] != STDOUT_FILENO)
                status = posix_spawn_file_actions_addclose(&actions, fds[1]);
            if (!status) status = posix_spawn_file_actions_addopen(&actions, STDIN_FILENO, "/dev/null", O_RDONLY, 0);
            if (!status) status = posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, "/dev/null", O_WRONLY, 0);
            if (!status) status = posix_spawnp(&pid, argv[0], &actions, nullptr, argv.data(), environ);
            posix_spawn_file_actions_destroy(&actions);
        }
        close(fds[1]);
        if (status != 0) {
            pid = -1;
            throw std::runtime_error("cannot start " + args[0]);
        }
        header();
    }
#endif

    void header() {
        std::array<uint8_t, 32> header{};
        if (!read_all(header.data(), header.size()) ||
            std::memcmp(header.data(), "DKIF\0\0 \0VP90", 12) != 0)
            throw std::runtime_error("missing VP9 IVF header");
        first = packet(true);
        if (!first) throw std::runtime_error("missing initial VP9 frame");
    }

#ifndef _WIN32
    bool read_all(uint8_t* dest, size_t length) const {
        size_t pos = 0;
        while (pos < length) {
            pollfd p{fd, POLLIN, 0};
            int ready = poll(&p, 1, 20000);
            if (ready < 0 && errno == EINTR) continue;
            if (ready <= 0) throw std::runtime_error("VP9 source unavailable or timed out");
            ssize_t n = read(fd, dest + pos, length - pos);
            if (n < 0 && errno == EINTR) continue;
            if (n == 0 && !pos) return false;
            if (n <= 0) throw std::runtime_error("truncated IVF packet");
            pos += static_cast<size_t>(n);
        }
        return true;
    }

#endif
    std::optional<std::vector<uint8_t>> packet(bool initial) {
        uint8_t h[12];
        if (!read_all(h, sizeof(h))) {
#ifdef _WIN32
            DWORD code = 1;
            bool ok = WaitForSingleObject(process, 5000) == WAIT_OBJECT_0 &&
                GetExitCodeProcess(process, &code) && code == 0;
            stop();
            if (!ok) throw std::runtime_error("VP9 capture failed");
#else
            int status = 0;
            pid_t ended;
            do { ended = waitpid(pid, &status, 0); } while (ended < 0 && errno == EINTR);
            pid = -1;
            stop();
            if (ended < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0)
                throw std::runtime_error("VP9 capture failed");
#endif
            return std::nullopt;
        }
        uint32_t size = h[0] | (uint32_t(h[1]) << 8) | (uint32_t(h[2]) << 16) | (uint32_t(h[3]) << 24);
        if (!size || size > MAX_VP9_FRAME_BYTES) throw std::runtime_error("invalid IVF frame size");
        std::vector<uint8_t> frame(size);
        if (!read_all(frame.data(), size)) throw std::runtime_error("missing VP9 payload");
        if (initial && !parse_vp9_header(frame).is_keyframe)
            throw std::runtime_error("expected initial VP9 keyframe");
        return frame;
    }
};

Vp9Source::Vp9Source(const std::string& source, Vp9SourceOptions opts) {
    if (source.empty() || source.find('\0') != std::string::npos || opts.fps < 1 || opts.fps > 240 ||
        opts.res < 64 || opts.res > 8192 || opts.keyint < 0 || opts.keyint > 65535)
        throw std::invalid_argument("invalid VP9 source or capture settings");
    const auto fps = std::to_string(opts.fps), res = std::to_string(opts.res);
    const auto keyint = std::to_string(opts.keyint ? opts.keyint : 2 * opts.fps);
    if (opts.backend != Vp9Backend::FFmpeg) {
        try {
            capture_ = std::make_unique<Capture>(Vp9Backend::GStreamer);
            const char* worker = std::getenv("OPENWATCH_MEDIA_BIN");
            capture_->start({worker && *worker ? worker : "openwatch-gst-vp9", fps, res, keyint, source});
            return;
        } catch (const std::runtime_error&) {
            if (opts.backend != Vp9Backend::Auto) throw;
            capture_.reset();
        }
    }
    std::vector<std::string> args{"ffmpeg", "-nostdin", "-v", "error"};
    if (source.rfind("rtsp://", 0) == 0 || source.rfind("rtsps://", 0) == 0)
        args.insert(args.end(), {"-rtsp_transport", "tcp", "-timeout", "15000000", "-i", source});
    else
        args.insert(args.end(), {"-i", "file:" + source});
    auto scale = "fps=" + fps + ",scale='min(" + res + ",iw)':'min(" + res +
        ",ih)':force_original_aspect_ratio=decrease:force_divisible_by=2";
    args.insert(args.end(), {"-an", "-vf", scale, "-pix_fmt", "yuv420p", "-c:v", "libvpx-vp9",
        "-g", keyint, "-deadline", "realtime", "-cpu-used", "8", "-lag-in-frames", "0",
        "-auto-alt-ref", "0", "-flush_packets", "1", "-f", "ivf", "pipe:1"});
    capture_ = std::make_unique<Capture>(Vp9Backend::FFmpeg);
    capture_->start(std::move(args));
}

Vp9Source::~Vp9Source() = default;
Vp9Source::Vp9Source(Vp9Source&&) noexcept = default;
Vp9Source& Vp9Source::operator=(Vp9Source&&) noexcept = default;
Vp9Backend Vp9Source::backend() const noexcept { return capture_ ? capture_->backend : Vp9Backend::Auto; }

std::optional<std::vector<uint8_t>> Vp9Source::next_frame() {
    if (!capture_) return std::nullopt;
    if (capture_->first) return std::exchange(capture_->first, std::nullopt);
    if (!capture_->running()) return std::nullopt;
    try {
        return capture_->packet(false);
    } catch (...) {
        capture_->stop();
        throw;
    }
}
} // namespace openwatch
