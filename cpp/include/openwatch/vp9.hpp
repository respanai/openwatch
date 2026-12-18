#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <utility>
#include <vector>

namespace openwatch {

constexpr size_t FRAME_HEADER_BYTES = 16;
constexpr size_t MAX_VP9_FRAME_BYTES = 1024 * 1024;

struct Vp9FrameInfo {
    uint8_t profile = 0;
    bool is_keyframe = false;
    bool show_frame = false;
    std::optional<uint16_t> width;
    std::optional<uint16_t> height;

    bool operator==(const Vp9FrameInfo& other) const noexcept {
        return profile == other.profile
            && is_keyframe == other.is_keyframe
            && show_frame == other.show_frame
            && width == other.width
            && height == other.height;
    }
};

/// Inspect a raw VP9 frame (no WebM/IVF container) and extract keyframe/profile/size metadata.
Vp9FrameInfo parse_vp9_header(const uint8_t* data, size_t len);
Vp9FrameInfo parse_vp9_header(const std::vector<uint8_t>& bytes);

/// Convenience helper: returns true iff the buffer is a valid VP9 keyframe.
bool is_vp9_keyframe(const uint8_t* data, size_t len);
bool is_vp9_keyframe(const std::vector<uint8_t>& bytes);

/// Encode a Span-03 protocol v2 binary WebSocket frame: 16-byte big-endian sequence and timestamp header followed by VP9 bytes.
std::vector<uint8_t> encode_v2_frame(uint64_t seq, const uint8_t* vp9_data, size_t vp9_len, uint64_t t_ms = 0);
std::vector<uint8_t> encode_v2_frame(uint64_t seq, const std::vector<uint8_t>& vp9_bytes, uint64_t t_ms = 0);

struct V2Frame {
    uint64_t seq;
    uint64_t t_ms;
    std::vector<uint8_t> vp9;
};

V2Frame decode_v2_frame(const uint8_t* payload, size_t len);
V2Frame decode_v2_frame(const std::vector<uint8_t>& payload);

} // namespace openwatch
