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
std::vector<uint8_t> encode_v3_frame(uint64_t seq, const uint8_t* vp9_data, size_t vp9_len, uint64_t t_ms = 0);
std::vector<uint8_t> encode_v3_frame(uint64_t seq, const std::vector<uint8_t>& vp9_bytes, uint64_t t_ms = 0);

/// Decode a Span-03 protocol v2 binary WebSocket frame into (seq, vp9_bytes).
std::pair<uint64_t, std::vector<uint8_t>> decode_v3_frame(const uint8_t* payload, size_t len);
std::pair<uint64_t, std::vector<uint8_t>> decode_v3_frame(const std::vector<uint8_t>& payload);

/// Generate a minimal valid VP9 profile 0 keyframe (useful for testing and probing).
std::vector<uint8_t> synthetic_vp9_keyframe(
    uint16_t width,
    uint16_t height,
    const std::vector<uint8_t>& extra = {}
);

/// Generate a minimal valid VP9 profile 0 inter (delta) frame.
std::vector<uint8_t> synthetic_vp9_delta(const std::vector<uint8_t>& extra = {});

} // namespace openwatch
