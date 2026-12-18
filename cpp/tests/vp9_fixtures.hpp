#pragma once

#include <cstdint>
#include <vector>

namespace fixtures {
inline std::vector<uint8_t> synthetic_vp9_keyframe(
    uint16_t width,
    uint16_t height,
    const std::vector<uint8_t>& extra = {}
) {
    std::vector<uint8_t> bits;
    auto push_bits = [&](uint32_t val, size_t count) {
        for (size_t i = count; i > 0; --i) {
            bits.push_back(static_cast<uint8_t>((val >> (i - 1)) & 1u));
        }
    };

    push_bits(0b10u, 2); // frame_marker = 2
    push_bits(0u, 2);    // profile 0
    push_bits(0u, 1);    // show_existing_frame = 0
    push_bits(0u, 1);    // frame_type = 0 (keyframe)
    push_bits(1u, 1);    // show_frame = 1
    push_bits(0u, 1);    // error_resilient = 0
    push_bits(0x49u, 8);
    push_bits(0x83u, 8);
    push_bits(0x42u, 8);
    push_bits(0u, 3);    // color_space = 0
    push_bits(0u, 1);    // color_range = 0
    uint32_t w_minus_1 = width > 0 ? static_cast<uint32_t>(width - 1) : 0u;
    uint32_t h_minus_1 = height > 0 ? static_cast<uint32_t>(height - 1) : 0u;
    push_bits(w_minus_1, 16);
    push_bits(h_minus_1, 16);

    size_t num_bytes = (bits.size() + 7) / 8;
    std::vector<uint8_t> bytes;
    bytes.reserve(num_bytes + extra.size());
    for (size_t i = 0; i < bits.size(); i += 8) {
        uint8_t b = 0;
        for (size_t j = 0; j < 8 && (i + j) < bits.size(); ++j) {
            b |= static_cast<uint8_t>(bits[i + j] << (7 - j));
        }
        bytes.push_back(b);
    }
    bytes.insert(bytes.end(), extra.begin(), extra.end());
    return bytes;
}

inline std::vector<uint8_t> synthetic_vp9_delta(const std::vector<uint8_t>& extra = {}) {
    std::vector<uint8_t> out = {0x86, 0x00, 0x00};
    out.insert(out.end(), extra.begin(), extra.end());
    return out;
}

} // namespace fixtures
