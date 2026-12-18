#include "openwatch/vp9.hpp"
#include "openwatch/error.hpp"

#include <cstdio>
#include <string>

namespace openwatch {

namespace {

class BitReader {
public:
    BitReader(const uint8_t* data, size_t len) : data_(data), len_(len), bit_pos_(0) {}

    std::optional<uint32_t> read_bits(size_t count) {
        if (count == 0) {
            return 0u;
        }
        if (bit_pos_ + count > len_ * 8) {
            return std::nullopt;
        }
        uint32_t out = 0;
        for (size_t i = 0; i < count; ++i) {
            uint8_t byte = data_[bit_pos_ / 8];
            unsigned shift = 7u - static_cast<unsigned>(bit_pos_ % 8);
            out = (out << 1) | static_cast<uint32_t>((byte >> shift) & 1u);
            ++bit_pos_;
        }
        return out;
    }

    std::optional<uint8_t> read_bit() {
        auto v = read_bits(1);
        if (!v) return std::nullopt;
        return static_cast<uint8_t>(*v);
    }

    void byte_align() {
        size_t rem = bit_pos_ % 8;
        if (rem != 0) {
            bit_pos_ += 8 - rem;
        }
    }

private:
    const uint8_t* data_;
    size_t len_;
    size_t bit_pos_;
};

[[noreturn]] void throw_invalid_vp9(const std::string& msg) {
    throw OpenWatchError(ErrorCode::InvalidVp9, "invalid VP9 frame: " + msg);
}

} // namespace

Vp9FrameInfo parse_vp9_header(const uint8_t* data, size_t len) {
    if (!data || len == 0) {
        throw_invalid_vp9("empty VP9 frame");
    }
    if (len > MAX_VP9_FRAME_BYTES) {
        throw_invalid_vp9(
            "VP9 frame exceeds " + std::to_string(MAX_VP9_FRAME_BYTES)
            + " bytes (got " + std::to_string(len) + ")"
        );
    }

    BitReader r(data, len);
    auto frame_marker = r.read_bits(2);
    if (!frame_marker) {
        throw_invalid_vp9("truncated frame_marker");
    }
    if (*frame_marker != 2) {
        throw_invalid_vp9(
            "invalid VP9 frame_marker " + std::to_string(*frame_marker) + " (expected 2)"
        );
    }

    auto profile_low = r.read_bit();
    auto profile_high = r.read_bit();
    if (!profile_low || !profile_high) {
        throw_invalid_vp9("truncated profile");
    }
    uint8_t profile = static_cast<uint8_t>((*profile_high << 1) | *profile_low);
    if (profile == 3) {
        auto reserved = r.read_bit();
        if (!reserved) {
            throw_invalid_vp9("truncated profile reserved bit");
        }
        if (*reserved != 0) {
            throw_invalid_vp9("invalid VP9 profile 3 reserved bit");
        }
    }

    auto show_existing_frame = r.read_bit();
    if (!show_existing_frame) {
        throw_invalid_vp9("truncated show_existing_frame");
    }
    if (*show_existing_frame == 1) {
        return Vp9FrameInfo{profile, false, true, std::nullopt, std::nullopt};
    }

    auto frame_type = r.read_bit();
    auto show_frame_bit = r.read_bit();
    auto error_resilient = r.read_bit();
    if (!frame_type || !show_frame_bit || !error_resilient) {
        throw_invalid_vp9("truncated frame header");
    }

    bool show_frame = (*show_frame_bit == 1);
    bool is_keyframe = (*frame_type == 0);
    if (!is_keyframe) {
        return Vp9FrameInfo{profile, false, show_frame, std::nullopt, std::nullopt};
    }

    // Keyframes carry sync code 0x49 0x83 0x42 immediately after error_resilient_mode.
    auto sync0 = r.read_bits(8);
    auto sync1 = r.read_bits(8);
    auto sync2 = r.read_bits(8);
    if (!sync0 || !sync1 || !sync2) {
        throw_invalid_vp9("truncated keyframe sync code");
    }
    if (*sync0 != 0x49 || *sync1 != 0x83 || *sync2 != 0x42) {
        char buf[64];
        std::snprintf(
            buf,
            sizeof(buf),
            "invalid VP9 keyframe sync code: 0x%02x 0x%02x 0x%02x",
            *sync0,
            *sync1,
            *sync2
        );
        throw_invalid_vp9(buf);
    }

    // Color config (VP9 spec section 6.2.2) before frame_size.
    if (profile >= 2) {
        if (!r.read_bit()) {
            throw_invalid_vp9("truncated bit_depth");
        }
    }
    auto color_space = r.read_bits(3);
    if (!color_space) {
        throw_invalid_vp9("truncated color_space");
    }
    if (*color_space != 7) {
        if (!r.read_bit()) { // color_range
            throw_invalid_vp9("truncated color_range");
        }
        if (profile == 1 || profile == 3) {
            if (!r.read_bit() || !r.read_bit() || !r.read_bit()) {
                throw_invalid_vp9("truncated color subsampling");
            }
        }
    } else if (profile == 1 || profile == 3) {
        if (!r.read_bit()) { // reserved_zero
            throw_invalid_vp9("truncated color reserved bit");
        }
    }

    // frame_size(): 16-bit (width - 1), 16-bit (height - 1).
    auto w = r.read_bits(16);
    auto h = r.read_bits(16);
    if (!w || !h) {
        throw_invalid_vp9("truncated keyframe frame_size");
    }
    std::optional<uint16_t> width = static_cast<uint16_t>(*w + 1);
    std::optional<uint16_t> height = static_cast<uint16_t>(*h + 1);
    r.byte_align();

    return Vp9FrameInfo{profile, true, show_frame, width, height};
}

Vp9FrameInfo parse_vp9_header(const std::vector<uint8_t>& bytes) {
    return parse_vp9_header(bytes.data(), bytes.size());
}

bool is_vp9_keyframe(const uint8_t* data, size_t len) {
    return parse_vp9_header(data, len).is_keyframe;
}

bool is_vp9_keyframe(const std::vector<uint8_t>& bytes) {
    return is_vp9_keyframe(bytes.data(), bytes.size());
}

std::vector<uint8_t> encode_v2_frame(uint64_t seq, const uint8_t* vp9_data, size_t vp9_len, uint64_t t_ms) {
    (void)parse_vp9_header(vp9_data, vp9_len);
    std::vector<uint8_t> out;
    out.reserve(FRAME_HEADER_BYTES + vp9_len);
    for (int shift = 56; shift >= 0; shift -= 8) {
        out.push_back(static_cast<uint8_t>((seq >> shift) & 0xffu));
    }
    for (int shift = 56; shift >= 0; shift -= 8) {
        out.push_back(static_cast<uint8_t>((t_ms >> shift) & 0xffu));
    }
    out.insert(out.end(), vp9_data, vp9_data + vp9_len);
    return out;
}

std::vector<uint8_t> encode_v2_frame(uint64_t seq, const std::vector<uint8_t>& vp9_bytes, uint64_t t_ms) {
    return encode_v2_frame(seq, vp9_bytes.data(), vp9_bytes.size(), t_ms);
}

std::pair<uint64_t, std::vector<uint8_t>> decode_v2_frame(const uint8_t* payload, size_t len) {
    if (!payload || len <= FRAME_HEADER_BYTES) {
        throw_invalid_vp9(
            "binary frame too short (" + std::to_string(len) + " bytes; expected > 16)"
        );
    }
    uint64_t seq = 0;
    for (size_t i = 0; i < sizeof(seq); ++i) {
        seq = (seq << 8) | static_cast<uint64_t>(payload[i]);
    }
    const uint8_t* vp9_ptr = payload + FRAME_HEADER_BYTES;
    size_t vp9_len = len - FRAME_HEADER_BYTES;
    (void)parse_vp9_header(vp9_ptr, vp9_len);
    std::vector<uint8_t> vp9(vp9_ptr, vp9_ptr + vp9_len);
    return {seq, std::move(vp9)};
}

std::pair<uint64_t, std::vector<uint8_t>> decode_v2_frame(const std::vector<uint8_t>& payload) {
    return decode_v2_frame(payload.data(), payload.size());
}

std::vector<uint8_t> synthetic_vp9_keyframe(
    uint16_t width,
    uint16_t height,
    const std::vector<uint8_t>& extra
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

std::vector<uint8_t> synthetic_vp9_delta(const std::vector<uint8_t>& extra) {
    std::vector<uint8_t> out = {0x86, 0x00, 0x00};
    out.insert(out.end(), extra.begin(), extra.end());
    return out;
}

} // namespace openwatch
