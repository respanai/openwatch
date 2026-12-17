//! VP9 uncompressed header inspection and Span-03 protocol v2 binary framing (`seq:u64 | t_ms:u64 | data`).

use serde::{Deserialize, Serialize};

use crate::error::{OpenWatchError, Result};

/// Size of the Span-03 protocol v2 binary WebSocket frame header (sequence and elapsed milliseconds).
pub const FRAME_HEADER_BYTES: usize = 16;

/// Maximum single VP9 frame payload size (1 MiB).
pub const MAX_VP9_FRAME_BYTES: usize = 1024 * 1024;

/// Parsed metadata from a raw VP9 frame's uncompressed header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Vp9FrameInfo {
    pub profile: u8,
    pub is_keyframe: bool,
    pub show_frame: bool,
    pub width: Option<u16>,
    pub height: Option<u16>,
}

struct BitReader<'a> {
    data: &'a [u8],
    bit_pos: usize,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, bit_pos: 0 }
    }

    fn read_bits(&mut self, count: usize) -> Option<u32> {
        if count == 0 {
            return Some(0);
        }
        if self.bit_pos + count > self.data.len() * 8 {
            return None;
        }
        let mut out: u32 = 0;
        for _ in 0..count {
            let byte = self.data[self.bit_pos / 8];
            let shift = 7 - (self.bit_pos % 8);
            out = (out << 1) | u32::from((byte >> shift) & 1);
            self.bit_pos += 1;
        }
        Some(out)
    }

    fn read_bit(&mut self) -> Option<u8> {
        self.read_bits(1).map(|v| v as u8)
    }

    fn byte_align(&mut self) {
        let rem = self.bit_pos % 8;
        if rem != 0 {
            self.bit_pos += 8 - rem;
        }
    }
}

/// Inspect a raw VP9 frame (no WebM/IVF container) and extract keyframe/profile/size metadata.
///
/// Validates VP9 bitstream syntax (`frame_marker == 2`, valid profile, and for keyframes the
/// mandatory 3-byte sync code `0x49 0x83 0x42`).
pub fn parse_vp9_header(bytes: &[u8]) -> Result<Vp9FrameInfo> {
    if bytes.is_empty() {
        return Err(OpenWatchError::InvalidVp9("empty VP9 frame".to_string()));
    }
    if bytes.len() > MAX_VP9_FRAME_BYTES {
        return Err(OpenWatchError::InvalidVp9(format!(
            "VP9 frame exceeds {} bytes (got {})",
            MAX_VP9_FRAME_BYTES,
            bytes.len()
        )));
    }
    let mut r = BitReader::new(bytes);
    let frame_marker = r
        .read_bits(2)
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated frame_marker".to_string()))?;
    if frame_marker != 2 {
        return Err(OpenWatchError::InvalidVp9(format!(
            "invalid VP9 frame_marker {frame_marker} (expected 2)"
        )));
    }
    let profile_low = r
        .read_bit()
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated profile".to_string()))?;
    let profile_high = r
        .read_bit()
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated profile".to_string()))?;
    let profile = (profile_high << 1) | profile_low;
    if profile == 3 {
        let reserved = r.read_bit().ok_or_else(|| {
            OpenWatchError::InvalidVp9("truncated profile reserved bit".to_string())
        })?;
        if reserved != 0 {
            return Err(OpenWatchError::InvalidVp9(
                "invalid VP9 profile 3 reserved bit".to_string(),
            ));
        }
    }

    let show_existing_frame = r
        .read_bit()
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated show_existing_frame".to_string()))?;
    if show_existing_frame == 1 {
        return Ok(Vp9FrameInfo {
            profile,
            is_keyframe: false,
            show_frame: true,
            width: None,
            height: None,
        });
    }

    let frame_type = r
        .read_bit()
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated frame_type".to_string()))?;
    let show_frame = r
        .read_bit()
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated show_frame".to_string()))?
        == 1;
    let _error_resilient = r
        .read_bit()
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated error_resilient".to_string()))?;

    let is_keyframe = frame_type == 0;
    if !is_keyframe {
        return Ok(Vp9FrameInfo {
            profile,
            is_keyframe: false,
            show_frame,
            width: None,
            height: None,
        });
    }

    // Keyframes carry sync code 0x49 0x83 0x42 immediately after error_resilient_mode
    // (bit 7 for profiles 0-2, bit 8 for profile 3; read bit-aligned per VP9 spec).
    let sync0 = r
        .read_bits(8)
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated keyframe sync code".to_string()))?;
    let sync1 = r
        .read_bits(8)
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated keyframe sync code".to_string()))?;
    let sync2 = r
        .read_bits(8)
        .ok_or_else(|| OpenWatchError::InvalidVp9("truncated keyframe sync code".to_string()))?;
    if [sync0, sync1, sync2] != [0x49, 0x83, 0x42] {
        return Err(OpenWatchError::InvalidVp9(format!(
            "invalid VP9 keyframe sync code: {sync0:#04x} {sync1:#04x} {sync2:#04x}"
        )));
    }

    // Color config (VP9 spec section 6.2.2) before frame_size.
    if profile >= 2 {
        let _ten_or_twelve_bit = r.read_bit().ok_vp9("truncated bit_depth")?;
    }
    let color_space = r.read_bits(3).ok_vp9("truncated color_space")?;
    if color_space != 7 {
        // CS_RGB == 7
        let _color_range = r.read_bit().ok_vp9("truncated color_range")?;
        if profile == 1 || profile == 3 {
            let _subsampling_x = r.read_bit().ok_vp9("truncated subsampling_x")?;
            let _subsampling_y = r.read_bit().ok_vp9("truncated subsampling_y")?;
            let _reserved_zero = r.read_bit().ok_vp9("truncated color_config reserved bit")?;
        }
    } else if profile == 1 || profile == 3 {
        let _reserved_zero = r.read_bit().ok_vp9("truncated color_config reserved bit")?;
    }

    // frame_size(): 16-bit (width - 1), 16-bit (height - 1).
    let width = Some((r.read_bits(16).ok_vp9("truncated frame width")? + 1) as u16);
    let height = Some((r.read_bits(16).ok_vp9("truncated frame height")? + 1) as u16);
    r.byte_align();

    Ok(Vp9FrameInfo {
        profile,
        is_keyframe: true,
        show_frame,
        width,
        height,
    })
}

/// Convenience helper: returns `true` iff `bytes` is a valid VP9 keyframe.
pub fn is_vp9_keyframe(bytes: &[u8]) -> Result<bool> {
    Ok(parse_vp9_header(bytes)?.is_keyframe)
}

/// Encode a Span-03 protocol v2 binary WebSocket frame: 16-byte big-endian header followed by VP9 bytes.
pub fn encode_v3_frame(seq: u64, vp9_bytes: &[u8]) -> Result<Vec<u8>> {
    encode_v3_frame_at(seq, vp9_bytes, 0)
}

/// Encode using the original stream-relative timestamp in milliseconds.
pub fn encode_v3_frame_at(seq: u64, vp9_bytes: &[u8], t_ms: u64) -> Result<Vec<u8>> {
    let _ = parse_vp9_header(vp9_bytes)?;
    let mut out = Vec::with_capacity(FRAME_HEADER_BYTES + vp9_bytes.len());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(&t_ms.to_be_bytes());
    out.extend_from_slice(vp9_bytes);
    Ok(out)
}

/// Decode a Span-03 protocol v2 binary WebSocket frame into `(seq, vp9_bytes)`.
pub fn decode_v3_frame(payload: &[u8]) -> Result<(u64, &[u8])> {
    if payload.len() <= FRAME_HEADER_BYTES {
        return Err(OpenWatchError::InvalidVp9(format!(
            "binary frame too short ({} bytes; expected > 16)",
            payload.len()
        )));
    }
    let mut seq_buf = [0u8; 8];
    seq_buf.copy_from_slice(&payload[..8]);
    let seq = u64::from_be_bytes(seq_buf);
    let vp9 = &payload[FRAME_HEADER_BYTES..];
    let _ = parse_vp9_header(vp9)?;
    Ok((seq, vp9))
}

/// Helper for unit tests / synthetic keyframe generation (minimal valid VP9 profile 0 keyframe).
pub fn synthetic_vp9_keyframe(width: u16, height: u16, extra: &[u8]) -> Vec<u8> {
    // Bits:
    // frame_marker = 10 (2b)
    // profile_low = 0, profile_high = 0 (2b)
    // show_existing_frame = 0 (1b)
    // frame_type = 0 (keyframe, 1b)
    // show_frame = 1 (1b)
    // error_resilient = 0 (1b)
    // => first byte = 0b1000_0010 = 0x82
    // Next 3 bytes (byte-aligned because 8 bits written!): sync code 0x49 0x83 0x42
    // Next: color_space = 000 (3b), color_range = 0 (1b)
    // Then 16-bit (width - 1), 16-bit (height - 1)
    let mut bits: Vec<u8> = Vec::new();
    let push_bits = |buf: &mut Vec<u8>, val: u32, count: usize| {
        for i in (0..count).rev() {
            buf.push(((val >> i) & 1) as u8);
        }
    };
    push_bits(&mut bits, 0b10, 2); // frame_marker = 2
    push_bits(&mut bits, 0, 2); // profile 0
    push_bits(&mut bits, 0, 1); // show_existing_frame = 0
    push_bits(&mut bits, 0, 1); // frame_type = 0 (keyframe)
    push_bits(&mut bits, 1, 1); // show_frame = 1
    push_bits(&mut bits, 0, 1); // error_resilient = 0
    push_bits(&mut bits, 0x49, 8);
    push_bits(&mut bits, 0x83, 8);
    push_bits(&mut bits, 0x42, 8);
    push_bits(&mut bits, 0, 3); // color_space = 0
    push_bits(&mut bits, 0, 1); // color_range = 0
    push_bits(&mut bits, u32::from(width.saturating_sub(1)), 16);
    push_bits(&mut bits, u32::from(height.saturating_sub(1)), 16);

    let mut bytes = Vec::with_capacity(bits.len().div_ceil(8) + extra.len());
    for chunk in bits.chunks(8) {
        let mut b = 0u8;
        for (idx, &bit) in chunk.iter().enumerate() {
            b |= bit << (7 - idx);
        }
        bytes.push(b);
    }
    bytes.extend_from_slice(extra);
    bytes
}

/// Helper for unit tests: minimal valid VP9 profile 0 delta (inter) frame.
pub fn synthetic_vp9_delta(extra: &[u8]) -> Vec<u8> {
    // frame_marker = 10, profile = 00, show_existing = 0, frame_type = 1 (inter), show_frame = 1, err_res = 0
    // => 0b1000_0110 = 0x86
    let mut out = vec![0x86, 0x00, 0x00];
    out.extend_from_slice(extra);
    out
}

// Allow `?` on Option inside parse_vp9_header via local helper trait.
trait OptionExt<T> {
    fn ok_vp9(self, msg: &str) -> Result<T>;
}

impl<T> OptionExt<T> for Option<T> {
    fn ok_vp9(self, msg: &str) -> Result<T> {
        self.ok_or_else(|| OpenWatchError::InvalidVp9(msg.to_string()))
    }
}
