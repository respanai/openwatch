def jpeg(width: int = 1280, height: int = 720) -> bytes:
    """A minimal JPEG: valid SOI/SOF0/EOI markers (enough for size sniffing), no image data."""
    sof = b"\x08" + height.to_bytes(2, "big") + width.to_bytes(2, "big") + b"\x03" + b"\x00" * 9
    return b"\xff\xd8\xff\xc0" + (len(sof) + 2).to_bytes(2, "big") + sof + b"\xff\xd9"


JPEG = jpeg()
PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16
