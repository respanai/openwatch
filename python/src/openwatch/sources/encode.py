"""Universal frame input encoding (bytes, Path, Pillow, OpenCV/NumPy, PyAV)."""

from __future__ import annotations

import importlib
import io
import os
from pathlib import Path
from typing import Any

from ..client.client import ImageType, sniff_image_type

__all__ = ["encode_frame_bytes"]


def _optional_module(name: str) -> Any | None:
    try:
        return importlib.import_module(name)
    except ImportError:
        return None


def _encode_pil_image(image: Any, *, jpeg_quality: int) -> tuple[bytes, ImageType]:
    img = image
    mode = getattr(img, "mode", "RGB")
    if mode not in ("RGB", "L"):
        img = img.convert("RGB")
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=jpeg_quality)
    return buf.getvalue(), "image/jpeg"


def _encode_ndarray(array: Any, *, jpeg_quality: int, bgr: bool) -> tuple[bytes, ImageType]:
    shape: tuple[int, ...] = tuple(getattr(array, "shape", ()))
    if len(shape) not in (2, 3) or (len(shape) == 3 and shape[2] not in (1, 3, 4)):
        raise ValueError(f"expected 2D (H, W) or 3D (H, W, 1|3|4) image array, got shape {shape!r}")

    cv2 = _optional_module("cv2")
    if cv2 is not None:
        img: Any = array
        if not bgr and len(shape) == 3 and shape[2] == 3:
            img = cv2.cvtColor(array, cv2.COLOR_RGB2BGR)
        elif not bgr and len(shape) == 3 and shape[2] == 4:
            img = cv2.cvtColor(array, cv2.COLOR_RGBA2BGRA)
        ok, encoded = cv2.imencode(".jpg", img, [int(cv2.IMWRITE_JPEG_QUALITY), int(jpeg_quality)])
        if not ok:
            raise ValueError("cv2.imencode failed to encode frame as JPEG")
        raw_bytes: bytes = encoded.tobytes()
        return raw_bytes, "image/jpeg"

    pil_mod = _optional_module("PIL.Image")
    if pil_mod is None:
        raise ImportError(
            "Sending numpy/OpenCV arrays requires 'opencv-python-headless' or 'pillow' "
            "(e.g. `pip install opencv-python-headless` or `pip install pillow`)."
        )

    img = array
    if bgr and len(shape) == 3 and shape[2] == 3:
        img = array[:, :, ::-1]
    elif bgr and len(shape) == 3 and shape[2] == 4:
        img = array[:, :, [2, 1, 0, 3]]
    elif len(shape) == 3 and shape[2] == 1:
        img = array[:, :, 0]
    pil_img: Any = pil_mod.fromarray(img)
    return _encode_pil_image(pil_img, jpeg_quality=jpeg_quality)


def encode_frame_bytes(
    image: Any,
    *,
    jpeg_quality: int = 85,
    bgr: bool = True,
) -> tuple[bytes, ImageType]:
    """Normalize any supported image object into ``(encoded_bytes, content_type)``.

    Supported inputs:
    - Raw JPEG, PNG, or WebP ``bytes`` / ``bytearray`` / ``memoryview``
    - Image file path (``os.PathLike``)
    - Pillow ``PIL.Image.Image``
    - OpenCV / NumPy ``ndarray`` (BGR by default, pass ``bgr=False`` for RGB)
    - PyAV / aiortc / LiveKit ``VideoFrame`` (anything with ``.to_image()``)
    """
    if isinstance(image, bytes):
        return image, sniff_image_type(image)
    if isinstance(image, bytearray):
        raw = bytes(image)
        return raw, sniff_image_type(raw)
    if isinstance(image, memoryview):
        raw = image.tobytes()
        return raw, sniff_image_type(raw)

    if isinstance(image, os.PathLike):
        fspath_fn: Any = image.__fspath__
        raw = Path(os.fsdecode(fspath_fn())).read_bytes()
        return raw, sniff_image_type(raw)

    # PyAV / aiortc / LiveKit VideoFrame
    to_image = getattr(image, "to_image", None)
    if callable(to_image) and not hasattr(image, "save"):
        return _encode_pil_image(to_image(), jpeg_quality=jpeg_quality)

    # Pillow PIL.Image.Image
    if callable(getattr(image, "save", None)) and hasattr(image, "mode") and hasattr(image, "size"):
        return _encode_pil_image(image, jpeg_quality=jpeg_quality)

    # OpenCV / NumPy ndarray
    if hasattr(image, "shape") and hasattr(image, "dtype") and hasattr(image, "tobytes"):
        return _encode_ndarray(image, jpeg_quality=jpeg_quality, bgr=bgr)

    raise TypeError(
        "frame must be Frame, JPEG/PNG/WebP bytes, Path, PIL.Image, "
        "numpy/OpenCV ndarray, or PyAV VideoFrame"
    )
