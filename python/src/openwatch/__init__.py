"""OpenWatch streaming SDK."""

from ._version import __version__
from .client import Where
from .events import CountChanged, EventFired, SignalEvent, StateEnded, StateStarted, Verification
from .observations import Observation
from .signals import CountSignal, EventSelector, EventSignal, LocationSignal, Signal, StateSignal
from .signals.verify import AskVerifier, Verifier
from .streaming import (
    FilterEngine,
    OpenWatch,
    OpenWatchError,
    Stream,
    StreamState,
    Vp9Source,
    encode_video_to_vp9_frames,
)
from .timeline import Timeline
from .vp9_encoder import Vp9FrameEncoder

__all__ = [
    "AskVerifier",
    "CountChanged",
    "CountSignal",
    "EventFired",
    "EventSelector",
    "EventSignal",
    "FilterEngine",
    "LocationSignal",
    "Observation",
    "OpenWatch",
    "OpenWatchError",
    "Signal",
    "SignalEvent",
    "StateEnded",
    "StateSignal",
    "StateStarted",
    "Stream",
    "StreamState",
    "Timeline",
    "Verification",
    "Verifier",
    "Vp9FrameEncoder",
    "Vp9Source",
    "Where",
    "__version__",
    "encode_video_to_vp9_frames",
]
