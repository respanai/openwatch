"""OpenWatch streaming SDK."""

from ._version import __version__
from .api import OpenWatch
from .errors import OpenWatchError
from .events import CountChanged, EventFired, SignalEvent, StateEnded, StateStarted, Verification
from .filters import FilterEngine
from .media import Vp9Source, encode_video_to_vp9_frames
from .observations import Observation, Where
from .protocol import StreamState
from .signals import CountSignal, EventSignal, LocationSignal, Signal, StateSignal
from .signals.verify import AskVerifier, Verifier, VerifierContext
from .stream import Stream
from .timeline import Timeline
from .vp9_encoder import Vp9FrameEncoder

__all__ = [
    "AskVerifier",
    "CountChanged",
    "CountSignal",
    "EventFired",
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
    "VerifierContext",
    "Vp9FrameEncoder",
    "Vp9Source",
    "Where",
    "__version__",
    "encode_video_to_vp9_frames",
]
