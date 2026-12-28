"""Compatibility exports from respan.span03.protocol."""

from respan.span03.protocol import DEFAULT_MODEL as DEFAULT_MODEL
from respan.span03.protocol import HTTP_RETRY_STATUSES as HTTP_RETRY_STATUSES
from respan.span03.protocol import AnswerFields as AnswerFields
from respan.span03.protocol import CloseAction as CloseAction
from respan.span03.protocol import CloseDisposition as CloseDisposition
from respan.span03.protocol import FrameResult as FrameResult
from respan.span03.protocol import StreamState as StreamState
from respan.span03.protocol import build_stream_config as build_stream_config
from respan.span03.protocol import classify_close_code as classify_close_code
from respan.span03.protocol import classify_http_error as classify_http_error
from respan.span03.protocol import frame_result as frame_result
from respan.span03.protocol import is_finite_number as is_finite_number
from respan.span03.protocol import parse_retry_after as parse_retry_after
from respan.span03.protocol import validate_answer_value as validate_answer_value
from respan.span03.protocol import validate_server_message as validate_server_message
