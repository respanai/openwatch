"""Shared Span-03 v2 protocol conformance tests (``spec/protocol/*.json``).

Auto-discovers and executes EVERY JSON vector file in ``spec/protocol/``:
``vp9.json``, ``replay_buffer.json``, ``close_codes.json``, ``http_errors.json``,
``questions.json``, and ``state_machine.json``.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import MappingProxyType
from typing import Any, get_args

import pytest

from fakes.vp9 import decode_frame, synthetic_vp9_delta, synthetic_vp9_keyframe
from openwatch._delivery import DeliveryIterator, DeliveryQueue, SocketInbox
from openwatch._websocket import handshake_error
from openwatch.api import OpenWatch
from openwatch.errors import OpenWatchError
from openwatch.filters import FilterEngine
from openwatch.image_resend import MAX_RESEND_BYTES, MAX_RESEND_IMAGES, ImageResend
from openwatch.protocol import (
    StreamState,
    build_stream_config,
    classify_close_code,
    classify_http_error,
    validate_server_message,
)
from openwatch.send_log import SendLog
from openwatch.transport import (
    ACK_EVERY_RESULTS,
    ACK_INTERVAL_S,
    DEFAULT_HOLD_SECONDS,
    END_DRAIN_TIMEOUT_S,
    HTTP_REQUEST_TIMEOUT_S,
    HTTP_RETRY_STATUSES,
    MAX_EVENT_QUEUE,
    MAX_OUTBOUND_QUEUE,
    MAX_RESULT_QUEUE,
    WS_CONNECT_TIMEOUT_S,
    build_ws_attach_url,
)
from openwatch.vp9 import (
    ReplayBuffer,
    encode_frame,
    is_vp9_keyframe,
    parse_ivf_frames,
    parse_vp9_header,
)

SPEC_DIR = Path(__file__).resolve().parents[3] / "spec" / "protocol"
HANDLED_SPEC_FILES = frozenset(
    {
        "close_codes.json",
        "http_errors.json",
        "image_resend.json",
        "questions.json",
        "replay_buffer.json",
        "state_machine.json",
        "vp9.json",
    }
)


def _discover_protocol_specs() -> dict[str, dict[str, Any]]:
    discovered: dict[str, dict[str, Any]] = {}
    for path in sorted(SPEC_DIR.glob("*.json")):
        discovered[path.name] = dict(json.loads(path.read_text(encoding="utf-8")))
    return discovered


_ALL_SPECS = _discover_protocol_specs()
_VP9_SPEC = _ALL_SPECS["vp9.json"]
_REPLAY_SPEC = _ALL_SPECS["replay_buffer.json"]
_IMAGE_RESEND_SPEC = _ALL_SPECS["image_resend.json"]
_CLOSE_SPEC = _ALL_SPECS["close_codes.json"]
_HTTP_SPEC = _ALL_SPECS["http_errors.json"]
_QUESTIONS_SPEC = _ALL_SPECS["questions.json"]
_STATE_MACHINE_SPEC = _ALL_SPECS["state_machine.json"]


def test_all_protocol_spec_files_are_discovered_and_handled() -> None:
    """Fail loudly if a new spec/protocol/*.json file is added without a test handler."""
    assert set(_ALL_SPECS.keys()) == HANDLED_SPEC_FILES


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=c["description"]) for c in _VP9_SPEC["parse_cases"]],
)
def test_vp9_parse_spec(case: dict[str, Any]) -> None:
    data = bytes.fromhex(case["hex"])
    if not case["ok"]:
        with pytest.raises(OpenWatchError):
            parse_vp9_header(data)
        with pytest.raises(OpenWatchError):
            is_vp9_keyframe(data)
        return

    info = parse_vp9_header(data)
    assert info.profile == case["profile"]
    assert info.is_keyframe is case["is_keyframe"]
    assert info.show_frame is case["show_frame"]
    assert info.width == case["width"]
    assert info.height == case["height"]
    assert is_vp9_keyframe(data) is case["is_keyframe"]


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=c["description"]) for c in _VP9_SPEC["framing_cases"]],
)
def test_vp9_framing_spec(case: dict[str, Any]) -> None:
    seq = int(case["seq"])
    vp9 = bytes.fromhex(case["vp9_hex"])
    expected_wire = bytes.fromhex(case["wire_hex"])

    wire = encode_frame(seq, vp9, case["t_ms"])
    assert wire == expected_wire

    decoded_seq, t_ms, decoded_vp9 = decode_frame(wire)
    assert t_ms == case["t_ms"]
    assert decoded_seq == seq
    assert decoded_vp9 == vp9


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=c["description"]) for c in _VP9_SPEC["invalid_wire_cases"]],
)
def test_vp9_invalid_wire_spec(case: dict[str, Any]) -> None:
    wire = bytes.fromhex(case["wire_hex"])
    with pytest.raises(OpenWatchError):
        decode_frame(wire)


def test_synthetic_vp9_matches_spec_vectors() -> None:
    assert synthetic_vp9_keyframe(640, 480, bytes.fromhex("aabb")).hex() == "824983420027f01df0aabb"
    assert synthetic_vp9_keyframe(1280, 720, b"\x01").hex() == "82498342004ff02cf001"
    assert synthetic_vp9_delta(bytes.fromhex("dead")).hex() == "860000dead"


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=c["description"]) for c in _REPLAY_SPEC["cases"]],
)
def test_replay_buffer_spec(case: dict[str, Any]) -> None:
    buf = ReplayBuffer(
        max_bytes=int(case["max_bytes"]),
        max_frames=int(case["max_frames"]),
    )
    kf = synthetic_vp9_keyframe(640, 480)
    delta = synthetic_vp9_delta()

    for step in case["steps"]:
        op = step["op"]
        if op == "push_keyframe":
            if step.get("expect_error"):
                with pytest.raises(OpenWatchError):
                    buf.push(kf)
            else:
                seq = buf.push(kf)
                assert seq == step["expect_seq"]
        elif op == "push_delta":
            if step.get("expect_error"):
                with pytest.raises(OpenWatchError):
                    buf.push(delta)
            else:
                seq = buf.push(delta)
                assert seq == step["expect_seq"]
        elif op == "apply_server_ack":
            buf.apply_server_ack(int(step["seq"]))
            assert buf.seqs == step["expect_seqs"]
        elif op == "resume":
            if step.get("expect_error"):
                with pytest.raises(OpenWatchError) as gap:
                    buf.resume(int(step["seq"]))
                assert gap.value.code == "transport"
            else:
                assert [f.seq for f in buf.resume(int(step["seq"]))] == step["expect_seqs"]
        elif op == "frames_from":
            frames = buf.frames_from(int(step["seq"]))
            assert [f.seq for f in frames] == step["expect_seqs"]
        elif op == "record_result":
            buf.record_result_received(int(step["seq"]))
            assert buf.client_ack == step["expect_client_ack"]
        else:
            pytest.fail(f"unsupported replay_buffer spec op: {op!r}")


def test_custom_replay_window_preserves_capture_time() -> None:
    replay = ReplayBuffer(max_frames=5000)
    log = SendLog(replay)
    frame = synthetic_vp9_keyframe(640, 360)
    for seq in range(3601):
        replay.retain(log.vp9(frame, 120_000 + seq))
    assert len(replay) == 3601
    assert log.result_time(0) == 120.0


def test_reserved_frame_is_not_a_replay_gap() -> None:
    replay = ReplayBuffer(max_frames=1)
    frame = synthetic_vp9_keyframe(640, 360)
    replay.push(frame)
    replay.apply_server_ack(1)
    queued = replay.reserve(frame, 100)
    assert replay.resume(1) == []
    replay.retain(queued)
    assert replay.resume(1) == [queued]


def test_oversized_keyframe_evicts_deltas() -> None:
    buf = ReplayBuffer(max_bytes=65536)
    buf.push(synthetic_vp9_keyframe(320, 240) + bytes(65536))
    buf.push(synthetic_vp9_delta())
    assert buf.frames_from(0) == []
    assert buf.total_bytes == 0


def test_replay_buffer_single_gop_exceeding_cap_never_leaves_delta_at_head_p7() -> None:
    """Single GOP exceeding max_frames/max_bytes clears cleanly; head is always keyframe."""
    buf = ReplayBuffer(max_bytes=1024 * 1024, max_frames=3)
    kf = synthetic_vp9_keyframe(320, 240)
    delta = synthetic_vp9_delta()

    assert buf.push(kf) == 0
    assert buf.push(delta) == 1
    assert buf.push(delta) == 2
    assert buf.seqs == [0, 1, 2]

    # 4th frame in the same GOP exceeds max_frames=3: must NOT leave a delta at head.
    assert buf.push(delta) == 3
    assert buf.seqs == []
    assert buf.total_bytes == 0

    # Subsequent deltas before the next keyframe must also not sit at the head.
    assert buf.push(delta) == 4
    assert buf.seqs == []

    # Next keyframe resumes clean buffering with keyframe at head.
    assert buf.push(kf) == 5
    assert buf.push(delta) == 6
    assert buf.seqs == [5, 6]
    assert buf.frames_from(0)[0].is_keyframe is True


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=f"code-{c['code']}-{c['action']}") for c in _CLOSE_SPEC["cases"]],
)
def test_close_codes_spec(case: dict[str, Any]) -> None:
    disp = classify_close_code(int(case["code"]))
    assert disp.code == case["code"]
    assert disp.action == case["action"]
    assert disp.retryable is case["retryable"]


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=f"http-{c['status']}-{c['body_code']}") for c in _HTTP_SPEC["cases"]],
)
def test_http_errors_spec(case: dict[str, Any]) -> None:
    """Verify HTTP status/body classification matches spec/protocol/http_errors.json."""
    body = json.dumps({"error": case["body_code"], "message": f"test {case['status']}"})
    err = classify_http_error(int(case["status"]), body)
    assert err.status == case["status"]
    assert err.error_type == case["error_type"]
    assert err.retryable is case["retryable"]


def test_question_mappings_are_serializable_and_detached() -> None:
    choices = ["on", "off"]
    options = {"heatmap": True}
    config = build_stream_config(
        None,
        questions=[
            {"id": "q", "text": "light?", "type": MappingProxyType({"choice": choices})},
            {"id": "p", "text": "where?", "type": {"points": MappingProxyType(options)}},
            MappingProxyType({"id": "b", "text": "box?", "type": {"boxes": options}}),
        ],
        model="span-03",
        res=640,
        answers_per_s=None,
        metadata=None,
    )
    choices.clear()
    options.clear()
    questions = json.loads(json.dumps(config))["questions"]
    assert questions[0]["type"] == {"choice": ["on", "off"]}
    assert questions[1]["type"] == {"points": {"heatmap": True}}
    assert questions[2]["type"] == {"boxes": {"heatmap": True}}


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=c["description"]) for c in _QUESTIONS_SPEC["valid_cases"]],
)
def test_questions_valid_spec(case: dict[str, Any]) -> None:
    """Valid questions from spec/protocol/questions.json pass config & FilterEngine."""
    q = case["question"]
    cfg = build_stream_config(
        None,
        questions=[q],
        model="span-03",
        res=640,
        answers_per_s={},
        metadata=None,
    )
    assert len(cfg["questions"]) == 1
    engine = FilterEngine(cfg["questions"])
    assert q["id"] in engine.values


@pytest.mark.parametrize(
    "case",
    [pytest.param(c, id=c["description"]) for c in _QUESTIONS_SPEC["invalid_cases"]],
)
def test_questions_invalid_spec(case: dict[str, Any]) -> None:
    """Invalid questions from spec/protocol/questions.json are rejected with OpenWatchError."""
    q = case["question"]
    with pytest.raises(OpenWatchError) as exc_info:
        build_stream_config(
            None,
            questions=[q],
            model="span-03",
            res=640,
            answers_per_s={},
            metadata=None,
        )
    assert exc_info.value.code == "invalid_config"
    with pytest.raises(OpenWatchError):
        FilterEngine([q])


def test_state_machine_spec_constants_and_states() -> None:
    """SDK timeouts, queue limits, retry statuses, and states match state_machine.json."""
    assert set(get_args(StreamState)) == set(_STATE_MACHINE_SPEC["states"])

    timeouts = _STATE_MACHINE_SPEC["timeouts_s"]
    assert timeouts["http_request"] == HTTP_REQUEST_TIMEOUT_S
    assert timeouts["ws_connect"] == WS_CONNECT_TIMEOUT_S
    assert timeouts["end_drain"] == END_DRAIN_TIMEOUT_S
    assert timeouts["ack_interval"] == ACK_INTERVAL_S
    assert timeouts["default_hold_seconds"] == DEFAULT_HOLD_SECONDS

    limits = _STATE_MACHINE_SPEC["limits"]
    assert limits["max_result_queue"] == MAX_RESULT_QUEUE
    assert limits["max_event_queue"] == MAX_EVENT_QUEUE
    assert limits["ack_every_results"] == ACK_EVERY_RESULTS
    assert limits["max_outbound_queue"] == MAX_OUTBOUND_QUEUE

    assert frozenset(_STATE_MACHINE_SPEC["http_retry_statuses"]) == HTTP_RETRY_STATUSES


@pytest.mark.parametrize("status", [401, 403, 409, 429, 500, 502, 503, 504])
def test_http_upgrade_errors_preserve_status_and_retry_policy(status: int) -> None:
    error = handshake_error(status, {"Retry-After": "1"})
    assert error.status == status
    assert error.retry_after == 1
    assert error.retryable == (status == 429 or status >= 500)
    if status in (401, 403):
        assert error.code == "unauthorized"
    if status == 409:
        assert error.code == "already_attached"


@pytest.mark.parametrize("code", [4029, 4503])
def test_unknown_close_codes_are_not_http_statuses(code: int) -> None:
    assert classify_close_code(code).action == "fatal_protocol"


def test_url_errors_omit_credentials() -> None:
    with pytest.raises(OpenWatchError) as base:
        OpenWatch(api_key="test", base_url="bad://marker-base")
    with pytest.raises(OpenWatchError) as scheme:
        build_ws_attach_url("https://example.invalid/?token=marker-query", "marker-token", 0)
    for error in (base.value, scheme.value):
        assert error.code == "invalid_config"
        assert "marker-" not in str(error)


def test_image_reattach_preserves_opaque_routing() -> None:
    url = "wss://example.test/ws?tag=%2f&ack&to%6Ben=old&tag=x+y&image_base=7&image_elapsed%5fms=50"
    assert build_ws_attach_url(url, "a+b &", 4, 5, 100) == (
        "wss://example.test/ws?tag=%2f&tag=x+y&token=a%2Bb+%26&ack=4&image_base=5&image_elapsed_ms=100"
    )


@pytest.mark.parametrize("code", [1002, 4005, 4777])
def test_close_codes_this_sdk_does_not_know_reconnect(code: int) -> None:
    assert classify_close_code(code).retryable is True


def test_ack_timeout_close_is_final() -> None:
    disp = classify_close_code(4408)
    assert (disp.retryable, disp.error_code) == (False, "ack_timeout")


def test_ws_attach_url_replaces_existing_token_and_ack_py2() -> None:
    """build_ws_attach_url replaces token and ack instead of duplicating query params."""
    url = build_ws_attach_url(
        "wss://example.com/v1/streams/s1/ws?foo=1&token=old&ack=99&bar=2",
        "new_tok",
        7,
    )
    assert "token=old" not in url
    assert "ack=99" not in url
    assert "foo=1" in url
    assert "bar=2" in url
    assert "token=new_tok" in url
    assert "ack=7" in url


@pytest.mark.parametrize(
    "raw",
    [
        b"binary-not-text",
        "not-json{",
        "[]",
        json.dumps({}),
        json.dumps({"type": ""}),
        json.dumps({"type": 5}),
        json.dumps({"type": "ack"}),
        json.dumps({"type": "ack", "seq": True}),
        json.dumps({"type": "result", "answers": []}),  # missing seq
        json.dumps({"type": "result", "seq": 0, "answers": "bad"}),
        json.dumps({"type": "result", "seq": 0, "answers": [{"question": "door", "value": None}]}),
        json.dumps(
            {
                "type": "result",
                "seq": 0,
                "answers": [
                    {"question": "door", "value": {"yes_no": "not_a_bool"}, "confidence": 0.9}
                ],
            }
        ),
        json.dumps(
            {
                "type": "result",
                "seq": 0,
                "answers": [{"question": "people", "value": {"count": "3"}, "confidence": 0.9}],
            }
        ),
        json.dumps(
            {
                "type": "result",
                "seq": 0,
                "answers": [{"question": "door", "value": {"yes_no": True}, "confidence": "high"}],
            }
        ),
        json.dumps(
            {
                "type": "result",
                "seq": 0,
                "answers": [
                    {"question": "door", "value": {"yes_no": True}, "probs": {"yes": "bad"}}
                ],
            }
        ),
        json.dumps(
            {
                "type": "result",
                "seq": 0,
                "answers": [{"question": "door", "value": {"yes_no": True}, "onset": "bad"}],
            }
        ),
        json.dumps(
            {
                "type": "result",
                "seq": 0,
                "answers": [
                    {"question": "door", "value": {"yes_no": True}, "where": {"point": "bad"}}
                ],
            }
        ),
        '{"type":"ended","reason":42}',
        '{"type":"ended","duration_s":"1.5"}',
        '{"type":"result","seq":0,"answers":[{"question":"door","value":{"yes_no":true},"heatmap":[1,1,"AA=="]}]}',
    ],
)
def test_validate_server_message_rejects_malformed_p2_py2(raw: str | bytes) -> None:
    """Strict validation rejects malformed JSON, missing seq, and bad answer types."""
    kinds = {"door": "yes_no", "people": "count"}
    with pytest.raises(OpenWatchError) as exc_info:
        validate_server_message(raw, kinds)
    assert exc_info.value.code == "protocol_error"


def test_validate_server_message_ignores_unknown_type_n7() -> None:
    """Forward-compatible unknown server message types are ignored without protocol_error."""
    kinds = {"door": "yes_no"}
    mtype, payload = validate_server_message(
        json.dumps({"type": "stats", "fps": 5, "dropped": 0}),
        kinds,
    )
    assert mtype == "ignored"
    assert payload["type"] == "stats"


def test_v2_frame_size_and_time_bounds() -> None:
    header = synthetic_vp9_keyframe(640, 360)
    vp9 = header + bytes((1 << 20) - len(header))
    wire = encode_frame(0, vp9, (1 << 64) - 1)
    assert wire[:16] == bytes(8) + b"\xff" * 8
    assert wire[16:] == vp9
    with pytest.raises(OpenWatchError):
        encode_frame(0, vp9 + b"x", 0)
    for t_ms in [-1, 1 << 64]:
        with pytest.raises(OpenWatchError):
            encode_frame(0, header, t_ms)


@pytest.mark.parametrize("res", [True, "640", 640.5, 65536, float("inf"), None])
def test_reject_invalid_stream_resolution(res: Any) -> None:
    with pytest.raises(OpenWatchError) as exc:
        build_stream_config(
            {"res": res},
            questions=[{"id": "door", "type": "yes_no", "text": "open?"}],
            model="span-03",
            res=640,
            answers_per_s=None,
            metadata=None,
        )
    assert exc.value.code == "invalid_config"


@pytest.mark.parametrize("metadata", ["text", [], None])
def test_invalid_config_metadata(metadata: Any) -> None:
    with pytest.raises(OpenWatchError) as exc:
        build_stream_config(
            {"metadata": metadata},
            questions=[{"id": "door", "type": "yes_no", "text": "open?"}],
            model="span-03",
            res=640,
            answers_per_s=None,
            metadata=None,
        )
    assert exc.value.code == "invalid_config"


@pytest.mark.parametrize("model", [None, True, 123, " "])
def test_invalid_stream_model(model: Any) -> None:
    with pytest.raises(OpenWatchError) as exc:
        build_stream_config(
            {"model": model},
            questions=[{"id": "door", "type": "yes_no", "text": "open?"}],
            model="span-03",
            res=640,
            answers_per_s=None,
            metadata=None,
        )
    assert exc.value.code == "invalid_config"


def test_v2_stream_body() -> None:
    question = {"id": "door", "type": "yes_no", "text": "open?"}
    rates = {"yes_no": 2, "count": 0, "points": 5}
    config = build_stream_config(
        {"fps": 15},
        questions=[question],
        model="span-03",
        res=1024,
        answers_per_s=rates,
        metadata=None,
    )
    assert "fps" not in config
    assert config["answers_per_s"] == rates
    for invalid in [5, {"yes_no": -1}, {"boxes": 256}, {"other": 1}, {"count": True}]:
        with pytest.raises(OpenWatchError):
            build_stream_config(
                {"answers_per_s": invalid},
                questions=[question],
                model="span-03",
                res=640,
                answers_per_s=None,
                metadata=None,
            )


@pytest.mark.parametrize(
    ("kind", "value"),
    [
        ("yes_no", 1),
        ("choice", False),
        ("moment", "true"),
        ("count", True),
        ("count", "2"),
        ("points", [{"x": 1, "y": "0"}]),
        ("points", [{"x": 1, "y": 0, "score": "0.9"}]),
        ("boxes", [{"x0": 0, "x1": 1, "y0": 0, "y1": 1, "score": True}]),
        ("boxes", [{"x0": 0, "x1": 1, "y0": 0, "y1": float("inf")}]),
    ],
)
def test_strict_wire_types(kind: str, value: Any) -> None:
    raw = json.dumps(
        {"type": "result", "seq": 0, "answers": [{"question": "q", "value": {kind: value}}]}
    )
    with pytest.raises(OpenWatchError) as caught:
        validate_server_message(raw, {"q": kind})
    assert caught.value.code == "protocol_error"


@pytest.mark.parametrize(
    "bad",
    [
        {"value": {"points": [{}]}},
        {"value": {"points": [{"x": 1, "y": 0, "score": float("nan")}]}},
        {"value": {"points": [{"x": 10**400, "y": 0}]}},
        {"value": {"points": [{"x": 0, "y": 1}, {"x": 0}]}},
        {"probs": {"yes": "oops"}},
        {"onset": 10**400},
        {"where": {"box": [1]}},
    ],
)
def test_offline_filter_preserves_location_on_bad_data(bad: dict[str, Any]) -> None:
    engine = FilterEngine([{"id": "q", "type": {"points": {"heatmap": False}}, "text": "where?"}])
    point = {"x": 0.1, "y": 0.2}
    answer = {"question": "q", "value": {"points": [point]}}
    engine.process_answer(0, answer)
    engine.process_result({"t": 1, "answers": [{**answer, **bad}]})
    assert engine.values["q"] == [point]
    last = engine.signal("q").last
    assert last is not None
    assert last.t == 0


def test_offline_filter_skips_ambiguous_answers() -> None:
    engine = FilterEngine([{"id": "entry", "type": "moment", "text": "Someone enters"}])
    answer = {"question": "entry", "value": {"moment": True, "count": 2}}
    assert engine.process_result({"t": 1, "answers": [answer]}) == []
    assert engine.values["entry"] is None
    assert engine.process_answer(2, {"question": "entry", "value": {"moment": True}})


def test_ivf_rejects_truncated_tail() -> None:
    header = b"DKIF\0\0 \0VP90".ljust(32, b"\0")
    for partial in [b"\x02", b"\x02" + bytes(11) + b"x"]:
        with pytest.raises(OpenWatchError, match="truncated"):
            parse_ivf_frames(header + partial)


def test_unknown_filter_name_is_rejected() -> None:
    with pytest.raises(OpenWatchError, match="debouce"):
        FilterEngine([{"id": "door", "type": "yes_no", "text": "Open?"}], {"door": {"debouce": 1}})


@pytest.mark.asyncio
async def test_cancelled_iterator_does_not_remove_a_queued_result() -> None:
    queue = DeliveryQueue[int](2)
    reader = DeliveryIterator(queue)
    task = asyncio.create_task(reader.__anext__())
    await asyncio.sleep(0)
    queue.push(7)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await queue.receive(0) == 7


@pytest.mark.asyncio
async def test_result_overflow_reports_once_before_retained_results() -> None:
    queue = DeliveryQueue[int](2)
    for i in range(4):
        queue.push(i)
    queue.close(None)
    with pytest.raises(OpenWatchError) as exc:
        await queue.receive(0)
    assert exc.value.code == "result_overflow"
    assert [await queue.receive(0) for _ in range(3)] == [2, 3, None]


@pytest.mark.asyncio
async def test_inbox_coalesces_only_adjacent_acks_and_preserves_close() -> None:
    inbox = SocketInbox(3)
    await inbox.put(("ack", {"seq": 3}))
    await inbox.put(("ack", {"seq": 1}))
    await inbox.put(("result", {"seq": 0}))
    await inbox.put(("ack", {"seq": 4}))
    await inbox.put(("ack", {"seq": 5}))
    error = OpenWatchError("bad result", code="protocol_error")
    inbox.close(error)
    assert await inbox.get() == ("ack", {"seq": 3})
    assert await inbox.get() == ("result", {"seq": 0})
    assert await inbox.get() == ("ack", {"seq": 5})
    assert await inbox.get() is error


@pytest.mark.asyncio
async def test_inbox_keeps_last_read_on_write_failure() -> None:
    inbox = SocketInbox(1)
    await inbox.put(("result", {"seq": 0}))
    blocked = asyncio.create_task(inbox.put(("result", {"seq": 1})))
    await asyncio.sleep(0)
    assert not blocked.done()
    blocked.cancel()
    error = ConnectionError("write failed")
    inbox.close(error)
    await asyncio.gather(blocked, return_exceptions=True)
    assert await inbox.get() == ("result", {"seq": 0})
    assert await inbox.get() == ("result", {"seq": 1})
    assert await inbox.get() is error


def test_image_resend_limits_match_spec() -> None:
    limits = _IMAGE_RESEND_SPEC["limits"]
    assert (limits["max_images"], limits["max_bytes"]) == (MAX_RESEND_IMAGES, MAX_RESEND_BYTES)


@pytest.mark.parametrize("case", _IMAGE_RESEND_SPEC["cases"], ids=lambda c: str(c["description"]))
def test_image_resend_spec(case: dict[str, Any]) -> None:
    limits = _IMAGE_RESEND_SPEC["limits"]
    images = ImageResend(
        max_images=case.get("max_images", limits["max_images"]),
        max_bytes=case.get("max_bytes", limits["max_bytes"]),
    )
    for step in case["steps"]:
        if step["op"] == "send":
            # Each image's first byte is its index, so a resend names what it carries.
            images.record_sent(bytes([images.sent]) * step["size"])
        elif step["op"] == "result":
            assert images.answered(step["client_seq"]) is step["expect_delivered"]
        else:
            assert images.image_base() == step["expect_image_base"]
            assert [image[0] for image in images.unanswered()] == step["expect_resend"]
