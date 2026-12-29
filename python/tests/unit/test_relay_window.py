import pytest
from respan.span03._watch import _InputWindow

from openwatch._inputs import MAX_UNIT
from openwatch.errors import OpenWatchError


def test_single_unit_fallback() -> None:
    window = _InputWindow({})
    assert window.reserve(1) == 0
    assert window.reserve(1) is None
    window.acknowledge(1)
    assert window.reserve(MAX_UNIT) == 1


@pytest.mark.parametrize(
    "ack",
    [
        {"input_window": 8},
        {"input_window_bytes": MAX_UNIT},
        {"input_window": None, "input_window_bytes": None},
        *[{"input_window": n, "input_window_bytes": MAX_UNIT} for n in (0, -1, 33, 2.5, True, "2")],
        *[
            {"input_window": 8, "input_window_bytes": n}
            for n in (0, MAX_UNIT - 1, MAX_UNIT * 2 + 1, MAX_UNIT + 0.5, True, "16777216")
        ],
    ],
)
def test_invalid_window(ack: dict[str, object]) -> None:
    with pytest.raises(OpenWatchError, match="invalid relay input window"):
        _InputWindow(ack)


def test_payload_and_unit_limits_with_cumulative_acks() -> None:
    window = _InputWindow({"input_window": 3, "input_window_bytes": MAX_UNIT})
    assert window.reserve(1) == 0
    assert window.reserve(1) == 1
    assert window.reserve(MAX_UNIT - 1) is None
    window.acknowledge(1)
    assert window.reserve(MAX_UNIT - 1) == 2
    assert window.full
    assert window.reserve(1) is None
    for cursor in (1, 0, 4, 2.5, True, "2", None):
        with pytest.raises(OpenWatchError, match="invalid input ACK"):
            window.acknowledge(cursor)
    window.acknowledge(3)
    assert window.empty
    assert [window.reserve(10) for _ in range(3)] == [3, 4, 5]
    assert window.reserve(1) is None
    window.acknowledge(6)
    assert window.reserve(MAX_UNIT) == 6
