from __future__ import annotations

import pytest

from openwatch.client import (
    FrameResult,
    ModelList,
    qualify_model,
    same_weight,
    strip_generation,
)

LIVE_MODELS = {
    "latest": "v14",
    "generation": "span-03",
    "models": [
        {"name": "span-03", "weight": "v14", "fps_allowed": [5, 6, 8, 10]},
        {"name": "span-03-v14", "weight": "v14", "fps_allowed": [5, 6, 8, 10]},
        {"name": "span-03-v12", "weight": "v12-6000", "fps_allowed": None},
        {"name": "v12-6000", "weight": None, "fps_allowed": None},
        {"name": "v14", "weight": None, "fps_allowed": [5, 6, 8, 10]},
    ],
}


def test_model_aliases_resolve_like_the_live_server() -> None:
    models = ModelList.model_validate(LIVE_MODELS)
    assert models.resolve("span-03") == "span-03-v14"
    assert models.resolve("span-03-v12") == "span-03-v12"
    assert models.resolve("v12-6000") == "span-03-v12"
    assert models.weight_of("span-03") == "v14"
    assert models.weight_of("span-03-v12") == "v12-6000"
    info = models.get("span-03-v12")
    assert info is not None
    assert info.fps_allowed == []  # null on the wire


def test_model_name_helpers() -> None:
    assert qualify_model("v14") == "span-03-v14"
    assert qualify_model("span-03-v14") == "span-03-v14"
    assert strip_generation("span-03-v14") == "v14"
    assert same_weight("v14", "span-03-v14")
    assert not same_weight("v14", None)


def test_frame_result_access_and_unknown_fields() -> None:
    result = FrameResult.model_validate(
        {
            "frame": 3,
            "t": 0.6,
            "answers": [
                {"name": "door", "type": "yes_no", "value": True, "conf": 0.9, "new_field": 1},
                {
                    "name": "cup",
                    "type": "box",
                    "value": [0.1, 0.2, 0.3, 0.4],
                    "where": {"box": [0.1, 0.2, 0.3, 0.4]},
                    "instances": None,
                },
            ],
            "timing": {"server_ms": 950.5},
        }
    )
    assert result["door"].value is True
    assert result["cup"].box == (0.1, 0.2, 0.3, 0.4)
    assert result["cup"].instances == []
    assert result.values() == {"door": True, "cup": [0.1, 0.2, 0.3, 0.4]}
    assert result.server_ms == 950.5
    assert "door" in result
    assert result.get("nope") is None
    with pytest.raises(KeyError):
        result["nope"]


def test_where_to_pixels() -> None:
    from openwatch.client import Where

    where = Where(point=(0.5, 0.25), box=(0.1, 0.2, 0.3, 0.4))
    assert where.box_pixels(640, 360) == (64, 72, 192, 144)
    assert where.point_pixels(640, 360) == (320, 90)
    assert Where().box_pixels(640, 360) is None


def test_box_instances_without_time_are_accepted() -> None:
    # Shape observed on the live preview: point/box instances carry no "t".
    result = FrameResult.model_validate(
        {
            "frame": 0,
            "t": 0.0,
            "answers": [
                {
                    "name": "cup",
                    "type": "box",
                    "value": [0.1, 0.2, 0.3, 0.4],
                    "conf": 0.4,
                    "instances": [{"conf": 0.4, "where": {"box": [0.1, 0.2, 0.3, 0.4]}}],
                }
            ],
        }
    )
    assert result["cup"].instances[0].t is None
