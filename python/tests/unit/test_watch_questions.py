from typing import Any

import pytest

from openwatch import OpenWatchError, Question
from openwatch.protocol import build_stream_config


def wire(questions: Any) -> list[dict[str, Any]]:
    return build_stream_config(
        None, questions=questions, model="span-03", res=640, answers_per_s=None, metadata=None
    )["questions"]


def test_watch_question_ids_and_kinds() -> None:
    labels = ["cat", "dog"]
    species = Question.choice("Which animal?", labels)
    labels.clear()
    named = {"id": "q1", "text": "How many?", "type": "count"}
    questions = [
        "Visible?",
        named,
        Question.moment("Did it move?", id="q3"),
        species,
        Question.points("Point", heatmap=True),
        Question.boxes("Box"),
        Question.count("Count"),
        Question.yes_no("Present?", id="present"),
    ]
    resolved = wire(questions)
    assert [q["id"] for q in resolved] == ["q2", "q1", "q3", "q4", "q5", "q6", "q7", "present"]
    assert [q["type"] for q in resolved] == [
        "yes_no",
        "count",
        "moment",
        {"choice": ["cat", "dog"]},
        {"points": {"heatmap": True}},
        {"boxes": {"heatmap": False}},
        "count",
        "yes_no",
    ]
    assert wire(questions) == resolved
    assert named == resolved[1]
    assert species.id is None
    assert wire(species)[0]["id"] == "q1"
    assert wire(Question.boxes("Box", heatmap=True))[0]["type"] == {"boxes": {"heatmap": True}}
    assert wire(Question.points("Where?"))[0]["type"] == {"points": {"heatmap": False}}


@pytest.mark.parametrize(
    "invalid",
    [
        [],
        "  ",
        [21],
        b"abc",
        3,
        Question.count(" "),
        Question.moment("Start?", id=" "),
        [Question.count("Count", id="x"), Question.boxes("Box", id="x")],
        Question.choice("Species?", ["cat", "cat"]),
        Question.choice("Which?", ["only"]),
        {"text": "missing ID", "type": "count"},
    ],
)
def test_reject_invalid_questions(invalid: Any) -> None:
    with pytest.raises(OpenWatchError) as exc:
        wire(invalid)
    assert exc.value.code == "invalid_config"
