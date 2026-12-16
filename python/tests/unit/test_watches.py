from __future__ import annotations

import pytest

from openwatch.watches import (
    Category,
    Condition,
    Count,
    Event,
    Location,
    Watch,
    coerce_watch,
    coerce_watches,
    parse_watch,
)


def test_typed_watches_serialize() -> None:
    assert Condition("Is the door open?").to_api() == {
        "name": "is_the_door_open",
        "type": "yes_no",
        "text": "Is the door open?",
    }
    assert Category("light", ["red", "green"], name="l").to_api()["options"] == ["red", "green"]
    assert [
        w.type for w in (Event("a"), Count("b"), Location("c", shape="point"), Location("d"))
    ] == [
        "moment",
        "number",
        "point",
        "box",
    ]
    assert Category("x", ["a", "b"]).as_question() == {
        "type": "choice",
        "text": "x",
        "options": ["a", "b"],
    }
    assert Condition("door open", threshold=0.75).to_api() == {
        "name": "door_open",
        "type": "yes_no",
        "text": "door open",
        "threshold": 0.75,
    }
    many = Category("many", [str(i) for i in range(32)])
    assert many.options is not None
    assert len(many.options) == 32


@pytest.mark.parametrize(
    "make",
    [
        lambda: Category("x", ["only"]),
        lambda: Category("x", [str(i) for i in range(33)]),
        lambda: Category("x", ["a", " "]),
        lambda: Watch("x", type="yes_no", options=["a", "b"]),
        lambda: Watch("x", type="yes_no", threshold=1.5),
        lambda: Watch("x", type="yes_no", threshold=-0.1),
        lambda: Watch("x", type="maybe"),  # pyright: ignore[reportArgumentType]
        lambda: Condition("   "),
    ],
)
def test_validation(make: object) -> None:
    with pytest.raises(ValueError):  # noqa: PT011
        make()  # pyright: ignore[reportCallIssue]


def test_templates() -> None:
    template = Condition("is the gripper holding {thing}")
    assert template.variables == {"thing"}
    with pytest.raises(ValueError, match="placeholders"):
        template.to_api()
    filled = template.format(thing="the red cup")
    assert isinstance(filled, Condition)
    assert filled.text == "is the gripper holding the red cup"
    assert filled.name == "is_the_gripper_holding_the_red_cup"
    with pytest.raises(KeyError):
        template.format()


def test_partial_and_named_templates() -> None:
    named = Condition("is {who} at the {place}", name="{who}_waiting")
    partial = named.partial(who="courier")
    assert partial.variables == {"place"}
    assert partial.name == "courier_waiting"
    assert partial.format(place="door").text == "is courier at the door"


def test_parse_and_coerce() -> None:
    light = parse_watch("light=choice:what color is the light|red|yellow|green")
    assert isinstance(light, Category)
    assert (light.name, light.options) == ("light", ("red", "yellow", "green"))
    assert isinstance(parse_watch("moment:someone falls"), Event)
    assert isinstance(parse_watch("box:the cup"), Location)
    assert parse_watch("point:the cup").type == "point"
    assert isinstance(coerce_watch("is the light red"), Condition)
    assert isinstance(coerce_watch("number:how many cars"), Count)
    assert coerce_watch("what is it: a test") == Condition("what is it: a test")
    mapped = coerce_watch(
        {"name": "c", "type": "choice", "text": "x", "options": ["a", "b"], "threshold": 0.6}
    )
    assert isinstance(mapped, Category)
    assert mapped.threshold == 0.6
    # Only canonical Span-03 API types are accepted (no legacy SDK aliases).
    for legacy in ("condition", "event", "category", "count", "location"):
        with pytest.raises(ValueError, match="unknown watch type"):
            coerce_watch({"type": legacy, "text": "x"})
    with pytest.raises(ValueError, match="unknown watch fields"):
        coerce_watch({"type": "yes_no", "text": "x", "colour": "red"})
    with pytest.raises(ValueError, match="type:text"):
        parse_watch("no colon")


def test_names_must_be_unique() -> None:
    with pytest.raises(ValueError, match="unique"):
        coerce_watches([Condition("door open"), Condition("door open")])
    with pytest.raises(ValueError, match="at least one"):
        coerce_watches([])


def test_equality_and_repr() -> None:
    assert Event("x") == Event("x")
    assert hash(Event("x")) == hash(Event("x"))
    assert Event("x") != Condition("x")
    assert (
        repr(Category("x", ["a", "b"], name="c")) == "Category('x', options=['a', 'b'], name='c')"
    )
