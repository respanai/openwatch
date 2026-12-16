import { describe, expect, it } from "vitest";
import {
  Category,
  Condition,
  Count,
  Event,
  Location,
  Watch,
  coerceWatch,
  coerceWatches,
  parseWatch,
  type WatchType,
} from "../../src/index.js";

describe("watches", () => {
  it("serialize to the API format", () => {
    expect(new Condition("Is the door open?").toApi()).toEqual({
      name: "is_the_door_open",
      type: "yes_no",
      text: "Is the door open?",
    });
    expect(new Category("light", ["red", "green"], { name: "l" }).toApi().options).toEqual([
      "red",
      "green",
    ]);
    expect(
      [
        new Event("a"),
        new Count("b"),
        new Location("c", { shape: "point" }),
        new Location("d"),
      ].map((w) => w.type),
    ).toEqual(["moment", "number", "point", "box"]);
    expect(new Category("x", ["a", "b"]).asQuestion()).toEqual({
      type: "choice",
      text: "x",
      options: ["a", "b"],
    });
    expect(new Location("d", { shape: "point" }).shape).toBe("point");
    expect(new Condition("door open", { threshold: 0.75 }).toApi()).toEqual({
      name: "door_open",
      type: "yes_no",
      text: "door open",
      threshold: 0.75,
    });
    expect(
      new Category(
        "many",
        Array.from({ length: 32 }, (_, i) => String(i)),
      ).options,
    ).toHaveLength(32);
  });

  it.each([
    () => new Category("x", ["only"]),
    () =>
      new Category(
        "x",
        Array.from({ length: 33 }, (_, i) => String(i)),
      ),
    () => new Category("x", ["a", " "]),
    () => new Watch("x", { type: "yes_no", options: ["a", "b"] }),
    () => new Watch("x", { type: "yes_no", threshold: 1.5 }),
    () => new Watch("x", { type: "yes_no", threshold: -0.1 }),
    () => new Watch("x", { type: "maybe" as WatchType }),
    () => new Condition("   "),
    () => new Location("x", { shape: "circle" as "box" }),
  ])("validates %#", (make) => {
    expect(make).toThrow();
  });

  it("fill templates", () => {
    const template = new Condition("is the gripper holding {thing}");
    expect([...template.variables]).toEqual(["thing"]);
    expect(() => template.toApi()).toThrow(/placeholders/);
    const filled = template.format({ thing: "the red cup" });
    expect(filled).toBeInstanceOf(Condition);
    expect(filled.text).toBe("is the gripper holding the red cup");
    expect(filled.name).toBe("is_the_gripper_holding_the_red_cup");
    expect(() => template.format({})).toThrow(/missing template values: thing/);
    expect(new Condition("literal {{braces}}").variables.size).toBe(0);
    expect(new Condition("unbalanced {").variables.size).toBe(0);
  });

  it("fill templates partially and in names", () => {
    const named = new Condition("is {who} at the {place}", { name: "{who}_waiting" });
    const partial = named.partial({ who: "courier" });
    expect([...partial.variables]).toEqual(["place"]);
    expect(partial.name).toBe("courier_waiting");
    expect(partial.format({ place: "door" }).text).toBe("is courier at the door");
    expect(named.renamed("x").name).toBe("x");
    expect(named.renamed("x")).toBeInstanceOf(Condition);
  });

  it("parse specs and coerce values", () => {
    const light = parseWatch("light=choice:what color is the light|red|yellow|green");
    expect(light).toBeInstanceOf(Category);
    expect([light.name, light.options]).toEqual(["light", ["red", "yellow", "green"]]);
    expect(parseWatch("moment:someone falls")).toBeInstanceOf(Event);
    expect(parseWatch("box:the cup")).toBeInstanceOf(Location);
    expect(parseWatch("point:the cup").type).toBe("point");
    expect(parseWatch("choice:light|red|green").type).toBe("choice");
    expect(coerceWatch("is the light red")).toBeInstanceOf(Condition);
    expect(coerceWatch("number:how many cars")).toBeInstanceOf(Count);
    expect(coerceWatch("what is it: a test").equals(new Condition("what is it: a test"))).toBe(
      true,
    );
    const mapped = coerceWatch({
      name: "c",
      type: "choice",
      text: "x",
      options: ["a", "b"],
      threshold: 0.6,
    });
    expect(mapped).toBeInstanceOf(Category);
    expect(mapped.threshold).toBe(0.6);
    expect(coerceWatch({ type: "moment", text: "x" })).toBeInstanceOf(Event);
    // Only canonical Span-03 API types are accepted (no legacy SDK aliases).
    for (const legacy of ["condition", "event", "category", "count", "location"]) {
      expect(() => coerceWatch({ type: legacy as WatchType, text: "x" })).toThrow(
        /unknown watch type/,
      );
    }
    expect(() =>
      coerceWatch({ type: "yes_no", text: "x", colour: "red" } as unknown as { text: string }),
    ).toThrow(/unknown watch fields/);
    expect(() => parseWatch("no colon")).toThrow(/type:text/);
    expect(() => parseWatch("blob:x")).toThrow(/unknown watch type/);
  });

  it("require unique names", () => {
    expect(() => coerceWatches([new Condition("door open"), new Condition("door open")])).toThrow(
      /unique/,
    );
    expect(() => coerceWatches([])).toThrow(/at least one/);
  });

  it("compare by value", () => {
    expect(new Event("x").equals(new Event("x"))).toBe(true);
    expect(new Event("x").equals(new Condition("x"))).toBe(false);
    expect(JSON.stringify(new Category("x", ["a", "b"], { name: "c" }))).toBe(
      '{"name":"c","type":"choice","text":"x","options":["a","b"]}',
    );
  });
});
