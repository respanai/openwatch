# Watches

A **watch** is a plain-English question you ask the model to evaluate on every frame of a video
stream. There is no fixed label taxonomy — any question works.

Each watch has a **name**, a **type** (which defines the structured shape of the model's answer),
and the **text** of the question.

## The Six Watch Types

Every watch `type` matches the Span-03 API contract directly:

| `type` | Question pattern | Answer shape |
|---|---|---|
| `moment` | Did something happen at this moment? | `{ fired, t, conf, instances }` |
| `yes_no` | Is something true right now? | `{ value, p_yes, conf }` |
| `choice` | Which of 2–32 options applies? | `{ value, conf }` |
| `number` | How many are visible? | `{ value, conf }` |
| `box` | Where is something (bounding box)? | `{ where: { box, point }, conf }` |
| `point` | Where is something (center point)? | `{ where: { point }, conf }` |

## Defining Watches

Pass watches to `client.live.connect()` or `client.analyze_video()` as a **name-keyed map**
(recommended — the keys become the watch names and signal lookup keys):

**Python**

```python
watches = {
    "person_enters": {"type": "moment", "text": "a person enters the room"},
    "door_open": {"type": "yes_no", "text": "the door is open"},
    "traffic_light": {
        "type": "choice",
        "text": "traffic light color",
        "options": ["red", "yellow", "green"],
    },
    "queue_len": {"type": "number", "text": "people waiting in line"},
    "red_cup": {"type": "box", "text": "the red cup"},
    "cup_center": {"type": "point", "text": "the red cup"},
}
```

**TypeScript**

```ts
const watches = {
  person_enters: { type: "moment", text: "a person enters the room" },
  door_open: { type: "yes_no", text: "the door is open" },
  traffic_light: {
    type: "choice",
    text: "traffic light color",
    options: ["red", "yellow", "green"],
  },
  queue_len: { type: "number", text: "people waiting in line" },
  red_cup: { type: "box", text: "the red cup" },
  cup_center: { type: "point", text: "the red cup" },
} as const;
```

### Typed Watch Classes & Templates

You can also construct watches with typed classes (`Event`, `Condition`, `Category`, `Count`,
`Location`) when you want reusable templates with `{placeholders}`:

**Python**

```python
from openwatch import Category, Condition, Count, Event, Location

holding = Condition("the gripper is holding {object}", name="holding").format(
    object="the red cup"
)
light = Category("traffic light color", ["red", "yellow", "green"], name="light")
queue = Count("people waiting in line", name="queue")
cup = Location("the red cup", shape="box", name="cup")  # or shape="point"
```

**TypeScript**

```ts
import { Category, Condition, Count, Event, Location } from "openwatch";

const holding = new Condition("the gripper is holding {object}", { name: "holding" }).format({
  object: "the red cup",
});
const light = new Category("traffic light color", ["red", "yellow", "green"], { name: "light" });
const queue = new Count("people waiting in line", { name: "queue" });
const cup = new Location("the red cup", { shape: "box", name: "cup" }); // or shape: "point"
```

## Watches vs. Filters vs. Events

- **[Watches](docs/watches.md)** define **what the model looks for** on each frame (sent to the model API).
- **[Filters](docs/filters.md)** configure the **client-side timing and threshold rules** (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`, `min_conf`).
- **[Events](docs/events.md)** deliver **clean typed transitions** (`stream.events()`) and current filtered values (`stream.values`).
