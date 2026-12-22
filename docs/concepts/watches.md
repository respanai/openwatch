# Questions

Each stream has a fixed set of questions. Use a unique `id` to correlate answers with questions, configure filters and read values.

```json
[
  {"id": "door", "type": "yes_no", "text": "Is the door open?"},
  {"id": "arrival", "type": "moment", "text": "Someone enters the room"},
  {"id": "people", "type": "count", "text": "How many people are visible?"},
  {"id": "light", "type": {"choice": ["bright", "dark"]}, "text": "How bright is the room?"},
  {"id": "where", "type": {"points": {"heatmap": true}}, "text": "Point at the door"},
  {"id": "person", "type": {"boxes": {"heatmap": false}}, "text": "Box the nearest person"}
]
```

Several questions can share the same type. For example, add a second `count` question with ID `cars` alongside `people`. Each answer carries the corresponding ID in `question`. See the [two-count example](../quickstart.md#ask-several-questions-at-once).

Use `yes_no` and `choice` for ongoing states. Use `moment` for a discrete occurrence. Use `count` for quantities, `points` for positions and `boxes` for regions. The Python and TypeScript signal constructors accept these same question objects.

Configure [filters](filters.md) by question ID. A filter changes how your application interprets the answer. It has no effect on the question sent to the model.
