---
"@kronos-ts/core": minor
---

A stored event reaches a state's case and an event handler only when its name and version both match the descriptor, the rule `is()` already applied. Before, dispatch matched by name alone, so a case or handler for `X@2.0` was handed stored `X@1.0` events with a payload of the old shape, and a state's first case for a name took every version of it.

A state or processor that relied on that has to name each version it reads: one case or handler per descriptor, which can share one function typed on the fields both versions hold, or an upcast from the old version to the new one in `upcastingEventStore`. Queries still ask for a type by name, so every version comes back from the log.
