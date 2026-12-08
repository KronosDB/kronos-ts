---
"@kronos-ts/core": minor
---

`deadLettering` takes lanes finer than its sequence: `deadLettering(processor, queue, sequenceOf, laneOf)`. The sequence is still the one `concurrent` and `segmented` must share, and decides what runs one event at a time and which segment an event is in. A failing event parks only its lane and what follows it there; the rest of its sequence goes on, in log order. A lane is named by its sequence and its own key together (`["A","x"]`), so it never reaches across two sequences. Without `laneOf` a lane is its sequence, named as before.

This lets a processor run one register's receipts one at a time, side by side with other registers, while a receipt that fails parks only itself.
