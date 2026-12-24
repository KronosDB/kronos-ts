---
"@kronos-ts/core": minor
---

A processor can retry its parked lanes itself: `retrying(deadLettering(processor, queue, sequenceOf), delay)`.

`delay` is `(attempts, cause, event) => milliseconds`, asked each time an event fails with the error the handler just threw. The running processor wakes when the earliest parked event is due, replays the lanes that are due and sleeps again, so there is no interval to set. It starts and stops with the processor, and with several nodes the one holding a lane's segment retries it. Nothing is evicted, however often an event fails. `retrying` only takes a processor that `deadLettering` has wrapped; without a queue it does not compile.

Breaking:

- `deadLetterBackoff`, its `retryNow`, `DeadLetterBackoffPolicy` and `DeadLetterBackoffFailure` are removed. Move the policy from the queue to the processor: `deadLetterBackoff(queue, ({ attempts, letter }) => …)` becomes `retrying(processor, (attempts, cause, event) => …)`. Where `retryNow` was followed by a reprocess, call `processor.reprocessDeadLetters((lane) => lane === id)` alone: it replays the lane at once, whether or not it is due.
- A delay can no longer answer `"hold"`. A lane that cannot succeed is retried at whatever the delay caps at. A delay that is not a finite number of milliseconds, zero or more, throws and fails the batch. A letter an earlier version held is due at the first start.
- `exponentialBackoff({ initialDelayMs, maxDelayMs, multiplier })` is now `exponentialBackoff(initialMs, maxMs)`, both required. It doubles; the ±25% spread is unchanged.

Letters already parked keep their `diagnostics.backoff`. Letters parked without one, which is every letter parked by a processor that had no backoff, are due as soon as a retried processor starts.

A letter parked while its processor was replaying the log now records `diagnostics.replay`, and `ctx.isReplay()` is true when that letter is replayed. Before, a replayed letter always said `false`.
