import type { EventMessage } from "../messaging/messages.js"
import type { DeadLetter, EnqueueDecision, SequencedDeadLetterQueue } from "./dead-letter-queue.js"
import type { UnitOfWork } from "../unit-of-work/unit-of-work.js"

/**
 * How long a parked event waits before its next attempt, in milliseconds. What
 * {@link retrying} takes.
 *
 * Called each time the event fails: `attempts` counts its failures so far,
 * including this one (1 when a live failure first parks it, 2 after the first
 * retry that fails again). `cause` is the error the handler just threw, and
 * `event` is the event that failed, narrowed with `is(event, Descriptor)` as a
 * `Sequence` narrows it.
 *
 * The answer is a finite number, zero or more. Anything else throws, which
 * fails the batch (or the retry) that asked. There is no answer that stops a
 * lane: a lane that cannot succeed is retried at whatever the function caps at,
 * and a fix that deploys then clears it without an operator. A failure that can
 * never succeed is better not thrown at all, but decided by the handler.
 */
export type RetryDelay = (attempts: number, cause: Error, event: EventMessage) => number

/** What a retried processor keeps on a letter, under `diagnostics.backoff`. */
type RetryState = {
  readonly attempts: number
  /** Epoch ms from which the letter is due. */
  readonly retryAt: number
}

/** The key a letter's retry state is kept under. */
const STATE = "backoff"

/** How often the letter has failed, as recorded on it. 0 when it records nothing. */
function attemptsOf(letter: DeadLetter): number {
  const state = letter.diagnostics[STATE]
  if (typeof state !== "object" || state === null) return 0
  const { attempts } = state as { attempts?: unknown }
  return typeof attempts === "number" ? attempts : 0
}

/**
 * Epoch ms from which a letter is due. 0, which is always due, for a letter
 * that records no time: one parked behind another and never attempted, one
 * parked before the processor was retried, or one an earlier version held.
 */
export function dueAt(letter: DeadLetter): number {
  const state = letter.diagnostics[STATE]
  if (typeof state !== "object" || state === null) return 0
  const { retryAt } = state as { retryAt?: unknown }
  return typeof retryAt === "number" ? retryAt : 0
}

/**
 * A queue that records, on every letter that fails, how often it has failed
 * and when it is due again. Internal to a retried processor: it is what the
 * processor parks into and replays from.
 *
 * - `enqueue`, the live failure that parks a lane, records the first attempt.
 * - `enqueueIfPresent` records nothing. Those letters were never attempted, so
 *   they are due as soon as they become the head.
 * - `process` records the next attempt on a letter whose replay fails again.
 *   It rides on the decision's `diagnostics`, which every queue applies when it
 *   requeues; wrapping `requeue` would not see it, because a queue calls that
 *   on itself.
 *
 * It does not decide which lanes are due. That is the caller's filter, with
 * {@link dueAt}, so a replay an operator asks for is not held back by the
 * schedule.
 *
 * `parked` is told about every letter this queue parks, with the time from
 * which it is due and the unit of work it was parked in.
 */
export function pacedDeadLetterQueue<U extends UnitOfWork>(
  queue: SequencedDeadLetterQueue<U>,
  delay: RetryDelay,
  parked: (dueAt: number, uow?: U) => void,
): SequencedDeadLetterQueue<U> {
  function failed(attempts: number, cause: Error, event: EventMessage): RetryState {
    const ms = delay(attempts, cause, event)
    if (typeof ms !== "number" || !Number.isFinite(ms) || ms < 0) {
      throw new Error(
        `retrying: a delay is a number of milliseconds, zero or more — got ${String(ms)} for attempt ${attempts}`,
      )
    }
    return { attempts, retryAt: Date.now() + ms }
  }

  return {
    ...queue,

    async enqueue(group, letter, uow) {
      const state = failed(1, letter.cause, letter.message)
      await queue.enqueue(group, { ...letter, diagnostics: { ...letter.diagnostics, [STATE]: state } }, uow)
      parked(state.retryAt, uow)
    },

    async enqueueIfPresent(group, sequenceIdentifier, letterSupplier, uow) {
      const blocked = await queue.enqueueIfPresent(group, sequenceIdentifier, letterSupplier, uow)
      // Due when it becomes the head, which may be at once: the replay that
      // was ahead of it can evict the last letter before it just as this commits.
      if (blocked) parked(0, uow)
      return blocked
    },

    async process(group, sequenceFilter, processingTask, unitOfWork) {
      return queue.process(
        group,
        sequenceFilter,
        async (letter, uow) => {
          const decision = await processingTask(letter, uow)
          if (!decision.shouldEnqueue) return decision
          const state = failed(attemptsOf(letter) + 1, decision.cause ?? letter.cause, letter.message)
          return { ...decision, diagnostics: { ...decision.diagnostics, [STATE]: state } } satisfies EnqueueDecision
        },
        unitOfWork,
      )
    },
  }
}

/**
 * A {@link RetryDelay} that doubles: `initialMs` after the first failure,
 * twice that after the second, and so on up to `maxMs`, then spread by ±25% so
 * lanes that failed together do not all come due together.
 *
 * The spread is applied after the cap, so a capped delay lands up to 25%
 * either side of `maxMs`.
 *
 * ```ts
 * retrying(deadLettering(processor, queue, byAccount), exponentialBackoff(30_000, 3_600_000))
 * ```
 */
export function exponentialBackoff(initialMs: number, maxMs: number): RetryDelay {
  if (!Number.isFinite(initialMs) || initialMs <= 0 || !Number.isFinite(maxMs) || maxMs < initialMs) {
    throw new Error(
      `exponentialBackoff: the first delay is a positive number of milliseconds and the cap is at least that — ` +
        `got ${initialMs} and ${maxMs}`,
    )
  }
  return (attempts) => Math.min(initialMs * 2 ** (attempts - 1), maxMs) * (0.75 + Math.random() * 0.5)
}
