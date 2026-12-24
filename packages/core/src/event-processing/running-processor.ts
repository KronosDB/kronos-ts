import { qualifiedNameToString, type EventMessage } from "../messaging/messages.js"
import type {
  EventProcessor,
  EventProcessorStatus,
  RunningProcessor,
  SegmentStatus,
} from "./processor.js"
import type { EventHandler } from "./handler.js"
import type { MessageStream, SequencedEvent } from "./source.js"
import type { UnitOfWork } from "../unit-of-work/unit-of-work.js"
import type { DeadLetter } from "./dead-letter-queue.js"
import { laneWithin, type Sequence } from "./sequence.js"
import { deadLetteringDelivery } from "./dead-lettering.js"
import { type DeadLetterReprocessor, deadLetterReprocessor } from "./dead-letter-reprocessor.js"
import { dueAt, pacedDeadLetterQueue } from "./dead-letter-retry.js"
import {
  type TrackingToken,
  globalSequenceToken,
  replayToken,
  isReplayToken,
  isReplaying,
  advanceTokenTo,
  isMergedToken,
  handledByMergedHalf,
  mergedToken,
  reachedBy,
  tokenPast,
} from "./tracking-token.js"
import { isUnableToClaimToken } from "./token-store.js"
import { type Segment, inSegment, mergeableSegmentId, segmentsOf, sequenceHash, splitSegment } from "./segment.js"
import { sharedStream } from "./shared-stream.js"
import { generateIdentifier } from "../messaging/identifier.js"
import type { EventQuery } from "../event-sourcing/dcb-query.js"
import type { CommandBus } from "../command-handling/bus.js"
import type { QueryBus, SubscriptionCapableQueryBus } from "../query-handling/bus.js"
import type { EventStore } from "../event-sourcing/event-store.js"
import { eventHandlerContext, type EventHandlerContext } from "./context.js"

/** The longest wait between retries of a failed batch (ms). */
const MAX_RETRY_DELAY_MS = 60_000

/**
 * How long a retried processor goes without looking at its parked lanes (ms).
 * It wakes for the earliest letter it knows to be due; this is for what it
 * cannot know: a lane another replayer held when it last looked, and a letter
 * something else parked or released.
 */
const RETRY_LOOK_MS = 60_000

/** Thrown into a lane's replay to end it when the processor has stopped. Never reaches a caller. */
const RETRY_STOPPED = new Error("the processor stopped")

/** Events per batch while the processor is behind, unless `batched` says otherwise. */
const DEFAULT_REPLAY_BATCH_SIZE = 1000

const isPromiseLike = (value: unknown): value is PromiseLike<unknown> =>
  value !== null &&
  (typeof value === "object" || typeof value === "function") &&
  typeof (value as { then?: unknown }).then === "function"

/**
 * One event handler as the processor sees it: the definition, plus the buses
 * ITS context reaches. The buses ride on the entry rather than on the
 * processor because which bus a handler dispatches through is a property of
 * the handler's deployment, not of the cursor it shares with its neighbours.
 */
export type ProcessorHandlerEntry<
  U extends UnitOfWork = UnitOfWork,
  E extends EventStore = EventStore,
> = {
  readonly definition: EventHandler<any, EventHandlerContext<E, SubscriptionCapableQueryBus<U>, U>>
  readonly commandBus?: CommandBus<U>
  readonly queryBus?: QueryBus<U>
  /**
   * The log THIS handler's `ctx.load` sources from. Per entry, like the buses —
   * and absent means the log the processor itself reads, which is the honest
   * default: an automation reacting to a log almost always decides against it.
   */
  readonly eventStore?: E
}

export type RunEventProcessorOptions<
  U extends UnitOfWork = UnitOfWork,
  E extends EventStore = EventStore,
> = {
  readonly processor: EventProcessor<U>
  readonly handlers: ReadonlyArray<ProcessorHandlerEntry<U, E>>
}

/** A segment this node holds and handles. */
type Worker = {
  readonly segment: Segment
  readonly token: () => TrackingToken
  readonly status: () => SegmentStatus
  /** Renew the claim by writing the token, fenced — which is also how a node learns it lost one. */
  readonly renew: () => Promise<void>
  /** Stop handling; write where it got to; release the claim unless told to keep it. */
  readonly stop: (release: boolean) => Promise<void>
}

/**
 * Start one delivery: read the log from the committed token, hand each event to
 * the handlers registered for it, and commit the new token in the same unit of
 * work the handlers wrote in.
 *
 * Internal to assembly — a host reaches the result as `app.processors`.
 *
 * A processor is one or more SEGMENTS, each with its own token and claim. A
 * node handles the segments it holds — claimed on start and every claim
 * interval after, renewed while held, released on stop — and every token write
 * is fenced on the claim. The segments a node holds share one read of the log.
 *
 * Failure semantics are the two the surface names, and nothing in between:
 * - No dead-letter queue → the error PROPAGATES. The batch rolls back, the
 *   token does not advance, the stream is realigned to the checkpoint and the
 *   batch is redelivered after a delay. The first delay is twice the polling
 *   interval; every consecutive failure doubles it, up to 60 seconds. A
 *   successful batch, or a stop and start, returns it to the first delay. A
 *   read model never silently skips. Other segments go on.
 * - Dead-letter queue → the failed event and everything behind it in its lane
 *   are parked, the batch commits, and the token advances past the pill.
 */
export function runEventProcessor<U extends UnitOfWork, E extends EventStore = EventStore>(
  options: RunEventProcessorOptions<U, E>,
): RunningProcessor {
  const { processor, handlers } = options
  const { name, eventStore, tokenStore, unitOfWork: newUoW, sequence, lane, concurrent: sideBySide, retryDelay } = processor
  // `batched(p, n)` is n at the head and behind it; unwrapped, one at the head
  // and the larger batch only while behind. A retry is one either way.
  const batchSize = processor.batchSize ?? 1
  const replayBatchSize = processor.batchSize ?? DEFAULT_REPLAY_BATCH_SIZE
  const pollingIntervalMs = processor.pollingIntervalMs ?? 500
  // How often a node looks for free segments, renews the claims it holds, and
  // writes where a quiet segment has got to: half the token store's claim
  // timeout, so a live node never lets a claim lapse.
  const claimIntervalMs = (tokenStore.claimTimeoutMs ?? 10_000) / 2
  const firstRetryDelayMs = pollingIntervalMs * 2

  const initialSegments = processor.segments?.count ?? 1
  const sequenceOf = processor.segments?.sequenceOf
  // Who this node is to the token store. One per running processor: two in one
  // process are two claimants, exactly as two processes would be.
  let owner = generateIdentifier()
  let participating = false

  // A retried processor parks into, and replays from, a queue that records on
  // each failing letter when it is due again, and is told when a letter parks:
  // the retry looks once the batch that parked it has committed.
  const deadLetterQueue =
    processor.deadLetterQueue !== undefined && retryDelay !== undefined
      ? pacedDeadLetterQueue(processor.deadLetterQueue, retryDelay, (due, uow) => {
          if (uow === undefined) wakeRetry(due)
          else uow.onAfterCommit(() => wakeRetry(due))
        })
      : processor.deadLetterQueue

  // With a queue configured, handler failures are caught and parked (not
  // propagated), so the batch commits and the token advances past the poison
  // pill. `sequence` is guaranteed present alongside a queue — `eventProcessor`
  // rejects the other combination at construction.
  const deadLetterDelivery =
    deadLetterQueue && sequence
      ? deadLetteringDelivery({ queue: deadLetterQueue, processingGroup: name, sequence: lane ? laneWithin(sequence, lane) : sequence })
      : undefined

  // Replays a parked letter through the handlers that have not handled it,
  // with a context built from the reprocess unit of work exactly as live
  // delivery does.
  const reprocessor: DeadLetterReprocessor | undefined = deadLetterQueue
    ? deadLetterReprocessor({
        queue: deadLetterQueue,
        processingGroup: name,
        unitOfWork: newUoW,
        replay: replayDeadLetter,
      })
    : undefined

  // The queue the processor's own retries replay from, when it is retried.
  const retryQueue = retryDelay !== undefined ? deadLetterQueue : undefined

  // The handlers by event name, then version. A handler takes the events its
  // descriptor names, by name AND version, the rule `is()` applies: a handler
  // for `X@2.0` is not handed a stored `X@1.0`. Reading both versions is two
  // handlers, one per descriptor; an upcast that lifts `X@1.0` to `X@2.0` runs
  // in the log, before this, so the `2.0` handler receives it.
  const handlerMap = new Map<string, Map<string, ProcessorHandlerEntry<U, E>[]>>()
  for (const entry of handlers) {
    const { descriptor } = entry.definition
    const eventName = qualifiedNameToString(descriptor.name)
    let byVersion = handlerMap.get(eventName)
    if (!byVersion) handlerMap.set(eventName, (byVersion = new Map()))
    const bucket = byVersion.get(descriptor.version)
    if (bucket) bucket.push(entry)
    else byVersion.set(descriptor.version, [entry])
  }
  const handlersOf = (event: EventMessage) => handlerMap.get(qualifiedNameToString(event.name))?.get(event.version)

  // WHAT THE STORE IS ASKED FOR: the types somebody handles, and nothing else.
  // A type is a name, so every version of it comes back, and the versions no
  // handler names are dropped here.
  // The handlers are the whole truth about which events matter, so a store that
  // can filter (KronosDB does it on the server, Postgres in its WHERE clause)
  // never sends the rest. It is a request — `deliverEvent` still drops an event
  // nobody handles, so a store that ignores the query is just slower.
  const query: EventQuery | undefined = handlerMap.size > 0 ? { types: [...handlerMap.keys()] } : undefined
  const log = sharedStream(eventStore, { ...(query !== undefined ? { query } : {}), readAhead: replayBatchSize })

  const handled = (event: EventMessage) => handlersOf(event) !== undefined
  // Only events somebody handles are sequenced — the function is written for those.
  const hashOf = (event: EventMessage) => (sequenceOf === undefined ? 0 : sequenceHash(sequenceOf(event)))

  let isRunning = false
  // Which run this is: every start begins one and every stop ends it. A claim
  // round belongs to the run that began it, and one that answers after its run
  // ended hands its claims back instead of starting workers: claiming can cross
  // a round trip, and a stop and a start can both happen meanwhile.
  let run = 0
  const current = (r: number) => isRunning && r === run
  let claimTimer: ReturnType<typeof setInterval> | null = null
  let claiming: Promise<void> | null = null
  // Why the last claim round of this run failed, until one succeeds. Reported
  // by `status()` while no segment has an error of its own.
  let claimError: Error | undefined
  let stopping: Promise<void> = Promise.resolve()
  const workers = new Map<number, Worker>()
  const draining = new Map<number, Promise<void>>()
  // How the segments stood when the processor last stopped — what `status()`
  // reports until it runs again.
  let parked: SegmentStatus[] = []
  // Where each segment this node knows of has got to — the ones it holds, and
  // the ones it last reset. What `position` and `replaying` report.
  const known = new Map<number, TrackingToken>()
  // Segments released on purpose, and until when this node leaves them alone.
  const releasedUntil = new Map<number, number>()
  // Where the log ended when this run began (or was reset): a token short of it
  // is BEHIND, which is when the larger batch pays. Unknown is not an error —
  // a segment then goes by whether its last batch drained the stream.
  let backlogEnd: bigint | undefined

  // ── Retrying parked lanes ────────────────────────────────────────────────
  // One timer, set for the earliest parked letter this node knows to be due. A
  // pass replays every lane that is due, once each, and what it saw on the way
  // says when to look next. Nothing runs on a fixed interval.
  let retryTimer: ReturnType<typeof setTimeout> | null = null
  let retryTimerAt = Infinity
  let retryPass: Promise<void> | null = null
  // The earliest look asked for while a pass was running.
  let retryWanted = Infinity
  let lastRetryPass = 0
  // Lanes whose retry THREW rather than failed, and until when they are left
  // alone. Such a lane is as it was, so it is still due; without this every
  // pass would replay it, as often as the other lanes come due.
  const brokenUntil = new Map<string, number>()

  /**
   * Whether this node holds the segment a lane is in. A lane is named by its
   * sequence, or by its sequence and its own key (`laneWithin`), and the
   * sequence decides the segment. Read off the lane's NAME, not the parked
   * event: a queue may store the event in another form than the one the
   * sequence function was written for.
   */
  function holdsLane(laneId: string): boolean {
    let hash = 0
    if (sequenceOf !== undefined) {
      let sequenceId = laneId
      if (lane !== undefined) {
        try {
          const named: unknown = JSON.parse(laneId)
          if (Array.isArray(named) && typeof named[0] === "string") sequenceId = named[0]
        } catch {
          // Parked before the processor had lanes: the name is the sequence.
        }
      }
      hash = sequenceHash(sequenceId)
    }
    for (const worker of workers.values()) if (inSegment(worker.segment, hash)) return true
    return false
  }

  /** Look at the parked lanes at `at`, unless a look is already set for sooner. */
  function wakeRetry(at: number = Date.now()) {
    if (retryQueue === undefined || !isRunning) return
    if (retryPass !== null) {
      retryWanted = Math.min(retryWanted, at)
      return
    }
    // Never sooner than a polling interval after the last pass: a delay of
    // zero is a retry every interval, not a loop.
    const when = Math.max(at, lastRetryPass + pollingIntervalMs)
    if (retryTimer !== null) {
      if (retryTimerAt <= when) return
      clearTimeout(retryTimer)
    }
    retryTimerAt = when
    retryTimer = setTimeout(startRetryPass, Math.max(0, when - Date.now()))
    retryTimer.unref?.()
  }

  function startRetryPass() {
    retryTimer = null
    retryTimerAt = Infinity
    if (!isRunning || retryPass !== null) return
    const r = run
    retryWanted = Infinity
    const pass: Promise<void> = retryDueLanes(r)
      .catch((error) => {
        console.error(`Event processor "${name}": looking for parked lanes to retry failed, looking again in ${RETRY_LOOK_MS}ms:`, error)
        return Date.now() + RETRY_LOOK_MS
      })
      .then((next) => {
        if (retryPass === pass) retryPass = null
        lastRetryPass = Date.now()
        if (current(r)) wakeRetry(Math.min(next, retryWanted))
      })
    retryPass = pass
  }

  /**
   * Replay every lane of this node's segments whose head is due, each once.
   * Returns when to look again: when the earliest head that was not replayed
   * is due, and no later than {@link RETRY_LOOK_MS} from now.
   */
  async function retryDueLanes(r: number): Promise<number> {
    const attempted = new Set<string>()
    for (;;) {
      // Reset for each call: the last one, which finds nothing to replay, has
      // seen every lane as this pass left it.
      let next = Date.now() + RETRY_LOOK_MS
      if (!current(r) || workers.size === 0) return next
      // The lane this call is replaying. A pass tries each lane once, and the
      // queue does not say which one it took.
      let retried: string | undefined
      try {
        const replayed = await retryQueue!.process(
          name,
          (id, head) => {
            if (!holdsLane(id)) return false
            const due = Math.max(dueAt(head), brokenUntil.get(id) ?? 0)
            if (attempted.has(id) || due > Date.now()) {
              next = Math.min(next, due)
              return false
            }
            return true
          },
          async (letter, uow) => {
            // A stop does not wait for the rest of a long lane. Thrown rather
            // than decided, so the queue hands the lane back as it is.
            if (!current(r)) throw RETRY_STOPPED
            retried = letter.sequenceIdentifier
            try {
              await replayDeadLetter(letter, uow)
              return { shouldEnqueue: false }
            } catch (err) {
              return { shouldEnqueue: true, cause: err instanceof Error ? err : new Error(String(err)) }
            }
          },
          newUoW,
        )
        // A queue that says it replayed a lane and replayed no letter gives
        // nothing to tell the lanes apart by; look again later.
        if (!replayed || retried === undefined) return next
        attempted.add(retried)
        brokenUntil.delete(retried)
      } catch (error) {
        if (error === RETRY_STOPPED) return next
        // Before any letter was replayed, it is the queue that failed.
        if (retried === undefined) throw error
        console.error(
          `Event processor "${name}": retrying parked lane ${JSON.stringify(retried)} threw, trying it again in ${RETRY_LOOK_MS}ms:`,
          error,
        )
        attempted.add(retried)
        brokenUntil.set(retried, Date.now() + RETRY_LOOK_MS)
      }
    }
  }

  async function segmentsNow(): Promise<Segment[]> {
    let ids = await tokenStore.fetchSegments(name)
    if (ids.length === 0) {
      await tokenStore.initializeSegments(name, initialSegments)
      ids = await tokenStore.fetchSegments(name)
    }
    return segmentsOf(ids)
  }

  /** Renew what this node holds, and claim what is free, for run `r`. */
  async function claimRound(r: number) {
    await Promise.all([...workers.values()].map(worker => worker.renew()))
    if (!current(r)) return
    const segments = await segmentsNow()
    let quota = segments.length
    if (tokenStore.coordination && segments.length > 1) {
      participating = true
      quota = await tokenStore.coordination.quota(name, owner, segments.length)
    } else if (participating) {
      await tokenStore.coordination?.leave(name, owner)
      participating = false
    }
    if (!current(r)) return
    // Drain surplus workers before releasing their claims. Retain the oldest
    // assignments so a stable fleet does not reshuffle on each heartbeat.
    const surplus = [...workers.entries()].slice(quota)
    for (const [id] of surplus) {
      workers.delete(id)
      known.delete(id)
    }
    for (const [id, worker] of surplus) {
      const drain = worker.stop(true)
        .catch(error => console.error("Could not release segment", name, id, error))
        .finally(() => draining.delete(id))
      draining.set(id, drain)
    }
    if (workers.size >= quota || !current(r)) return
    const available = new Set(await tokenStore.fetchAvailableSegments(name))
    const pending = new Map<number, TrackingToken | undefined>()
    try {
      for (const segment of segments) {
        if (!current(r) || workers.size + pending.size >= quota) break
        if (workers.has(segment.id) || draining.has(segment.id) || !available.has(segment.id)) continue
        if ((releasedUntil.get(segment.id) ?? 0) > Date.now()) continue
        try {
          const stored = tokenStore.claimExisting
            ? await tokenStore.claimExisting(name, segment.id, owner)
            : await tokenStore.claimToken(name, segment.id, owner)
          pending.set(segment.id, stored)
        } catch (error) {
          if (!isUnableToClaimToken(error)) throw error
        }
      }
      if (!current(r) || !pending.size) return
      // Reconstruct masks once after claiming. A split or merge between
      // discovery and acquisition can change the range owned by a given id.
      const topology = tokenStore.claimExisting ? await segmentsNow() : segments
      if (!current(r)) return
      for (const segment of topology) {
        if (!pending.has(segment.id)) continue
        workers.set(segment.id, startWorker(segment, pending.get(segment.id)))
        pending.delete(segment.id)
      }
    } finally {
      await Promise.all([...pending.keys()].map(id => tokenStore.releaseClaim(name, id, owner)))
    }
  }

  /** Run claim round `r`; a failure is logged and kept for `status()`, and the next round retries. */
  async function claimOrReport(r: number) {
    try {
      await claimRound(r)
      if (current(r)) claimError = undefined
    } catch (error) {
      if (!current(r)) return
      claimError = error instanceof Error ? error : new Error(String(error))
      console.error(`Event processor "${name}": claiming segments failed, retrying in ${claimIntervalMs}ms:`, error)
    }
  }

  function claimSoon() {
    if (claiming !== null || !isRunning) return
    track(claimOrReport(run))
  }

  /** Make `round` the claim round a stop waits for. */
  function track(round: Promise<unknown>) {
    const tracked: Promise<void> = round
      .then(
        () => undefined,
        () => undefined,
      )
      .finally(() => {
        if (claiming === tracked) claiming = null
      })
    claiming = tracked
  }

  // Discovery precedes claiming. A competing operation may have changed
  // a range in between, even when its original segment id still exists.
  async function checkLayout(expected: Segment[]) {
    const current = new Map((await segmentsNow()).map(s => [s.id, s.mask]))
    if (expected.some(s => current.get(s.id) !== s.mask)) {
      throw new Error(`Processor "${name}": segment layout changed during the operation, retry it`)
    }
  }

  /** Take a segment for an operation on it: from the worker handling it, or by claiming it. */
  async function holdForOperation(id: number): Promise<"held" | "claimed"> {
    await draining.get(id)
    const worker = workers.get(id)
    if (worker !== undefined) {
      workers.delete(id)
      await worker.stop(false)
      return "held"
    }
    if (tokenStore.claimExisting) await tokenStore.claimExisting(name, id, owner)
    else await tokenStore.claimToken(name, id, owner)
    return "claimed"
  }

  /** After an operation: handle what this node now holds, or let it go when not running. */
  async function resume(segment: Segment, token: TrackingToken | undefined) {
    if (isRunning) workers.set(segment.id, startWorker(segment, token))
    else await tokenStore.releaseClaim(name, segment.id, owner)
  }

  function startWorker(segment: Segment, stored: TrackingToken | undefined): Worker {
    let token: TrackingToken = stored ?? globalSequenceToken(0n)
    known.set(segment.id, token)
    // Where the batch that just failed ended. Until the token is past it the
    // segment takes the normal batch size, however far behind it is: a failed
    // batch of a thousand tells nothing about WHICH event failed, and retrying it
    // whole would fail whole, forever, on a poison pill near its end.
    let cautiousUntil = 0n
    let attemptEnd = 0n
    let active = true
    let stream: MessageStream<SequencedEvent> | null = null
    let pollTimer: ReturnType<typeof setTimeout> | null = null
    // The between-batches hop. `setImmediate`, not `setTimeout(…, 0)`: both
    // runtimes clamp a zero timeout to a millisecond, which at batch size 1 is
    // a hard ceiling of a thousand events a second before any real work. Not
    // unref'd either — see `scheduleImmediate`.
    let pollImmediate: ReturnType<typeof setImmediate> | null = null
    let processing = false
    // The stream called while a poll was running. That poll may already have
    // looked for more and found none, so it polls once more when it is done.
    let woken = false
    let inFlight: Promise<void> = Promise.resolve()
    let renewing: Promise<void> = Promise.resolve()
    let caughtUp = false
    let lastError: Error | undefined
    // The wait before the next retry of a failed batch. Starts at the first delay,
    // doubles on every consecutive failure up to MAX_RETRY_DELAY_MS, and returns
    // to the first delay after a successful batch or a restart.
    let retryDelayMs = firstRetryDelayMs
    // With more than one segment, almost every event is in SOME OTHER segment,
    // so a quiet stretch is the normal case for each of them. Writing it at once
    // would be a token write per segment per event at the head; it is written
    // when the claim is renewed instead, and on stop. With one segment there is
    // nobody else's event to pass over, and it is written at once, as always.
    const deferQuiet = segment.mask !== 0
    let unwritten = false

    const accepts = (e: SequencedEvent) => handled(e.event) && inSegment(segment, hashOf(e.event))

    const set = (next: TrackingToken) => {
      token = next
      known.set(segment.id, next)
    }

    async function write(next: TrackingToken, uow?: U) {
      await tokenStore.store(name, segment.id, next, uow, owner)
    }

    /** Another node holds the claim now: stop handling this segment. */
    function lose() {
      if (!active) return
      clearInterval(heartbeat)
      active = false
      cancelScheduledPoll()
      stream?.close()
      stream = null
      if (workers.get(segment.id) === worker) workers.delete(segment.id)
      known.delete(segment.id)
      console.error(`Event processor "${name}": segment ${segment.id} is claimed by another node; no longer handling it`)
    }

    function openStream() {
      stream = log.open({ position: token.position(), token }, accepts)
      stream.setCallback(() => {
        if (!active) return
        if (processing) woken = true
        else scheduleImmediate()
      })
    }

    /**
     * A stream says how far it has looked. Through a stretch with nothing for
     * this segment in it the token would otherwise stay where the last event
     * left it, and a restart would read the stretch again. Only the position
     * moves — no handler ran, so there is nothing for the write to be atomic
     * with — and `advanceTokenTo` ends a replay when the position passes where
     * the reset began.
     */
    async function moveThroughQuietStretch() {
      const looked = stream?.progressToken?.()
      if (looked !== undefined && looked.position() > token.position()) {
        set(advanceTokenTo(token, looked))
        if (deferQuiet) unwritten = true
        else await write(token)
      }
    }

    // Keep an in-flight batch leased even during a drain. The checkpoint
    // remains fenced and advances only with the projection transaction.
    let extending: Promise<void> | undefined
    const heartbeat = setInterval(() => {
      if (!processing || extending) return
      extending = tokenStore.extendClaim(name, segment.id, owner)
        .catch(error => console.error("Could not renew in-flight segment", name, segment.id, error))
        .finally(() => { extending = undefined })
    }, claimIntervalMs)
    heartbeat.unref?.()

    function poll() {
      if (!active || processing) return
      processing = true
      woken = false
      inFlight = pollOnce().finally(() => {
        processing = false
        if (woken && active) {
          woken = false
          scheduleImmediate()
        }
      })
    }

    async function pollOnce() {
      try {
        // A renewal writes the token it read before this batch; let it land
        // first, or it could land after the batch and put the token back.
        await renewing
        if (!active) return
        if (!stream) openStream()

        // Check for stream errors — reopen if needed
        if (stream!.error()) {
          console.error(`Event processor "${name}": stream error, reopening:`, stream!.error())
          stream!.close()
          stream = null
          openStream()
          return
        }

        // Far behind the head, a batch is as many events as are ready, up to the
        // replay size; at the head, the normal size. A segment that just failed
        // retries ONE EVENT AT A TIME until it is past the failure, so the event
        // that fails ends up alone in its batch instead of dragging a thousand
        // others through every retry.
        const behind = isReplaying(token) || (backlogEnd !== undefined && token.position() < backlogEnd)
        const target = token.position() < cautiousUntil ? 1 : behind || !caughtUp ? replayBatchSize : batchSize
        attemptEnd = 0n

        const batch: SequencedEvent[] = []
        let event = stream!.next()
        while (event && batch.length < target) {
          batch.push(event)
          if (batch.length < target && stream!.hasNextAvailable()) event = stream!.next()
          else break
        }

        if (batch.length > 0) {
          caughtUp = false
          attemptEnd = batch[batch.length - 1]!.sequence + 1n
          await processBatch(batch)
          // A clean batch clears any prior error and the retry backoff — the
          // segment has recovered.
          lastError = undefined
          retryDelayMs = firstRetryDelayMs
          if (active) {
            if (stream!.hasNextAvailable()) scheduleImmediate()
            // Drained everything currently available — caught up until the
            // stream callback wakes us with new events.
            else {
              caughtUp = true
              await moveThroughQuietStretch()
              // A replay ends on a poll that finds nothing, and with the stream
              // dry there is no event to wake one.
              if (isReplayToken(token)) schedule(pollingIntervalMs)
            }
          }
        } else {
          caughtUp = true
          await moveThroughQuietStretch()
          if (active) schedule(pollingIntervalMs)
        }
      } catch (err) {
        if (isUnableToClaimToken(err)) {
          lose()
          return
        }
        lastError = err instanceof Error ? err : new Error(String(err))
        cautiousUntil = attemptEnd
        // A stopped segment schedules no retry, so it neither waits nor backs
        // off further.
        const retryInMs = active ? retryDelayMs : undefined
        console.error(
          retryInMs === undefined
            ? `Event processor "${name}" error during poll:`
            : `Event processor "${name}" error during poll, retrying in ${retryInMs}ms:`,
          err,
        )
        // Realign the stream to the committed checkpoint. During batch
        // accumulation the stream cursor advanced past this batch, but `token`
        // was NOT advanced — the failing UnitOfWork never reached
        // PREPARE_COMMIT. Closing lets the next poll reopen at
        // token.position() and re-read — and thus redeliver — the failed batch.
        // Mirrors Axon's close-and-reopen-from-token recovery.
        stream?.close()
        stream = null
        // The retry re-reads from the token, so a wake-up meanwhile adds
        // nothing, and must not cut the backoff short.
        woken = false
        if (retryInMs !== undefined) {
          retryDelayMs = Math.min(retryDelayMs * 2, Math.max(MAX_RETRY_DELAY_MS, firstRetryDelayMs))
          schedule(retryInMs)
        }
      }
    }

    async function processBatch(batch: SequencedEvent[]) {
      let batchEndToken: TrackingToken = token
      // Whether each event is delivered as part of a replay: the segment is
      // replaying, and the token just past this event is still within where it
      // had got to when it was reset. Per event — a replay can end inside a
      // batch — and read off the EVENT, not the token before it: through a
      // filtered stream the next event can be well past the reset point.
      const replaying: boolean[] = []
      // Whether each event is new to this segment. Only false just after a
      // merge, for an event the half that was ahead had already handled.
      const fresh: boolean[] = []
      let i = 0
      // A replay or a merge needs each event's token.
      for (; i < batch.length && (isReplayToken(batchEndToken) || isMergedToken(batchEndToken)); i++) {
        const sequencedEvent = batch[i]!
        const past = tokenPast(sequencedEvent)
        replaying.push(isReplayToken(batchEndToken) && batchEndToken.tokenAtReset.covers(past))
        fresh.push(!(isMergedToken(batchEndToken) && handledByMergedHalf(batchEndToken, hashOf(sequencedEvent.event), past)))
        batchEndToken = advanceTokenTo(batchEndToken, past)
      }
      // A plain token is replaced by each event's token in turn, so the rest of
      // the batch needs only the last one.
      if (i < batch.length) {
        for (; i < batch.length; i++) {
          replaying.push(false)
          fresh.push(true)
        }
        batchEndToken = tokenPast(batch[batch.length - 1]!)
      }

      // The MINTED handle is the batch's task — see the note in `localCommandBus`
      // for why it is read here rather than off `execute`'s parameter.
      const uow = newUoW()
      await uow.execute(async () => {
        if (sideBySide === undefined) {
          for (let i = 0; i < batch.length; i++) {
            if (!fresh[i]) continue
            uow.replaying = replaying[i]!
            const pending = deliverEvent(batch[i]!, uow, replaying[i]!)
            if (pending !== undefined) await pending
          }
        } else {
          uow.replaying = replaying[0] ?? false
          await deliverSideBySide(batch, replaying, fresh, uow, sideBySide)
        }

        // Only the token, fenced on the claim: a node that lost its claim fails
        // here and rolls the batch back.
        uow.onPrepareCommit(async () => {
          await write(batchEndToken, uow)
        })
      })

      set(batchEndToken)
      unwritten = false
    }

    function schedule(ms: number) {
      pollTimer = setTimeout(poll, ms)
      pollTimer.unref?.()
    }

    function scheduleImmediate() {
      cancelScheduledPoll()
      // NOT unref'd. Node does not count an unref'd immediate when it decides how
      // long to wait for I/O, so the next batch would wait for the next socket
      // read or timer — a millisecond or two a batch on a busy loop, and as long
      // as the loop is quiet on an idle one. An immediate runs on the next turn
      // of the loop anyway; it cannot keep a process alive.
      pollImmediate = setImmediate(poll)
    }

    function cancelScheduledPoll() {
      if (pollTimer !== null) {
        clearTimeout(pollTimer)
        pollTimer = null
      }
      if (pollImmediate !== null) {
        clearImmediate(pollImmediate)
        pollImmediate = null
      }
    }

    const worker: Worker = {
      segment,
      token: () => token,
      status: () => ({
        segment: segment.id,
        mask: segment.mask,
        position: token.position(),
        caughtUp,
        replaying: isReplaying(token),
        ...(lastError !== undefined ? { error: lastError } : {}),
      }),
      async renew() {
        // In-flight batches have an independent lease heartbeat.
        if (!active || processing) return
        // A WRITE, not `extendClaim`: the fenced write refuses a node that lost
        // its claim, where an extension would quietly match nothing — and a
        // node stuck retrying a failing handler would never find out. It also
        // writes where a quiet segment has got to.
        const attempt = write(token)
          .then(() => {
            unwritten = false
          })
          .catch((error) => {
            if (isUnableToClaimToken(error)) lose()
            else throw error
          })
        renewing = attempt.catch(() => {})
        await attempt
      },
      async stop(release) {
        if (!active) return
        active = false
        cancelScheduledPoll()
        stream?.close()
        stream = null
        await inFlight
        clearInterval(heartbeat)
        await extending
        await renewing
        try {
          if (unwritten) await write(token)
          if (release) await tokenStore.releaseClaim(name, segment.id, owner)
        } catch (error) {
          if (!isUnableToClaimToken(error)) throw error
        }
      },
    }

    poll()
    // This node now answers for the segment's parked lanes.
    wakeRetry()
    return worker
  }

  /**
   * A FRESH context per invocation, closed over the batch's unit of work, the
   * event being delivered, and the buses of the handler receiving it. Nothing
   * is ambient: what a handler can reach is exactly what is bound here.
   *
   * The unit of work spans the BATCH; the message does not — each event is
   * handed to its handler individually. What a handler emits carries nothing of
   * the triggering event unless the host wrapped that handler in
   * `correlatingHandler(next, from)`, which reads the event it is given and
   * attaches the cargo itself. The processor stamps nothing: it has no policy
   * to stamp.
   */
  function contextFor(
    uow: U,
    entry: ProcessorHandlerEntry<U, E>,
    replaying: boolean,
  ): EventHandlerContext<E, SubscriptionCapableQueryBus<U>, U> {
    // `ctx.load` sources from the entry's own log when it has one, and
    // otherwise from the log this delivery reads — the same store, in every
    // arrangement anybody actually writes.
    const loadFrom = entry.eventStore ?? eventStore
    const context = eventHandlerContext<U, E, SubscriptionCapableQueryBus<U>>({
      uow,
      eventStore: loadFrom as E,
      ...(entry.commandBus !== undefined ? { commandBus: entry.commandBus } : {}),
      ...(entry.queryBus !== undefined ? { queryBus: entry.queryBus } : {}),
    })
    // Fixed per EVENT, not read off the batch's task: with sequences side by
    // side the task's flag is shared by events on both sides of a replay's end.
    return { ...context, isReplay: () => replaying }
  }

  /**
   * The batch's sequences, side by side: each sequence's events one after
   * another in log order, the sequences all at once. Only events somebody
   * handles are sequenced — the function is written for those.
   *
   * Every sequence SETTLES before the batch does. A failure does not cut the
   * others short: they are still running against the batch's transaction, and
   * rolling it back under them would turn one failure into many. The error
   * that fails the batch is the one at the earliest position.
   */
  async function deliverSideBySide(batch: SequencedEvent[], replaying: boolean[], fresh: boolean[], uow: U, sequenceOf: Sequence) {
    const lanes = new Map<string, number[]>()
    for (let i = 0; i < batch.length; i++) {
      const event = batch[i]!.event
      if (!fresh[i] || !handled(event)) continue
      const id = sequenceOf(event)
      const lane = lanes.get(id)
      if (lane) lane.push(i)
      else lanes.set(id, [i])
    }
    const failures: Array<{ at: number; error: unknown }> = []
    await Promise.all(
      [...lanes.values()].map(async (lane) => {
        for (const i of lane) {
          try {
            const pending = deliverEvent(batch[i]!, uow, replaying[i]!)
            if (pending !== undefined) await pending
          } catch (error) {
            failures.push({ at: i, error })
            return
          }
        }
      }),
    )
    if (failures.length > 0) throw failures.reduce((first, f) => (f.at < first.at ? f : first)).error
  }

  /**
   * One event to each of its handlers, in order. A promise comes back only when
   * a handler returned one, and the handlers after it wait for it; when every
   * handler returned synchronously (most projections do), the event costs no
   * microtask turn. A synchronous throw is thrown from here, inside the batch's
   * task, which rejects with it just as it did when every handler was awaited.
   */
  function deliverEvent(sequencedEvent: SequencedEvent, uow: U, replaying: boolean): Promise<void> | undefined {
    const event = sequencedEvent.event
    const entries = handlersOf(event)
    if (!entries || entries.length === 0) return undefined

    if (deadLetterDelivery) {
      return deadLetterDelivery.deliver(
        { ...sequencedEvent, event },
        entries.map((entry) => ({
          definition: entry.definition,
          context: contextFor(uow, entry, replaying),
        })),
        uow,
        replaying,
      )
    }

    for (let i = 0; i < entries.length; i++) {
      const result = invoke(entries[i]!, sequencedEvent, uow, replaying)
      if (isPromiseLike(result)) return deliverRest(result, entries, i + 1, sequencedEvent, uow, replaying)
    }
    return undefined
  }

  function invoke(entry: ProcessorHandlerEntry<U, E>, sequencedEvent: SequencedEvent, uow: U, replaying: boolean): unknown {
    return entry.definition.handler(
      { ...sequencedEvent.event, sequence: sequencedEvent.sequence },
      contextFor(uow, entry, replaying),
    )
  }

  /** The handlers from `from` on, after `pending` settles, each awaited in turn. */
  async function deliverRest(
    pending: PromiseLike<unknown>,
    entries: ReadonlyArray<ProcessorHandlerEntry<U, E>>,
    from: number,
    sequencedEvent: SequencedEvent,
    uow: U,
    replaying: boolean,
  ): Promise<void> {
    await pending
    for (let i = from; i < entries.length; i++) await invoke(entries[i]!, sequencedEvent, uow, replaying)
  }

  // Replay a parked dead letter, with a context built the same way live
  // delivery builds one so dependencies resolve identically. A letter that
  // records the handler that failed (`diagnostics.handlerIndex`) is replayed
  // from that handler on: the handlers before it succeeded when the event was
  // delivered, and the ones after it were never called. A letter without one,
  // or with one past the end of the handlers, is replayed through all of them.
  // Throws on the first handler failure so the reprocessor can requeue the
  // letter (delivery is at-least-once → handlers must be idempotent).
  //
  // `ctx.isReplay()` answers what it did when the event was delivered: a letter
  // parked while the processor was replaying its log says so
  // (`diagnostics.replay`), and a handler that skips its side effects for
  // history skips them for this event whenever it is replayed.
  async function replayDeadLetter(letter: DeadLetter, uow: U): Promise<void> {
    const event = letter.message
    const entries = handlersOf(event)
    if (!entries || entries.length === 0) return
    const replaying = letter.diagnostics.replay === true
    uow.replaying = replaying

    const position =
      typeof letter.diagnostics.position === "number" ? BigInt(letter.diagnostics.position) : 0n
    const failed = letter.diagnostics.handlerIndex
    const from =
      typeof failed === "number" && Number.isInteger(failed) && failed >= 0 && failed < entries.length ? failed : 0
    for (let i = from; i < entries.length; i++) {
      const entry = entries[i]!
      await entry.definition.handler({ ...event, sequence: position }, contextFor(uow, entry, replaying))
    }
  }

  function position(): bigint {
    let low: bigint | undefined
    for (const token of known.values()) if (low === undefined || token.position() < low) low = token.position()
    return low ?? 0n
  }
  const replaying = () => [...known.values()].some(isReplaying)

  return {
    get name() {
      return name
    },
    get running() {
      return isRunning
    },
    get position() {
      return position()
    },
    get replaying() {
      return replaying()
    },

    status(): EventProcessorStatus {
      const held = workers.size > 0 || isRunning ? [...workers.values()].map((w) => w.status()) : parked
      const error = held.find((s) => s.error !== undefined)?.error ?? (isRunning ? claimError : undefined)
      return {
        running: isRunning,
        ...(error !== undefined ? { error } : {}),
        position: position(),
        caughtUp: held.length > 0 && held.every((s) => s.caughtUp),
        replaying: replaying(),
      }
    },

    segments() {
      return [...workers.values()].map((w) => w.status()).sort((a, b) => a.segment - b.segment)
    },

    async start() {
      if (isRunning) return
      await stopping
      if (isRunning) return
      owner = generateIdentifier()
      isRunning = true
      const r = ++run
      claimError = undefined
      backlogEnd = await eventStore.getHeadPosition().catch(() => undefined)
      if (!current(r)) return
      // Tracked like any other round, so a stop meanwhile waits for it. A first
      // round that fails is retried on the claim timer like any later one.
      const round = claimOrReport(r)
      track(round)
      await round
      if (!current(r)) return
      claimTimer = setInterval(claimSoon, claimIntervalMs)
      claimTimer.unref?.()
    },

    stop() {
      isRunning = false
      run++
      if (claimTimer !== null) {
        clearInterval(claimTimer)
        claimTimer = null
      }
      if (retryTimer !== null) {
        clearTimeout(retryTimer)
        retryTimer = null
        retryTimerAt = Infinity
      }
      brokenUntil.clear()
      const held = [...workers.values()]
      parked = held.map((w) => w.status())
      workers.clear()
      // A failed release must not let shutdown race another worker's
      // transaction, or prevent removal of this member from the fleet.
      const previous = stopping.catch(() => undefined)
      // A retry pass ends with the letter it is replaying, and the stop waits for that.
      const releases = [previous, claiming, retryPass, ...draining.values(), ...held.map(w => w.stop(true))]
      stopping = Promise.allSettled(releases).then(async results => {
        const errors = results.flatMap(result => result.status === "rejected" ? [result.reason] : [])
        if (participating) {
          participating = false
          try {
            await tokenStore.coordination?.leave(name, owner)
          } catch (error) {
            errors.push(error)
          }
        }
        if (errors.length === 1) throw errors[0]
        if (errors.length) throw new AggregateError(errors, `Could not stop processor "${name}" cleanly`)
      })
      return stopping
    },

    async reprocessDeadLetters(filter?: (sequenceId: string) => boolean) {
      if (!reprocessor) return false
      return reprocessor.reprocess(filter)
    },

    async resetTokens(startPosition: bigint = 0n, reset?: (uow: UnitOfWork) => Promise<void> | void) {
      if (isRunning) {
        throw new Error(`Processor "${name}" must be stopped before resetting tokens`)
      }
      await stopping

      // Every segment, held by this node for the reset: a node still running
      // the processor would go on from where it was and write over the reset.
      const segments = await segmentsNow()
      const claimed: number[] = []
      try {
        for (const { id } of segments) {
          try {
            if (tokenStore.claimExisting) await tokenStore.claimExisting(name, id, owner)
            else await tokenStore.claimToken(name, id, owner)
          } catch (error) {
            if (!isUnableToClaimToken(error)) throw error
            throw new Error(
              `Processor "${name}" cannot be reset: segment ${id} is held by another node. ` +
                `Stop the processor on every node first.`,
            )
          }
          claimed.push(id)
        }

        await checkLayout(segments)

        // ONE unit of work: what `reset` clears and the tokens that make the
        // processor fold it again commit together, and a `reset` that throws
        // leaves both as they were.
        const start = globalSequenceToken(startPosition)
        const next = new Map<number, TrackingToken>()
        const uow = newUoW()
        await uow.execute(async () => {
          for (const { id } of segments) {
            // The replay runs up to where the segment HAD GOT TO — not the head
            // of the log: an event it never handled is not a replay, however far
            // behind it was. Reset again mid-replay and it is still the first
            // reset's point. Never run, or reset to where it already is or past
            // it, and nothing is replayed.
            const stored = await tokenStore.get(name, id, uow)
            const reached = stored === undefined ? undefined : reachedBy(stored)
            next.set(id, reached !== undefined && !start.covers(reached) ? replayToken(reached, start) : start)
          }
          await reset?.(uow)
          uow.onPrepareCommit(async () => {
            for (const [id, token] of next) await tokenStore.store(name, id, token, uow, owner)
          })
        })

        known.clear()
        for (const [id, token] of next) known.set(id, token)
        backlogEnd = await eventStore.getHeadPosition().catch(() => undefined)
      } finally {
        for (const id of claimed) await tokenStore.releaseClaim(name, id, owner).catch(() => {})
      }
    },

    async releaseSegment(id: number, forMs = claimIntervalMs * 2) {
      releasedUntil.set(id, Date.now() + forMs)
      const worker = workers.get(id)
      if (worker === undefined) return
      workers.delete(id)
      known.delete(id)
      const drain = worker.stop(true).finally(() => draining.delete(id))
      draining.set(id, drain)
      await drain
    },

    async splitSegment(id: number) {
      if (sequenceOf === undefined) {
        throw new Error(
          `Processor "${name}": a segment can only be split when the processor says which events go together — ` +
            `wrap it in segmented(p, count, sequenceOf).`,
        )
      }
      const segment = (await segmentsNow()).find((s) => s.id === id)
      if (segment === undefined) throw new Error(`Processor "${name}" has no segment ${id}`)
      const [first, second] = splitSegment(segment)
      const how = await holdForOperation(id)
      let token: TrackingToken | undefined
      try {
        await checkLayout([segment])
        const uow = newUoW()
        await uow.execute(async () => {
          token = await tokenStore.get(name, id, uow)
          if (token !== undefined && isMergedToken(token)) {
            throw new Error(`Processor "${name}": segment ${id} is still catching up after a merge; split it once it has`)
          }
          await tokenStore.claimToken(name, second.id, owner, uow)
          uow.onPrepareCommit(async () => {
            const position = token ?? globalSequenceToken(0n)
            await tokenStore.store(name, id, position, uow, owner)
            await tokenStore.store(name, second.id, position, uow, owner)
          })
        })
      } catch (error) {
        if (how === "held") await resume(segment, token ?? known.get(id))
        else await tokenStore.releaseClaim(name, id, owner)
        throw error
      }
      known.delete(id)
      await resume(first, token)
      await resume(second, token)
    },

    async mergeSegment(id: number) {
      const segments = await segmentsNow()
      const segment = segments.find((s) => s.id === id)
      if (segment === undefined) throw new Error(`Processor "${name}" has no segment ${id}`)
      if (segment.mask === 0) throw new Error(`Processor "${name}" has one segment; there is nothing to merge it with`)
      const partnerId = mergeableSegmentId(segment)
      const partner = segments.find((s) => s.id === partnerId && s.mask === segment.mask)
      if (partner === undefined) {
        throw new Error(
          `Processor "${name}": segment ${id} cannot be merged yet — its other half, segment ${partnerId}, ` +
            `has been split further. Merge that first.`,
        )
      }
      const held: Array<[Segment, "held" | "claimed"]> = []
      const tokens = new Map<number, TrackingToken | undefined>()
      try {
        held.push([segment, await holdForOperation(segment.id)])
        held.push([partner, await holdForOperation(partner.id)])
        await checkLayout([segment, partner])
        const keep = Math.min(segment.id, partner.id)
        const drop = Math.max(segment.id, partner.id)
        const merged: Segment = { id: keep, mask: segment.mask >>> 1 }
        let token: TrackingToken | undefined
        const uow = newUoW()
        await uow.execute(async () => {
          for (const s of [segment, partner]) {
            const t = await tokenStore.get(name, s.id, uow)
            tokens.set(s.id, t)
            if (t !== undefined && (isReplayToken(t) || isMergedToken(t))) {
              throw new Error(
                `Processor "${name}": segment ${s.id} is ${isReplayToken(t) ? "replaying" : "still catching up after a merge"}; ` +
                  `merge once it has finished`,
              )
            }
          }
          const zero = globalSequenceToken(0n)
          token = mergedToken(segment.mask, [
            { segment: segment.id, token: tokens.get(segment.id) ?? zero },
            { segment: partner.id, token: tokens.get(partner.id) ?? zero },
          ])
          uow.onPrepareCommit(async () => {
            await tokenStore.store(name, keep, token!, uow, owner)
            await tokenStore.deleteToken(name, drop, uow, owner)
          })
        })
        known.delete(drop)
        known.delete(keep)
        await resume(merged, token)
      } catch (error) {
        for (const [s, how] of held) {
          if (how === "held") await resume(s, tokens.get(s.id) ?? known.get(s.id))
          else await tokenStore.releaseClaim(name, s.id, owner).catch(() => {})
        }
        throw error
      }
    },
  }
}
