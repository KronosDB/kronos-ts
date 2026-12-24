import { afterEach, describe, expect, it, jest } from "bun:test"
import { qn, emptyMetadata, type EventMessage } from "../../messaging/messages.js"
import { deadLettering, eventProcessor, polling, retrying, segmented, type RunningProcessor } from "../processor.js"
import { runEventProcessor } from "../running-processor.js"
import type { EventStore } from "../../event-sourcing/event-store.js"
import { inMemoryTokenStore, type TokenStore } from "../token-store.js"
import { unitOfWork } from "../../unit-of-work/unit-of-work.js"
import type { SequencedEvent } from "../source.js"
import type { EventHandler } from "../handler.js"
import type { EventHandlerContext } from "../context.js"
import { deadLetter, inMemoryDeadLetterQueue, type DeadLetter, type SequencedDeadLetterQueue } from "../dead-letter-queue.js"
import { exponentialBackoff, type RetryDelay } from "../dead-letter-retry.js"
import { inSegment, sequenceHash } from "../segment.js"

// ---------------------------------------------------------------------------
// A log that grows, a handler that fails on demand, and a retried processor.
// ---------------------------------------------------------------------------

const Sent = qn("test", "Sent")
const GROUP = "mailer"

type Payload = { account: string; n: number }

function eventOf(payload: Payload, sequence: bigint): EventMessage {
  return {
    kind: "event",
    identifier: `e-${sequence}`,
    name: Sent,
    version: "1.0",
    payload,
    metadata: emptyMetadata(),
    timestamp: 0,
  }
}

function growingLog() {
  const events: SequencedEvent[] = []
  const waiting = new Set<() => void>()
  const store = {
    push(...payloads: Payload[]) {
      for (const payload of payloads) {
        const sequence = BigInt(events.length)
        events.push({ sequence, event: eventOf(payload, sequence) })
      }
      for (const wake of waiting) wake()
    },
    open(condition: { position: bigint }) {
      let cursor = condition.position
      let callback: (() => void) | null = null
      const wake = () => callback?.()
      waiting.add(wake)
      return {
        next() {
          const found = events.find((e) => e.sequence >= cursor)
          if (found) cursor = found.sequence + 1n
          return found
        },
        peek: () => events.find((e) => e.sequence >= cursor),
        hasNextAvailable: () => events.some((e) => e.sequence >= cursor),
        isCompleted: () => false,
        error: () => undefined,
        setCallback(cb: () => void) {
          callback = cb
        },
        close() {
          callback = null
          waiting.delete(wake)
        },
      }
    },
    async getHeadPosition() {
      return BigInt(events.length)
    },
  }
  return store as unknown as EventStore & { push(...payloads: Payload[]): void }
}

const byAccount = (e: EventMessage) => (e.payload as Payload).account

/** What a handler saw, and whether the accounts in `failing` throw. */
function mailer() {
  const failing = new Set<string>()
  const attempts: Array<Payload & { node: string; replay: boolean }> = []
  const sent: number[] = []
  const handler = (node = "n1"): EventHandler<any> => ({
    kind: "event-handler",
    descriptor: { kind: "event", name: Sent, version: "1.0", payload: {} as any },
    handler: ({ payload }: { payload: Payload }, ctx: EventHandlerContext) => {
      attempts.push({ ...payload, node, replay: ctx.isReplay() })
      if (failing.has(payload.account)) throw new Error(`cannot send to ${payload.account}`)
      sent.push(payload.n)
    },
  })
  return { failing, attempts, sent, handler }
}

const running: RunningProcessor[] = []

function start(
  log: EventStore,
  queue: SequencedDeadLetterQueue,
  handler: EventHandler<any>,
  delay: RetryDelay,
  tokenStore: TokenStore = inMemoryTokenStore(),
  segments?: number,
  pollingMs = 10,
) {
  const parked = deadLettering(eventProcessor(GROUP, log, tokenStore, unitOfWork), queue, byAccount)
  const retried = polling(retrying(parked, delay), pollingMs)
  const processor = runEventProcessor({
    processor: segments === undefined ? retried : segmented(retried, segments, byAccount),
    handlers: [{ definition: handler }],
  })
  running.push(processor)
  return processor
}

async function until(condition: () => boolean | Promise<boolean>, what: string, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs
  while (!(await condition())) {
    if (Date.now() > deadline) throw new Error(`timed out waiting until ${what}`)
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

type Backoff = { attempts: number; retryAt: number }
const backoffOf = (letter: DeadLetter | undefined) => letter?.diagnostics["backoff"] as Backoff | undefined

afterEach(async () => {
  jest.useRealTimers()
  await Promise.all(running.splice(0).map((p) => p.stop()))
})

describe("retrying", () => {
  it("retries a parked lane by itself once its delay has passed, in order, and unblocks it", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("A")
    const processor = start(log, queue, mail.handler(), () => 30)

    await processor.start()
    log.push({ account: "A", n: 1 }, { account: "A", n: 2 }, { account: "B", n: 3 })
    await until(() => processor.position >= 3n, "the batch has committed")
    expect(mail.sent).toEqual([3])
    expect(await queue.size(GROUP)).toBe(2)

    // The lane keeps failing, and keeps being retried, until the cause is gone.
    await until(() => mail.attempts.filter((a) => a.n === 1).length >= 3, "the lane was retried twice")
    expect(mail.sent).toEqual([3])
    expect(await queue.size(GROUP)).toBe(2)

    mail.failing.delete("A")
    await until(async () => (await queue.size(GROUP)) === 0, "the lane has drained")
    expect(mail.sent).toEqual([3, 1, 2])

    // The lane is open again: its next event is delivered live.
    log.push({ account: "A", n: 4 })
    await until(() => mail.sent.length === 4, "the next event was delivered")
    expect(mail.sent).toEqual([3, 1, 2, 4])
    expect(await queue.size(GROUP)).toBe(0)
  })

  it("asks the delay with the attempt, the error just thrown and the event, and records its answer", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("A")
    const asked: Array<{ attempts: number; cause: string; account: string }> = []
    const processor = start(log, queue, mail.handler(), (attempts, cause, event) => {
      asked.push({ attempts, cause: cause.message, account: (event.payload as Payload).account })
      return attempts === 1 ? 20 : 60_000
    })

    await processor.start()
    const before = Date.now()
    log.push({ account: "A", n: 1 })
    await until(() => asked.length === 2, "the first retry failed")

    expect(asked).toEqual([
      { attempts: 1, cause: "cannot send to A", account: "A" },
      { attempts: 2, cause: "cannot send to A", account: "A" },
    ])
    const [head] = await queue.deadLetterSequence(GROUP, "A")
    expect(backoffOf(head)!.attempts).toBe(2)
    expect(backoffOf(head)!.retryAt).toBeGreaterThanOrEqual(before + 60_000)
    // What the processor records about the failure itself is still there.
    expect(head!.diagnostics["position"]).toBe(0)
    expect(head!.diagnostics["handlerIndex"]).toBe(0)
  })

  it("leaves a lane alone until it is due, and reprocessDeadLetters replays it at once", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("A")
    const processor = start(log, queue, mail.handler(), () => 60_000)

    await processor.start()
    log.push({ account: "A", n: 1 })
    await until(async () => (await queue.size(GROUP)) === 1, "the event parked")
    await sleep(80)
    expect(mail.attempts.length).toBe(1)

    // Still failing: the replay counts as an attempt and the lane waits again.
    expect(await processor.reprocessDeadLetters()).toBe(true)
    expect(mail.attempts.length).toBe(2)
    expect(backoffOf((await queue.deadLetterSequence(GROUP, "A"))[0])!.attempts).toBe(2)

    mail.failing.delete("A")
    expect(await processor.reprocessDeadLetters((id) => id === "A")).toBe(true)
    expect(mail.sent).toEqual([1])
    expect(await queue.size(GROUP)).toBe(0)
  })

  it("wakes for the earliest lane that is due, and not for the others", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("slow").add("fast")
    const processor = start(log, queue, mail.handler(), (_attempts, _cause, event) =>
      (event.payload as Payload).account === "fast" ? 25 : 60_000,
    )

    await processor.start()
    log.push({ account: "slow", n: 1 }, { account: "fast", n: 2 })
    await until(() => mail.attempts.filter((a) => a.account === "fast").length >= 4, "the fast lane was retried")
    expect(mail.attempts.filter((a) => a.account === "slow").length).toBe(1)
  })

  it("retries an event that was never attempted as soon as it is the head", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("A")
    let fixed = false
    // The second event would wait an hour if it had failed; it never did.
    const processor = start(log, queue, mail.handler(), () => (fixed ? 3_600_000 : 20))

    await processor.start()
    log.push({ account: "A", n: 1 }, { account: "A", n: 2 })
    await until(async () => (await queue.size(GROUP)) === 2, "both events parked")
    expect(backoffOf((await queue.deadLetterSequence(GROUP, "A"))[1])).toBeUndefined()

    fixed = true
    mail.failing.delete("A")
    await until(async () => (await queue.size(GROUP)) === 0, "the lane has drained")
    expect(mail.sent).toEqual([1, 2])
  })

  it("retries an event that parks behind a letter while that letter is being replayed", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    let failing = true
    let release: (() => void) | undefined
    let replaying: (() => void) | undefined
    const inReplay = new Promise<void>((resolve) => (replaying = resolve))
    const sent: number[] = []
    const handler: EventHandler<any> = {
      kind: "event-handler",
      descriptor: { kind: "event", name: Sent, version: "1.0", payload: {} as any },
      handler: async ({ payload }: { payload: Payload }) => {
        if (payload.n === 1 && failing) throw new Error("down")
        if (payload.n === 1) {
          // The replay of the first event holds here while the second arrives.
          replaying!()
          await new Promise<void>((resolve) => (release = resolve))
        }
        sent.push(payload.n)
      },
    }
    const processor = start(log, queue, handler, () => 20)

    await processor.start()
    log.push({ account: "A", n: 1 })
    await until(async () => (await queue.size(GROUP)) === 1, "the first event parked")
    failing = false
    await inReplay

    // The lane still holds the first letter, so the second parks behind it,
    // after the replay has already read the lane.
    log.push({ account: "A", n: 2 })
    await until(async () => (await queue.size(GROUP)) === 2, "the second event parked")
    release!()

    await until(async () => (await queue.size(GROUP)) === 0, "the lane has drained")
    expect(sent).toEqual([1, 2])
  })

  it("retries a delay of zero once a polling interval, not in a loop", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("A")
    const processor = start(log, queue, mail.handler(), () => 0, inMemoryTokenStore(), undefined, 40)

    await processor.start()
    log.push({ account: "A", n: 1 })
    await sleep(300)

    // 300ms at one retry per 40ms: a handful, where a loop would be thousands.
    expect(mail.attempts.length).toBeGreaterThanOrEqual(3)
    expect(mail.attempts.length).toBeLessThanOrEqual(9)
  })

  it("replays a letter parked before the processor was retried when it starts", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    // Parked by an earlier deployment: no retry state on it.
    await queue.enqueue(GROUP, deadLetter(eventOf({ account: "A", n: 7 }, 0n), new Error("then"), "A", { position: 0 }))
    const processor = start(log, queue, mail.handler(), () => 3_600_000)

    await processor.start()
    await until(async () => (await queue.size(GROUP)) === 0, "the old letter was replayed")
    expect(mail.sent).toEqual([7])
  })

  it("fails the batch when the delay is not a number of milliseconds", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("A")
    const errors = jest.spyOn(console, "error").mockImplementation(() => {})
    try {
      const processor = start(log, queue, mail.handler(), () => Number.NaN)

      await processor.start()
      log.push({ account: "A", n: 1 })
      await until(() => processor.status().error !== undefined, "the batch failed")

      expect(processor.status().error!.message).toContain("a delay is a number of milliseconds")
      expect(processor.position).toBe(0n)
      expect(await queue.size(GROUP)).toBe(0)
      await processor.stop()
    } finally {
      errors.mockRestore()
    }
  })

  it("leaves a lane whose retry throws alone for a minute, and goes on with the others", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("A").add("B")
    const errors = jest.spyOn(console, "error").mockImplementation(() => {})
    try {
      // A's second answer is not a delay: its retry throws instead of failing.
      const processor = start(log, queue, mail.handler(), (attempts, _cause, event) =>
        (event.payload as Payload).account === "A" && attempts > 1 ? Number.POSITIVE_INFINITY : 20,
      )

      await processor.start()
      log.push({ account: "A", n: 1 }, { account: "B", n: 2 })
      await until(() => mail.attempts.filter((a) => a.account === "B").length >= 4, "B was retried three times")

      // A was retried once and is then left alone for a minute, however often
      // the processor wakes for B.
      expect(mail.attempts.filter((a) => a.account === "A").length).toBe(2)
      expect(backoffOf((await queue.deadLetterSequence(GROUP, "A"))[0])!.attempts).toBe(1)
      await processor.stop()
    } finally {
      errors.mockRestore()
    }
  })

  it("stops retrying when the processor stops, and starts again with it", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    mail.failing.add("A")
    const processor = start(log, queue, mail.handler(), () => 20)

    await processor.start()
    log.push({ account: "A", n: 1 })
    await until(() => mail.attempts.length >= 2, "the lane was retried")
    await processor.stop()

    const stoppedAt = mail.attempts.length
    await sleep(100)
    expect(mail.attempts.length).toBe(stoppedAt)

    mail.failing.delete("A")
    await processor.start()
    await until(async () => (await queue.size(GROUP)) === 0, "the lane has drained")
    expect(mail.sent).toEqual([1])
  })

  it("ends a lane's retry with the letter it is on when the processor stops", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    let failing = true
    let release: (() => void) | undefined
    let replaying: (() => void) | undefined
    const inReplay = new Promise<void>((resolve) => (replaying = resolve))
    const sent: number[] = []
    const handler: EventHandler<any> = {
      kind: "event-handler",
      descriptor: { kind: "event", name: Sent, version: "1.0", payload: {} as any },
      handler: async ({ payload }: { payload: Payload }) => {
        if (failing) throw new Error("down")
        if (payload.n === 1) {
          replaying!()
          await new Promise<void>((resolve) => (release = resolve))
        }
        sent.push(payload.n)
      },
    }
    const processor = start(log, queue, handler, () => 20)

    await processor.start()
    log.push({ account: "A", n: 1 }, { account: "A", n: 2 }, { account: "A", n: 3 })
    await until(async () => (await queue.size(GROUP)) === 3, "the lane parked")
    failing = false
    await inReplay

    // Stopped in the middle of the first letter: that one finishes, the stop
    // waits for it, and the rest of the lane stays parked, in order.
    const stopped = processor.stop()
    release!()
    await stopped
    expect(sent).toEqual([1])
    expect((await queue.deadLetterSequence(GROUP, "A")).map((l) => (l.message.payload as Payload).n)).toEqual([2, 3])

    await processor.start()
    await until(async () => (await queue.size(GROUP)) === 0, "the lane has drained")
    expect(sent).toEqual([1, 2, 3])
  })

  it("looks again within a minute at a lane another replayer held", async () => {
    jest.useFakeTimers()
    const log = growingLog()
    const inner = inMemoryDeadLetterQueue()
    // While held, the lane is another replayer's: `process` does not offer it.
    let held = true
    const queue: SequencedDeadLetterQueue = {
      ...inner,
      process: (group, filter, task, uow) => (held ? Promise.resolve(false) : inner.process(group, filter, task, uow)),
    }
    const mail = mailer()
    await inner.enqueue(GROUP, deadLetter(eventOf({ account: "A", n: 1 }, 0n), new Error("then"), "A", { position: 0 }))
    const processor = start(log, queue, mail.handler(), () => 3_600_000)

    const flush = async () => {
      for (let i = 0; i < 20; i++) await Promise.resolve()
    }
    await processor.start()
    jest.advanceTimersByTime(1)
    await flush()
    expect(mail.sent).toEqual([])

    held = false
    jest.advanceTimersByTime(59_000)
    await flush()
    expect(mail.sent).toEqual([])

    jest.advanceTimersByTime(1_100)
    await flush()
    expect(mail.sent).toEqual([1])
  })

  it("retries only the lanes of the segments a node holds", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const tokenStore = inMemoryTokenStore(200)
    const mail = mailer()
    // One account in each of the two segments.
    const inFirst = ["a", "b", "c", "d", "e", "f"].find((id) => inSegment({ id: 0, mask: 1 }, sequenceHash(id)))!
    const inSecond = ["a", "b", "c", "d", "e", "f"].find((id) => inSegment({ id: 1, mask: 1 }, sequenceHash(id)))!
    mail.failing.add(inFirst).add(inSecond)

    const first = start(log, queue, mail.handler("n1"), () => 20, tokenStore, 2)
    const second = start(log, queue, mail.handler("n2"), () => 20, tokenStore, 2)

    // The first node to start holds both segments; the second holds none.
    await first.start()
    await second.start()
    log.push({ account: inFirst, n: 1 }, { account: inSecond, n: 2 })
    await until(() => mail.attempts.filter((a) => a.account === inSecond).length >= 3, "both lanes were retried")
    expect(mail.attempts.every((a) => a.node === "n1")).toBe(true)

    // Hand the second segment over: its lane is now the second node's to retry.
    await first.releaseSegment(1, 60_000)
    await until(() => second.segments().length === 1, "the second node claimed the segment")
    const handedOver = mail.attempts.length
    await until(
      () => mail.attempts.slice(handedOver).filter((a) => a.account === inSecond).length >= 3,
      "the second node retried its lane",
    )
    const after = mail.attempts.slice(handedOver)
    expect(after.filter((a) => a.account === inSecond).every((a) => a.node === "n2")).toBe(true)
    expect(after.filter((a) => a.account === inFirst).every((a) => a.node === "n1")).toBe(true)
  })

  it("throws for a processor without a dead-letter queue", () => {
    const plain = eventProcessor(GROUP, growingLog(), inMemoryTokenStore(), unitOfWork)
    expect(() => retrying(plain as any, () => 1_000)).toThrow("nothing to retry without a dead-letter queue")
  })
})

describe("a letter remembers whether its event was a replay of the log", () => {
  it("tells the handlers so when the letter is replayed", async () => {
    const log = growingLog()
    const queue = inMemoryDeadLetterQueue()
    const mail = mailer()
    const processor = start(log, queue, mail.handler(), () => 3_600_000)

    await processor.start()
    log.push({ account: "history", n: 1 })
    await until(() => mail.sent.length === 1, "the event was handled")

    // Reset: the event is delivered again as history, and fails this time.
    await processor.stop()
    await processor.resetTokens(0n)
    mail.failing.add("history").add("live")
    await processor.start()
    await until(async () => (await queue.sequenceIdentifiers(GROUP)).includes("history"), "the replayed event parked")
    expect((await queue.deadLetterSequence(GROUP, "history"))[0]!.diagnostics["replay"]).toBe(true)

    // An event the processor never handled is not a replay, whenever it fails.
    log.push({ account: "live", n: 2 })
    await until(async () => (await queue.sequenceIdentifiers(GROUP)).includes("live"), "the new event parked")
    expect((await queue.deadLetterSequence(GROUP, "live"))[0]!.diagnostics["replay"]).toBeUndefined()

    mail.failing.clear()
    mail.attempts.length = 0
    expect(await processor.reprocessDeadLetters((id) => id === "history")).toBe(true)
    expect(await processor.reprocessDeadLetters((id) => id === "live")).toBe(true)
    expect(mail.attempts.map((a) => [a.account, a.replay])).toEqual([
      ["history", true],
      ["live", false],
    ])
  })
})

describe("exponentialBackoff", () => {
  const cause = new Error("down")
  const event = eventOf({ account: "A", n: 1 }, 0n)
  /** The delay at a given point of its spread. */
  const at = (random: number, delay: RetryDelay, attempts: number) => {
    const real = Math.random
    Math.random = () => random
    try {
      return delay(attempts, cause, event)
    } finally {
      Math.random = real
    }
  }

  it("doubles from the first delay", () => {
    const delay = exponentialBackoff(1_000, 3_600_000)
    // Math.random() = 0.5 is the centre of the spread: exactly the base delay.
    expect(at(0.5, delay, 1)).toBe(1_000)
    expect(at(0.5, delay, 2)).toBe(2_000)
    expect(at(0.5, delay, 3)).toBe(4_000)
  })

  it("caps the delay before the spread", () => {
    const delay = exponentialBackoff(1_000, 5_000)
    expect(at(0.5, delay, 3)).toBe(4_000)
    expect(at(0.5, delay, 4)).toBe(5_000)
    expect(at(0.5, delay, 50)).toBe(5_000)
    // Far past where doubling overflows a double: still the cap.
    expect(at(0.5, delay, 5_000)).toBe(5_000)
  })

  it("spreads each delay by 25% either side", () => {
    const delay = exponentialBackoff(1_000, 5_000)
    expect(at(0, delay, 1)).toBe(750)
    expect(at(0.999999, delay, 1)).toBeCloseTo(1_250, 1)
    expect(at(0, delay, 10)).toBe(3_750)
    expect(at(0.999999, delay, 10)).toBeCloseTo(6_250, 1)

    for (let i = 0; i < 200; i++) {
      const ms = delay(2, cause, event)
      expect(ms).toBeGreaterThanOrEqual(1_500)
      expect(ms).toBeLessThanOrEqual(2_500)
    }
  })

  it("refuses a first delay or a cap that is not one", () => {
    expect(() => exponentialBackoff(0, 1_000)).toThrow("exponentialBackoff")
    expect(() => exponentialBackoff(Number.NaN, 1_000)).toThrow("exponentialBackoff")
    expect(() => exponentialBackoff(1_000, 500)).toThrow("exponentialBackoff")
    expect(() => exponentialBackoff(1_000, Number.POSITIVE_INFINITY)).toThrow("exponentialBackoff")
  })
})
