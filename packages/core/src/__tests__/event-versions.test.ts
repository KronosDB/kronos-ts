// A stored event reaches a fold case or an event handler only when its name AND
// version match the descriptor, the rule `is()` applies. A reader that wants
// both versions names both, one case or handler each.

import { describe, expect, it } from "bun:test"
import { z } from "zod"
import { event, qn, type EventDescriptor, type EventMessage, type TaggedEvent } from "../messaging/messages.js"
import { state } from "../event-sourcing/state.js"
import { eventSourcedRepository } from "../event-sourcing/repository.js"
import { inMemoryEventStore } from "../event-sourcing/in-memory.js"
import { upcast, upcastingEventStore } from "../upcasting/upcasting-event-store.js"
import { eventProcessor, polling } from "../event-processing/processor.js"
import { runEventProcessor } from "../event-processing/running-processor.js"
import { inMemoryTokenStore } from "../event-processing/token-store.js"
import { eventHandler, type EventHandler } from "../event-processing/handler.js"
import { unitOfWork } from "../unit-of-work/unit-of-work.js"
import type { EventStore } from "../event-sourcing/event-store.js"

// The shape stored before the period existed, and the current one, which needs it.
const SaleRecordedV1 = event({
  name: qn("fiscal", "SaleRecorded"),
  version: "1.0",
  payload: z.object({ registerId: z.string(), amount: z.number() }),
  tags: { registerId: (p) => p.registerId },
})
const SaleRecorded = event({
  name: qn("fiscal", "SaleRecorded"),
  version: "2.0",
  payload: z.object({ registerId: z.string(), amount: z.number(), periodId: z.string() }),
  tags: { registerId: (p) => p.registerId },
})
const RegisterOpened = event({
  name: qn("fiscal", "RegisterOpened"),
  payload: z.object({ registerId: z.string() }),
  tags: { registerId: (p) => p.registerId },
})

let seq = 0
function stored(descriptor: EventDescriptor<any>, payload: Record<string, unknown>): TaggedEvent {
  return {
    event: {
      kind: "event",
      identifier: `e-${++seq}`,
      name: descriptor.name,
      version: descriptor.version,
      payload,
      metadata: {},
      timestamp: 1_700_000_000_000,
    },
    tags: [{ key: "registerId", value: String(payload.registerId) }],
  }
}

async function logOf(...events: TaggedEvent[]): Promise<EventStore> {
  const log = inMemoryEventStore()
  await log.append(events)
  return log
}

const history = [
  stored(RegisterOpened, { registerId: "r-1" }),
  stored(SaleRecordedV1, { registerId: "r-1", amount: 10 }),
  stored(SaleRecorded, { registerId: "r-1", amount: 5, periodId: "p-2" }),
]

const id = { registerId: z.string() }
const tags = (i: { registerId: string }) => ({ registerId: i.registerId })

/** Only the current shape: the sales of a period. */
const PeriodSales = state({
  id,
  tags,
  evolve: [
    () => ({ opened: false, periods: [] as string[] }),
    [RegisterOpened, (s) => ({ ...s, opened: true })],
    [SaleRecorded, (s, { payload }) => ({ ...s, periods: [...s.periods, payload.periodId] })],
  ],
})

/** Both shapes, one function, typed on the fields both versions hold. */
type Total = { total: number }
const added = (s: Total, { payload }: EventMessage<{ amount: number }>) => ({ total: s.total + payload.amount })
const AllSales = state({
  id,
  tags,
  evolve: [(): Total => ({ total: 0 }), [SaleRecordedV1, added], [SaleRecorded, added]],
})

describe("a state folds the events its cases name, by name and version", () => {
  it("passes a stored version by when it has no case for it", async () => {
    const { state: loaded } = await eventSourcedRepository(PeriodSales, await logOf(...history)).load({ registerId: "r-1" })

    expect(loaded).toEqual({ opened: true, periods: ["p-2"] })
  })

  it("folds each version through its own case when it names both", async () => {
    const seen: string[] = []
    const Tracing = state({
      id,
      tags,
      evolve: [
        () => 0,
        [SaleRecordedV1, (n, e) => {
          seen.push(`1.0:${e.payload.amount}`)
          return n + e.payload.amount
        }],
        [SaleRecorded, (n, e) => {
          seen.push(`2.0:${e.payload.periodId}`)
          return n + e.payload.amount
        }],
      ],
    })
    const { state: loaded } = await eventSourcedRepository(Tracing, await logOf(...history)).load({ registerId: "r-1" })

    expect(seen).toEqual(["1.0:10", "2.0:p-2"])
    expect(loaded).toBe(15)
  })

  it("shares one function across both cases", async () => {
    const { state: loaded } = await eventSourcedRepository(AllSales, await logOf(...history)).load({ registerId: "r-1" })

    expect(loaded).toEqual({ total: 15 })
  })

  it("hands the current case an event an upcast lifted", async () => {
    const periodAssigned = upcast(SaleRecordedV1, SaleRecorded, (p) => ({ ...p, periodId: "p-1" }))
    const log = upcastingEventStore(await logOf(...history), [periodAssigned])
    const { state: loaded } = await eventSourcedRepository(PeriodSales, log).load({ registerId: "r-1" })

    expect(loaded).toEqual({ opened: true, periods: ["p-1", "p-2"] })
  })

  it("runs the first of two cases for the same name and version", async () => {
    const Twice = state({
      id,
      tags,
      evolve: [() => [] as string[], [SaleRecorded, (s) => [...s, "first"]], [SaleRecorded, (s) => [...s, "second"]]],
    })
    const { state: loaded } = await eventSourcedRepository(Twice, await logOf(...history)).load({ registerId: "r-1" })

    expect(loaded).toEqual(["first"])
  })
})

describe("the query of a state that names several versions of one event", () => {
  it("asks for the name once, so the log hands back every version", () => {
    expect(AllSales.query({ registerId: "r-1" })).toEqual({
      tags: { registerId: "r-1" },
      types: ["fiscal.SaleRecorded"],
    })
  })

  it("asks for the name once under the array override too", () => {
    const Overridden = state({
      id,
      tags: (i) => [{ registerId: i.registerId }],
      evolve: [(): Total => ({ total: 0 }), [SaleRecordedV1, added], [SaleRecorded, added], [RegisterOpened, (s) => s]],
    })

    expect(Overridden.query({ registerId: "r-1" })).toEqual([
      { tags: { registerId: "r-1" }, types: ["fiscal.SaleRecorded", "fiscal.RegisterOpened"] },
    ])
  })

  it("is still checked at boot for every case", () => {
    const Untagged = event({ name: qn("fiscal", "SaleRecorded"), version: "3.0", payload: z.object({ amount: z.number() }) })

    expect(() =>
      state({ id, tags, evolve: [() => 0, [SaleRecorded, (n) => n], [Untagged, (n) => n]] }),
    ).toThrow(/folds "fiscal\.SaleRecorded", but they share no tag key/)
  })
})

// ---------------------------------------------------------------------------

function run(log: EventStore, handlers: ReadonlyArray<EventHandler<any>>) {
  return runEventProcessor({
    processor: polling(eventProcessor("sales", log, inMemoryTokenStore(), unitOfWork), 5),
    handlers: handlers.map((definition) => ({ definition })),
  })
}

async function untilCaughtUp(processor: ReturnType<typeof run>): Promise<void> {
  const deadline = Date.now() + 2000
  while (!processor.status().caughtUp && Date.now() < deadline) await new Promise((r) => setTimeout(r, 5))
  if (!processor.status().caughtUp) throw new Error("timed out waiting for the processor to catch up")
}

describe("a processor hands an event to the handlers that name its version", () => {
  it("does not hand a stored 1.0 to a handler for 2.0", async () => {
    const seen: string[] = []
    const processor = run(await logOf(...history), [
      eventHandler(SaleRecorded, ({ payload }) => void seen.push(payload.periodId)),
    ])
    await processor.start()
    await untilCaughtUp(processor)
    processor.stop()

    expect(seen).toEqual(["p-2"])
  })

  it("hands each version to its own handler when both are named", async () => {
    const seen: string[] = []
    const processor = run(await logOf(...history), [
      eventHandler(SaleRecordedV1, ({ payload, version }) => void seen.push(`${version}:${payload.amount}`)),
      eventHandler(SaleRecorded, ({ payload, version }) => void seen.push(`${version}:${payload.periodId}`)),
    ])
    await processor.start()
    await untilCaughtUp(processor)
    processor.stop()

    expect(seen).toEqual(["1.0:10", "2.0:p-2"])
  })

  it("hands the 2.0 handler an event an upcast lifted", async () => {
    const seen: string[] = []
    const periodAssigned = upcast(SaleRecordedV1, SaleRecorded, (p) => ({ ...p, periodId: "p-1" }))
    const log = upcastingEventStore(await logOf(...history), [periodAssigned])
    const processor = run(log, [eventHandler(SaleRecorded, ({ payload }) => void seen.push(payload.periodId))])
    await processor.start()
    await untilCaughtUp(processor)
    processor.stop()

    expect(seen).toEqual(["p-1", "p-2"])
  })
})
