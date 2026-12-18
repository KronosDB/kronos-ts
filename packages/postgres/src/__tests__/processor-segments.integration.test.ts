/**
 * Segments against a live postgres, with two apps in one process standing in
 * for two nodes: segments move between them on release, and a node that lost
 * its claim has its whole batch — projection rows and token — rolled back.
 */
import { describe, it, expect, beforeAll, afterAll, beforeEach } from "bun:test"
import {
  concurrent,
  correlation,
  emptyMetadata,
  eventHandler,
  eventProcessor,
  generateIdentifier,
  interceptingCommandBus,
  interceptingQueryBus,
  kronos,
  localCommandBus,
  localQueryBus,
  qn,
  segmented,
  unitOfWork,
  type App,
  type EventDescriptor,
  type EventMessage,
  type RunningProcessor,
  type TaggedEvent,
  type TokenStore,
} from "@kronos-ts/core"
import { postgresPool, type PostgresResource } from "../postgres-pool.js"
import { postgresEventStore } from "../postgres-event-store.js"
import { postgresTokenStore } from "../postgres-token-store.js"
import { postgresTransaction, postgresUnitOfWork } from "../postgres-transaction.js"
import { startPostgresContainer, type RunningPostgres } from "./testcontainers-setup.js"

// The payload is not validated on this path, so no schema library is needed.
const Counted = { kind: "event", name: qn("segments", "Counted"), version: "1.0", payload: {} } as unknown as EventDescriptor<any>
type Payload = { account: string; n: number }

let pg: RunningPostgres
let pool: PostgresResource

beforeAll(async () => {
  pg = await startPostgresContainer()
  pool = postgresPool(pg.connectionString)
  await pool.start()
  await pool.query(`CREATE TABLE seg_counted (account text, n integer, node text, PRIMARY KEY (account, n))`)
}, 60_000)

afterAll(async () => {
  await pool.close()
  await pg.stop()
}, 30_000)

beforeEach(async () => {
  await pool.query(`TRUNCATE seg_counted, ${pool.tables.tokens}, ${pool.tables.events}`)
})

function counted(account: string, n: number): TaggedEvent {
  return {
    event: {
      kind: "event",
      identifier: generateIdentifier(),
      name: Counted.name,
      version: "1.0",
      payload: { account, n },
      metadata: emptyMetadata(),
      timestamp: Date.now(),
    },
    tags: [{ key: "account", value: account }],
  }
}

const byAccount = (e: EventMessage) => (e.payload as Payload).account

/** One node: the projection inserts each event once — a second insert would fail its batch. */
function boot(node: string, tokenStore: TokenStore, segments: number, beforeWrite?: () => Promise<void>): { app: App; processor: RunningProcessor } {
  const eventStore = postgresEventStore(pool)
  const uow = postgresUnitOfWork(unitOfWork, pool)
  const onCounted = eventHandler(Counted, async ({ payload }: { payload: Payload }, ctx) => {
    await beforeWrite?.()
    const tx = await postgresTransaction(ctx.unitOfWork)
    await tx.query(`INSERT INTO seg_counted (account, n, node) VALUES ($1, $2, $3)`, [payload.account, payload.n, node])
  })
  const processor = segmented(
    concurrent(eventProcessor("seg-counted", eventStore, tokenStore, uow), byAccount),
    segments,
    byAccount,
  )
  const app = kronos({
    eventHandlers: [
      {
        ...onCounted,
        eventStore,
        commandBus: interceptingCommandBus(localCommandBus(uow), correlation),
        queryBus: interceptingQueryBus(localQueryBus(unitOfWork), correlation),
        processor,
      },
    ],
  })
  return { app, processor: app.processors.get("seg-counted")! }
}

async function rows(): Promise<Array<{ account: string; n: number; node: string }>> {
  return pool.query(`SELECT account, n, node FROM seg_counted ORDER BY account, n`)
}

async function until(done: () => Promise<boolean> | boolean, what: string, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await done()) return
    await new Promise((r) => setTimeout(r, 20))
  }
  throw new Error(`timed out waiting for ${what}`)
}

async function append(accounts: number, from: number, to: number) {
  const events: TaggedEvent[] = []
  for (let n = from; n < to; n++) for (let a = 0; a < accounts; a++) events.push(counted(`acc-${a}`, n))
  await postgresEventStore(pool).append(events)
}

describe("segments on postgres", () => {
  it("renews a long batch even while draining for shutdown", async () => {
    const tokens = postgresTokenStore(pool, { claimTimeoutMs: 400 })
    let release!: () => void
    const gate = new Promise<void>(resolve => { release = resolve })
    let started = false
    const a = boot("a", tokens, 1, async () => { started = true; await gate })
    try {
      await append(1, 0, 1)
      await until(() => started, "handler to start")
      const stopping = a.processor.stop()
      await new Promise(resolve => setTimeout(resolve, 850))
      expect(await tokens.fetchAvailableSegments("seg-counted")).toEqual([])
      release()
      await stopping
      expect(await tokens.fetchAvailableSegments("seg-counted")).toEqual([0])
      expect(await rows()).toHaveLength(1)
    } finally {
      release()
      await a.app.stop()
    }
  }, 20_000)

  it("takes over abandoned segments and expires the absent member", async () => {
    const tokens = postgresTokenStore(pool, { claimTimeoutMs: 400 })
    await tokens.initializeSegments("seg-counted", 4)
    await tokens.coordination!.quota("seg-counted", "gone", 4)
    await tokens.claimToken("seg-counted", 0, "gone")
    await tokens.claimToken("seg-counted", 1, "gone")
    const node = boot("live", tokens, 4)
    try {
      await until(() => node.processor.segments().length === 4, "expired claims and membership")
      await append(10, 0, 3)
      await until(async () => (await rows()).length === 30, "takeover")
    } finally {
      await node.app.stop()
    }
  }, 20_000)

  it("splits, hands off, merges and restarts without restoring the initial layout", async () => {
    const tokens = postgresTokenStore(pool, { claimTimeoutMs: 800 })
    const a = boot("a", tokens, 1)
    const nodes = [a]
    try {
      await until(() => a.processor.segments().length === 1, "initial claim")
      await append(12, 0, 2)
      await until(async () => (await rows()).length === 24, "initial projection")
      await a.processor.splitSegment(0)
      const b = boot("b", tokens, 1)
      nodes.push(b)
      await until(() => nodes.every(n => n.processor.segments().length === 1), "one half per node")
      await append(12, 2, 4)
      await until(async () => (await rows()).length === 48, "split projection")
      await b.app.stop()
      nodes.pop()
      await until(() => a.processor.segments().length === 2, "both halves on a")
      await a.processor.mergeSegment(0)
      await a.app.stop()
      nodes.pop()
      const c = boot("c", tokens, 8)
      nodes.push(c)
      await until(() => c.processor.segments().length === 1, "persisted merged layout")
      await append(12, 4, 6)
      await until(async () => (await rows()).length === 72, "merged projection")
      expect(await tokens.fetchSegments("seg-counted")).toEqual([0])
    } finally {
      await Promise.all(nodes.map(n => n.app.stop()))
    }
  }, 60_000)

  it("weights capacity across a join and redistributes on departure", async () => {
    const start = (id: string, capacity: number) =>
      boot(id, postgresTokenStore(pool, { claimTimeoutMs: 800, capacity }), 16)
    const nodes = [start("small", 1), start("medium", 2)]
    const distribution = () => nodes.map(n => n.processor.segments().length).join()
    try {
      await until(() => distribution() === "5,11", "weighted rounding")
      await append(12, 0, 3)
      nodes.push(start("large", 5))
      await until(() => distribution() === "2,4,10", "weighted join")
      expect(new Set(nodes.flatMap(n => n.processor.segments().map(s => s.segment))).size).toBe(16)
      await append(12, 3, 6)
      await until(async () => (await rows()).length === 72, "all events while balanced")
      await nodes.pop()!.app.stop()
      await until(() => distribution() === "5,11", "weighted departure")
      await append(12, 6, 9)
      await until(async () => (await rows()).length === 108, "all events after departure")
    } finally {
      await Promise.all(nodes.map(n => n.app.stop()))
    }
  }, 30_000)

  it("balances concurrent starts, a late join and a graceful exit", async () => {
    const tokens = postgresTokenStore(pool, { claimTimeoutMs: 600 })
    const a = boot("a", tokens, 8)
    const b = boot("b", tokens, 8)
    const nodes = [a, b]
    try {
      await until(() => nodes.every(n => n.processor.segments().length === 4), "4/4")
      await append(20, 0, 5)
      const c = boot("c", tokens, 8)
      nodes.push(c)
      await until(() => nodes.map(n => n.processor.segments().length).sort().join() === "2,3,3", "3/3/2")
      expect(new Set(nodes.flatMap(n => n.processor.segments().map(s => s.segment))).size).toBe(8)
      await c.app.stop()
      nodes.pop()
      await until(() => nodes.every(n => n.processor.segments().length === 4), "4/4 after exit")
      await append(20, 5, 10)
      await until(async () => (await rows()).length === 200, "all events")
    } finally {
      await Promise.all(nodes.map(n => n.app.stop()))
    }
  }, 60_000)

  it("move to another node on release, with every event handled once", async () => {
    const tokens = postgresTokenStore(pool, { balancing: false })
    const a = boot("a", tokens, 4)
    await until(() => a.processor.segments().length === 4, "a to claim all four")
    const b = boot("b", tokens, 4)
    await append(20, 0, 5)
    await until(async () => (await rows()).length === 100, "the first rounds")

    await a.processor.releaseSegment(1, 60_000)
    await a.processor.releaseSegment(3, 60_000)
    // b claims on its next round, at most a claim interval away.
    await until(() => b.processor.segments().length === 2, "b to claim the released segments", 10_000)
    await append(20, 5, 10)
    await until(async () => (await rows()).length === 200, "every event")
    await Promise.all([a.app.stop(), b.app.stop()])

    const all = await rows()
    expect(all).toHaveLength(200)
    expect(new Set(all.filter((r) => r.n >= 5).map((r) => r.node))).toEqual(new Set(["a", "b"]))
    expect(b.processor.segments()).toEqual([])
  }, 60_000)

  it("roll back a batch whose node lost the claim — rows and token together", async () => {
    // Claims lapse after 300 ms. Node a stands in for a node that stalled: it is
    // told the timeout is 10 s, so it renews only every 5 s and b can take over
    // in between. The store still expires claims by its own 300 ms.
    const tokens = postgresTokenStore(pool, { claimTimeoutMs: 300 })
    const a = boot("a", { ...tokens, claimTimeoutMs: 10_000 }, 1)
    await until(() => a.processor.segments().length === 1, "a to claim the segment")
    await append(1, 0, 1)
    await until(async () => (await rows()).length === 1, "a's first event")

    await new Promise((r) => setTimeout(r, 400))
    const b = boot("b", tokens, 1)
    await until(() => b.processor.segments().length === 1, "b to take the lapsed claim")
    await append(1, 1, 2)
    await until(async () => (await rows()).length === 2, "the second event")
    await until(() => a.processor.segments().length === 0, "a to let go")
    await Promise.all([a.app.stop(), b.app.stop()])

    const all = await rows()
    expect(all).toEqual([
      { account: "acc-0", n: 0, node: "a" },
      { account: "acc-0", n: 1, node: "b" },
    ])
  }, 60_000)
})
