/**
 * `retrying` against a live postgres: a parked lane is replayed by the
 * processor itself, its retry state lives on the letter's row, and with two
 * nodes the one holding a lane's segment is the one that retries it.
 */
import { describe, it, expect, beforeAll, afterAll, beforeEach } from "bun:test"
import {
  correlation,
  deadLettering,
  emptyMetadata,
  eventHandler,
  eventProcessor,
  generateIdentifier,
  interceptingCommandBus,
  interceptingQueryBus,
  kronos,
  localCommandBus,
  localQueryBus,
  polling,
  qn,
  retrying,
  segmented,
  unitOfWork,
  type App,
  type EventDescriptor,
  type EventMessage,
  type RetryDelay,
  type RunningProcessor,
  type TaggedEvent,
  type TokenStore,
} from "@kronos-ts/core"
import { postgresPool, type PostgresResource } from "../postgres-pool.js"
import { postgresDeadLetterQueue } from "../postgres-dead-letter-queue.js"
import { postgresEventStore } from "../postgres-event-store.js"
import { postgresTokenStore } from "../postgres-token-store.js"
import { postgresTransaction, postgresUnitOfWork } from "../postgres-transaction.js"
import { startPostgresContainer, type RunningPostgres } from "./testcontainers-setup.js"

// The payload is not validated on this path, so no schema library is needed.
const Sent = { kind: "event", name: qn("retrying", "Sent"), version: "1.0", payload: {} } as unknown as EventDescriptor<any>
type Payload = { account: string; n: number }
const GROUP = "retry-mailer"

let pg: RunningPostgres
let pool: PostgresResource

beforeAll(async () => {
  pg = await startPostgresContainer()
  pool = postgresPool(pg.connectionString)
  await pool.start()
  await pool.query(`CREATE TABLE retry_sent (account text, n integer, node text, PRIMARY KEY (account, n))`)
}, 60_000)

afterAll(async () => {
  await pool.close()
  await pg.stop()
}, 30_000)

beforeEach(async () => {
  await pool.query(`TRUNCATE retry_sent, ${pool.tables.tokens}, ${pool.tables.events}, ${pool.tables.deadLetters}`)
})

function sent(account: string, n: number): TaggedEvent {
  return {
    event: {
      kind: "event",
      identifier: generateIdentifier(),
      name: Sent.name,
      version: "1.0",
      payload: { account, n },
      metadata: emptyMetadata(),
      timestamp: Date.now(),
    },
    tags: [{ key: "account", value: account }],
  }
}

const byAccount = (e: EventMessage) => (e.payload as Payload).account

/** Every handler call, and by which node. */
type Attempt = Payload & { node: string }

/** One node: the handler writes a row per event it gets through, after `handle`, which may throw. */
function boot(
  node: string,
  tokenStore: TokenStore,
  delay: RetryDelay,
  handle: (payload: Payload, node: string) => Promise<void> | void,
  segments?: number,
): { app: App; processor: RunningProcessor } {
  const eventStore = postgresEventStore(pool)
  const uow = postgresUnitOfWork(unitOfWork, pool)
  const onSent = eventHandler(Sent, async ({ payload }: { payload: Payload }, ctx) => {
    await handle(payload, node)
    const tx = await postgresTransaction(ctx.unitOfWork)
    await tx.query(`INSERT INTO retry_sent (account, n, node) VALUES ($1, $2, $3)`, [payload.account, payload.n, node])
  })
  const retried = polling(
    retrying(deadLettering(eventProcessor(GROUP, eventStore, tokenStore, uow), postgresDeadLetterQueue(pool), byAccount), delay),
    20,
  )
  const app = kronos({
    eventHandlers: [
      {
        ...onSent,
        eventStore,
        commandBus: interceptingCommandBus(localCommandBus(uow), correlation),
        queryBus: interceptingQueryBus(localQueryBus(unitOfWork), correlation),
        processor: segments === undefined ? retried : segmented(retried, segments, byAccount),
      },
    ],
  })
  return { app, processor: app.processors.get(GROUP)! }
}

async function rows(): Promise<Array<{ account: string; n: number; node: string }>> {
  return pool.query(`SELECT account, n, node FROM retry_sent ORDER BY account, n`)
}

async function letters(): Promise<Array<{ account: string; diagnostics: Record<string, unknown> }>> {
  const stored = await pool.query<{ sequence_identifier: string; diagnostics: string }>(
    `SELECT sequence_identifier, diagnostics FROM ${pool.tables.deadLetters}
      WHERE processing_group = $1 ORDER BY sequence_identifier, sequence_index`,
    [GROUP],
  )
  return stored.map((row) => ({ account: row.sequence_identifier, diagnostics: JSON.parse(row.diagnostics) }))
}

async function until(done: () => Promise<boolean> | boolean, what: string, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await done()) return
    await new Promise((r) => setTimeout(r, 20))
  }
  throw new Error(`timed out waiting for ${what}`)
}

describe("retrying on postgres", () => {
  it("retries a parked lane by itself, keeps its state on the letter, and drains it in order once it can", async () => {
    const tokens = postgresTokenStore(pool)
    const attempts: Attempt[] = []
    let down = true
    const node = boot("a", tokens, (failures) => (failures < 3 ? 50 : 3_600_000), (payload, name) => {
      attempts.push({ ...payload, node: name })
      if (payload.account === "acc-A" && down) throw new TypeError("mail is down")
    })
    try {
      const before = Date.now()
      await postgresEventStore(pool).append([sent("acc-A", 1), sent("acc-A", 2), sent("acc-B", 3)])

      // Two retries at 50ms, and the third failure waits an hour.
      await until(() => attempts.filter((a) => a.n === 1).length === 3, "the lane to be retried twice")
      await until(
        async () => ((await letters())[0]?.diagnostics["backoff"] as { attempts?: number } | undefined)?.attempts === 3,
        "the third failure to be recorded",
      )
      const [head, behind] = await letters()
      const state = head!.diagnostics["backoff"] as { attempts: number; retryAt: number }
      expect(state.retryAt).toBeGreaterThanOrEqual(before + 3_600_000)
      // The event behind it was never attempted, so it records nothing.
      expect(behind!.diagnostics["backoff"]).toBeUndefined()
      expect(behind!.diagnostics["blocked"]).toBe(true)
      // The other lane went on.
      expect(await rows()).toEqual([{ account: "acc-B", n: 3, node: "a" }])

      // Not due for an hour: nothing more happens on its own.
      await new Promise((r) => setTimeout(r, 300))
      expect(attempts.filter((a) => a.n === 1).length).toBe(3)

      // An operator's replay does not wait for the schedule.
      down = false
      expect(await node.processor.reprocessDeadLetters((id) => id === "acc-A")).toBe(true)
      expect(await rows()).toEqual([
        { account: "acc-A", n: 1, node: "a" },
        { account: "acc-A", n: 2, node: "a" },
        { account: "acc-B", n: 3, node: "a" },
      ])
      expect(await letters()).toEqual([])
    } finally {
      await node.app.stop()
    }
  }, 30_000)

  it("retries an event that parked behind a letter while that letter was being replayed", async () => {
    const tokens = postgresTokenStore(pool)
    let down = true
    let entered!: () => void
    let release!: () => void
    const inReplay = new Promise<void>((resolve) => (entered = resolve))
    const gate = new Promise<void>((resolve) => (release = resolve))
    const node = boot("a", tokens, () => 50, async (payload) => {
      if (payload.n !== 1) return
      if (down) throw new Error("mail is down")
      // The replay of the first event holds here, its eviction not yet
      // committed, while the second event is delivered.
      entered()
      await gate
    })
    try {
      await postgresEventStore(pool).append([sent("acc-A", 1)])
      await until(async () => (await letters()).length === 1, "the first event to park")
      down = false
      await inReplay

      await postgresEventStore(pool).append([sent("acc-A", 2)])
      await until(async () => (await letters()).length === 2, "the second event to park behind it")
      release()

      // The replay had read the lane before the second letter was in it. It
      // is replayed all the same, without anyone asking.
      await until(async () => (await letters()).length === 0, "the lane to drain")
      expect(await rows()).toEqual([
        { account: "acc-A", n: 1, node: "a" },
        { account: "acc-A", n: 2, node: "a" },
      ])
    } finally {
      release()
      await node.app.stop()
    }
  }, 30_000)

  it("has each lane retried by the node that holds its segment", async () => {
    const tokens = postgresTokenStore(pool, { claimTimeoutMs: 800 })
    const attempts: Attempt[] = []
    const fail = (payload: Payload, name: string) => {
      attempts.push({ ...payload, node: name })
      throw new Error("mail is down")
    }
    const accounts = Array.from({ length: 8 }, (_, i) => `acc-${i}`)
    const a = boot("a", tokens, () => 60, fail, 2)
    const b = boot("b", tokens, () => 60, fail, 2)
    try {
      await until(
        () => a.processor.segments().length === 1 && b.processor.segments().length === 1,
        "one segment per node",
      )
      await postgresEventStore(pool).append(accounts.map((account) => sent(account, 1)))
      await until(async () => (await letters()).length === accounts.length, "every account to park")

      // From here on every handler call is a retry.
      await new Promise((r) => setTimeout(r, 100))
      attempts.length = 0
      await until(
        () => accounts.every((account) => attempts.filter((x) => x.account === account).length >= 3),
        "every lane to be retried three times",
      )

      const retriedBy = (account: string) => new Set(attempts.filter((x) => x.account === account).map((x) => x.node))
      for (const account of accounts) expect([account, retriedBy(account).size]).toEqual([account, 1])
      // And both nodes had lanes to retry: the accounts are spread over both segments.
      expect(new Set(accounts.flatMap((account) => [...retriedBy(account)]))).toEqual(new Set(["a", "b"]))
    } finally {
      await Promise.all([a.app.stop(), b.app.stop()])
    }
  }, 40_000)
})
