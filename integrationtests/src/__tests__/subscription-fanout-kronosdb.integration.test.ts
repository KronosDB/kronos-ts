/**
 * A SUBSCRIPTION QUERY IS HELD BY EVERY INSTANCE THAT HANDLES ITS QUERY.
 *
 * An application runs as several instances, and each of them handles the same
 * queries. An event is projected by ONE of them — whichever owns the
 * processor's segment — and that instance is the one that calls `emitUpdate`.
 * The subscriber's stream is served by whichever instance the server asked for
 * the initial result. Those two are unrelated, so an update has to reach the
 * subscriber whichever instance emits it, and a completion likewise.
 *
 * Each test runs against the real server, with three connections on one bus:
 * two instances that handle the query, and a subscriber that handles nothing.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test"
import { jsonSerializer, localQueryBus, qn, unitOfWork, type QueryMessage, type SubscriptionCapableQueryBus } from "@kronos-ts/core"
import { kronosDbConnection, kronosDbQueryBus, type KronosDbConnectionHandle } from "@kronos-ts/kronosdb"
import { startKronosDb, type KronosDbServer } from "../kronosdb-server.js"

const WAIT_MS = 3_000

async function within<T>(work: Promise<T>, what: string, ms = WAIT_MS): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      work,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`${what} did not arrive within ${ms}ms`)), ms)
      }),
    ])
  } finally {
    clearTimeout(timer)
  }
}

describe("KronosDB subscription queries across handler instances", () => {
  let server: KronosDbServer
  const handles: KronosDbConnectionHandle[] = []

  const connect = async (componentName: string): Promise<KronosDbConnectionHandle> => {
    const handle = await kronosDbConnection({ componentName, host: server.host, port: server.port, serializer: jsonSerializer() })
    handles.push(handle)
    return handle
  }

  /** An instance of the application: it answers `queryName` with its own name. */
  const instance = async (name: string, bus: string, queryName: string): Promise<{ handle: KronosDbConnectionHandle; bus: SubscriptionCapableQueryBus }> => {
    const handle = await connect(name)
    const queryBus = kronosDbQueryBus(localQueryBus(unitOfWork), handle, bus, { timeoutMs: 5_000 })
    queryBus.subscribe(queryName, async () => `initial from ${name}`)
    // The server has acknowledged the handler: from here it is routable.
    await handle.start()
    return { handle, bus: queryBus }
  }

  const subscriber = async (bus: string): Promise<SubscriptionCapableQueryBus> =>
    kronosDbQueryBus(localQueryBus(unitOfWork), await connect("subscriber"), bus, { timeoutMs: 5_000 })

  const message = (name: string, payload: unknown = {}): QueryMessage => ({
    kind: "query",
    identifier: crypto.randomUUID(),
    name: qn("fanout", name),
    payload,
    metadata: {},
  })

  beforeAll(async () => {
    server = await startKronosDb()
  }, 120_000)

  afterAll(async () => {
    await Promise.all(handles.map((handle) => handle.close()))
    await server?.stop()
  })

  it("runs against a server that gives a subscription to every instance", async () => {
    // KronosDB 0.19 or later. An older server does not grant the feature, and
    // every test below fails against it: that is the bug they are here for.
    const probe = await instance("probe", "fanout-probe", "fanout.Probe")
    expect(probe.handle.connection.native.current()?.welcome.sharedSubscriptionQueries).toBe(true)
  })

  it("an update reaches the subscriber whichever instance emits it", async () => {
    const first = await instance("instance-1", "fanout-updates", "fanout.Watch")
    const second = await instance("instance-2", "fanout-updates", "fanout.Watch")
    const asking = await subscriber("fanout-updates")

    const subscription = asking.subscriptionQuery(message("Watch"))
    try {
      expect(await within(subscription.initialResult, "the initial result")).toMatch(/^initial from instance-[12]$/)
      const updates = subscription.updates[Symbol.asyncIterator]()

      for (const [emitter, update] of [[first, "from instance-1"], [second, "from instance-2"], [first, "again from instance-1"]] as const) {
        const next = updates.next()
        await emitter.bus.emitUpdate("fanout.Watch", () => true, update)
        expect((await within(next, `the update "${update}"`)).value).toBe(update)
      }
    } finally {
      subscription.close()
    }
  }, 30_000)

  it("each instance applies its own filter to the subscription's query", async () => {
    const first = await instance("instance-1", "fanout-filter", "fanout.WatchOne")
    const second = await instance("instance-2", "fanout-filter", "fanout.WatchOne")
    const asking = await subscriber("fanout-filter")

    const red = asking.subscriptionQuery(message("WatchOne", { colour: "red" }))
    const blue = asking.subscriptionQuery(message("WatchOne", { colour: "blue" }))
    try {
      await within(Promise.all([red.initialResult, blue.initialResult]), "the initial results")
      const redUpdates = red.updates[Symbol.asyncIterator]()
      const blueUpdates = blue.updates[Symbol.asyncIterator]()
      const colour = (wanted: string) => (payload: unknown) => (payload as { colour: string }).colour === wanted

      const nextRed = redUpdates.next()
      const nextBlue = blueUpdates.next()
      await first.bus.emitUpdate("fanout.WatchOne", colour("blue"), "blue from instance-1")
      await second.bus.emitUpdate("fanout.WatchOne", colour("red"), "red from instance-2")
      expect((await within(nextRed, "the red update")).value).toBe("red from instance-2")
      expect((await within(nextBlue, "the blue update")).value).toBe("blue from instance-1")
    } finally {
      red.close()
      blue.close()
    }
  }, 30_000)

  it("a completion ends the subscription whichever instance completes it", async () => {
    const first = await instance("instance-1", "fanout-complete", "fanout.WatchEnd")
    const second = await instance("instance-2", "fanout-complete", "fanout.WatchEnd")
    const asking = await subscriber("fanout-complete")

    for (const completer of [first, second]) {
      const subscription = asking.subscriptionQuery(message("WatchEnd"))
      try {
        await within(subscription.initialResult, "the initial result")
        const updates = subscription.updates[Symbol.asyncIterator]()
        const end = updates.next()
        await completer.bus.completeSubscription("fanout.WatchEnd")
        expect((await within(end, "the completion")).done).toBe(true)
      } finally {
        subscription.close()
      }
    }
  }, 30_000)

  it("an instance that starts after the subscription opened can emit to it", async () => {
    const first = await instance("instance-1", "fanout-late", "fanout.WatchLate")
    const asking = await subscriber("fanout-late")

    const subscription = asking.subscriptionQuery(message("WatchLate"))
    try {
      expect(await within(subscription.initialResult, "the initial result")).toBe("initial from instance-1")
      const updates = subscription.updates[Symbol.asyncIterator]()

      const late = await instance("instance-2", "fanout-late", "fanout.WatchLate")
      // The server tells a new handler of the open subscriptions right after
      // it acknowledges the handler; emitting until one update arrives is the
      // readiness barrier for that.
      const next = updates.next()
      const deadline = Date.now() + WAIT_MS
      let received: IteratorResult<unknown> | undefined
      while (received === undefined && Date.now() < deadline) {
        await late.bus.emitUpdate("fanout.WatchLate", () => true, "from the late instance")
        received = await Promise.race([next, new Promise<undefined>((r) => setTimeout(() => r(undefined), 50))])
      }
      expect(received?.value).toBe("from the late instance")

      const afterwards = updates.next()
      await first.bus.emitUpdate("fanout.WatchLate", () => true, "from instance-1")
      // Drain whatever the readiness loop emitted more than once.
      let value = (await within(afterwards, "the first instance's update")).value
      while (value === "from the late instance") value = (await within(updates.next(), "the first instance's update")).value
      expect(value).toBe("from instance-1")
    } finally {
      subscription.close()
    }
  }, 30_000)

  it("a subscription outlives an instance, as long as another one handles the query", async () => {
    const first = await instance("instance-1", "fanout-leave", "fanout.WatchLeave")
    const second = await instance("instance-2", "fanout-leave", "fanout.WatchLeave")
    const asking = await subscriber("fanout-leave")

    const subscription = asking.subscriptionQuery(message("WatchLeave"))
    try {
      const initial = await within(subscription.initialResult, "the initial result")
      const updates = subscription.updates[Symbol.asyncIterator]()
      // The instance that answered the initial result is the one that leaves.
      const [leaving, staying] = initial === "initial from instance-1" ? [first, second] : [second, first]
      await leaving.handle.close()

      const next = updates.next()
      await staying.bus.emitUpdate("fanout.WatchLeave", () => true, "from the one that stayed")
      const result = await within(next, "the update after an instance left")
      expect(result.done).toBeFalsy()
      expect(result.value).toBe("from the one that stayed")
    } finally {
      subscription.close()
    }
  }, 30_000)
})
