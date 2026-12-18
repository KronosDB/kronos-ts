import type { Channel, ConfirmChannel, ConsumeMessage } from "amqplib"
import { UnavailableError, type SerializedError } from "@kronos-ts/core"
import type { AmqpChannelSource } from "./connection.js"
import type { RabbitMqResolvedConfig } from "./rabbitmq.js"

/**
 * A subscription known to the cluster, as {@link rabbitMqQueryBus} needs to see
 * it. This vocabulary used to live in core behind a `SubscriptionRegistry`
 * seam; it is here now because the AMQP gossip mirror is the only thing that
 * ever implemented it.
 */
export type ClusterSubscriberRecord = {
  readonly subId: string
  readonly queryName: string
  /** The subscribing query's payload — what a `SubscriptionFilter` matches on. */
  readonly payload: unknown
}

/** One targeted change to a single subscription's update stream. */
export type SubscriptionDelivery =
  | { readonly kind: "update"; readonly subId: string; readonly update: unknown }
  | { readonly kind: "complete"; readonly subId: string }
  | {
      readonly kind: "completeExceptionally"
      readonly subId: string
      readonly error: SerializedError
    }

/**
 * A subscription known to the cluster — either owned locally on this instance
 * or owned by another instance and learned over gossip.
 *
 * The query bus only ever reads the {@link ClusterSubscriberRecord} half;
 * `ownerInstanceId` is how THIS transport knows where to send a delivery.
 */
export type SubscriberRecord = ClusterSubscriberRecord & {
  readonly ownerInstanceId: string
}

/**
 * Targeted message delivered to the owner of a specific subscription. The
 * owner applies it locally against the buffered subscriber stream.
 */
export type DeliverEnvelope = SubscriptionDelivery

/**
 * Gossip envelopes broadcast to every instance over the fanout exchange.
 *
 * `claim`/`release` keep the cluster-wide subscriber mirror in sync. `sync`
 * announces a fresh instance and prompts peers to re-emit their owned claims
 * so the joiner can bootstrap its mirror.
 *
 * Every envelope carries the publisher's `ownerInstanceId` so receivers can
 * drop their own loopback (the local mirror was already updated synchronously
 * on the publish path).
 */
export type GossipEnvelope =
  | {
      readonly kind: "claim"
      readonly ownerInstanceId: string
      readonly subId: string
      readonly queryName: string
      readonly payload: unknown
    }
  | { readonly kind: "release"; readonly ownerInstanceId: string; readonly subId: string }
  | { readonly kind: "barrier"; readonly id: string }
  | { readonly kind: "heartbeat"; readonly ownerInstanceId: string; readonly ids: string[] }
  | { readonly kind: "syncRequest"; readonly requesterId: string }

/**
 * The cluster-wide subscription mirror {@link rabbitMqQueryBus} emits against.
 *
 * Mirror-first rather than broadcast-first, on purpose: every instance can
 * enumerate EVERY cluster subscription along with its payload, so the query bus
 * applies the subscription filter LOCALLY — which is what lets a plain function
 * predicate work across instances, since it never has to cross the wire — and
 * then routes each matching delivery to the owning instance.
 */
export type DistributedSubscriberRegistry = {
  /** Stable identifier for this process. */
  readonly instanceId: string

  /** Consume earlier announcements before matching updates. */
  synchronize?(): Promise<void>

  /** Register a locally-owned subscriber and announce it to the cluster. */
  claim(record: ClusterSubscriberRecord): Promise<void>

  /** Drop a locally-owned subscriber and announce the release. */
  release(subId: string): Promise<void>

  /** Iterate every record in the cluster-wide mirror (locally owned + remote). */
  records(): IterableIterator<SubscriberRecord>

  /** Route one delivery to whichever instance owns `subId`. */
  deliver(delivery: SubscriptionDelivery): Promise<void>

  /** Install the callback invoked when a delivery for a locally-owned sub arrives. */
  setDeliverHandler(handler: (delivery: SubscriptionDelivery) => void): void

  connect(): Promise<void>
  close(): Promise<void>
}

/**
 * AMQP-backed implementation.
 *
 * Topology:
 *
 *   - `<prefix>.subscribers.gossip` — fanout exchange. Every instance owns an
 *     exclusive auto-delete queue bound to it. Carries claim / release /
 *     syncRequest messages.
 *
 *   - `<prefix>.subscribers.direct` — direct exchange. Every instance owns an
 *     exclusive auto-delete queue bound by routing key equal to its
 *     `instanceId`. Carries DeliverEnvelope messages targeted at the owner.
 *
 * Consume mode is no-ack on both queues — the registry is a best-effort eventual
 * mirror. A dropped claim is healed by the next sync request; a dropped deliver
 * looks like a missed update, the same failure mode the broker-routed model has
 * when a stream segment is lost.
 *
 * Loopback dedup: the publisher applies its own claim/release to the local
 * mirror synchronously before publishing, and ignores its own envelopes on the
 * inbound side via `ownerInstanceId === instanceId`.
 *
 * Joiner protocol: on connect the new instance publishes a `syncRequest`.
 * Existing peers respond by re-broadcasting each of their owned claims over
 * the same fanout exchange. New instance fills its mirror as they arrive; in
 * the meantime emits routed to subs the joiner has yet to learn about are
 * dropped on the joiner side — by design, since the joiner can't have any of
 * its own subscribers yet either. The window self-closes as the mirror fills.
 */
export function amqpDistributedSubscriberRegistry(
  config: RabbitMqResolvedConfig,
  connection: AmqpChannelSource,
): DistributedSubscriberRegistry {
  const instanceId = `${config.identity.serviceName}.${config.identity.instanceId}`

  let channel: Channel | undefined
  let connectPromise: Promise<void> | undefined
  let closed = false
  let deliverHandler: ((envelope: DeliverEnvelope) => void) | undefined
  const mirror = new Map<string, SubscriberRecord>()
  const locallyOwnedSubIds = new Set<string>()
  let failure: Error | undefined
  let heartbeat: ReturnType<typeof setInterval> | undefined
  const lastSeen = new Map<string, number>()
  const gossipQueue = config.topology.subscribersGossipQueue()
  const deliveries = new Map<string, (error?: Error) => void>()
  const barriers = new Map<string, (error?: Error) => void>()
  let sequence = 0

  // A subscriber waits for its claim to traverse the exchange before
  // starting the snapshot. An emitter waits for earlier gossip on its own
  // queue before matching. Neither step relies on a propagation delay.
  async function synchronize() {
    await connect()
    if (failure) throw failure
    const id = `${instanceId}:${++sequence}`
    await new Promise<void>((resolve, reject) => {
      const finish = (error?: Error) => {
        clearTimeout(timer)
        barriers.delete(id)
        if (error) reject(error)
        else resolve()
      }
      const timer = setTimeout(() => finish(new UnavailableError("Subscription synchronization timed out")), 10000)
      barriers.set(id, finish)
      try {
        // The default exchange targets only our own queue, avoiding a
        // cluster-wide broadcast for every update.
        requireChannel().sendToQueue(gossipQueue, Buffer.from(JSON.stringify({ kind: "barrier", id })))
      } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)))
      }
    })
  }

  function terminate(error: Error) {
    failure ??= error
    clearInterval(heartbeat)
    for (const finish of barriers.values()) finish(error)
    for (const finish of deliveries.values()) finish(error)
    lastSeen.clear()
    for (const subId of [...locallyOwnedSubIds]) {
      deliverHandler?.({ kind: "completeExceptionally", subId, error: { name: error.name, message: error.message } })
    }
    mirror.clear()
    locallyOwnedSubIds.clear()
  }


  const requireChannel = (): Channel => {
    if (!channel) throw new UnavailableError("Distributed subscriber registry is not connected")
    return channel
  }

  const publishGossip = (envelope: GossipEnvelope): void => {
    if (closed) return
    const ch = channel
    if (!ch) return
    ch.publish(
      config.topology.subscribersGossipExchange,
      "",
      Buffer.from(JSON.stringify(envelope)),
      { contentType: "application/json", persistent: false },
    )
  }

  const handleGossip = (msg: ConsumeMessage | null): void => {
    if (closed || failure) return
    if (!msg) return terminate(new UnavailableError("Subscription consumer cancelled"))
    let envelope: GossipEnvelope
    try {
      envelope = JSON.parse(msg.content.toString("utf8")) as GossipEnvelope
    } catch {
      return
    }

    if (!envelope || typeof envelope !== "object") return
    if (envelope.kind === "barrier") {
      barriers.get(envelope.id)?.()
    } else if (envelope.kind === "heartbeat") {
      const owner = envelope.ownerInstanceId
      if (owner === instanceId || typeof owner !== "string" || !Array.isArray(envelope.ids)) return
      lastSeen.set(owner, Date.now())
      const ids = new Set(envelope.ids)
      for (const record of mirror.values()) {
        if (record.ownerInstanceId === owner && !ids.has(record.subId)) mirror.delete(record.subId)
      }
      if (envelope.ids.some(id => !mirror.has(id))) {
        publishGossip({ kind: "syncRequest", requesterId: instanceId })
      }
    } else if (envelope.kind === "claim") {
      // Loopback — local mirror already updated synchronously by claim().
      if (envelope.ownerInstanceId === instanceId) return
      lastSeen.set(envelope.ownerInstanceId, Date.now())
      if (mirror.size >= 16384 && !mirror.has(envelope.subId)) {
        terminate(new Error("Subscription registry capacity exhausted"))
        return
      }
      mirror.set(envelope.subId, {
        subId: envelope.subId,
        queryName: envelope.queryName,
        payload: envelope.payload,
        ownerInstanceId: envelope.ownerInstanceId,
      })
    } else if (envelope.kind === "release") {
      if (envelope.ownerInstanceId === instanceId) return
      if (mirror.get(envelope.subId)?.ownerInstanceId === envelope.ownerInstanceId) mirror.delete(envelope.subId)
    } else if (envelope.kind === "syncRequest") {
      // Skip our own announcement; respond to every other instance by
      // re-broadcasting our owned claims over the same fanout exchange.
      if (envelope.requesterId === instanceId) return
      for (const subId of locallyOwnedSubIds) {
        const record = mirror.get(subId)
        if (!record) continue
        publishGossip({
          kind: "claim",
          ownerInstanceId: instanceId,
          subId: record.subId,
          queryName: record.queryName,
          payload: record.payload,
        })
      }
    }
  }

  const handleDirect = (msg: ConsumeMessage | null): void => {
    if (closed || failure) return
    if (!msg) return terminate(new UnavailableError("Subscription consumer cancelled"))
    if (!deliverHandler) return
    let envelope: DeliverEnvelope
    try {
      envelope = JSON.parse(msg.content.toString("utf8")) as DeliverEnvelope
    } catch {
      return
    }
    deliverHandler(envelope)
  }

  const doConnect = async (): Promise<void> => {
    channel = await connection.channel(true)
    const ch = channel
    ch.on?.("return", (message: ConsumeMessage) => {
      const id = message.properties.messageId
      if (!id) return
      for (const record of mirror.values()) {
        if (record.ownerInstanceId === message.fields.routingKey) mirror.delete(record.subId)
      }
      deliveries.get(id)?.(new UnavailableError("Subscription owner is no longer reachable"))
    })
    ch.on?.("error", (error: Error) => terminate(error))
    ch.on?.("close", () => terminate(new Error("Subscription transport disconnected; resubscribe on a new connection")))

    await ch.assertExchange(config.topology.subscribersGossipExchange, "fanout", {
      durable: true,
    })
    await ch.assertExchange(config.topology.subscribersDirectExchange, "direct", {
      durable: true,
    })

    const directQueue = config.topology.subscribersDirectQueue()

    await ch.assertQueue(gossipQueue, { durable: false, exclusive: true, autoDelete: true })
    await ch.assertQueue(directQueue, { durable: false, exclusive: true, autoDelete: true })

    await ch.bindQueue(gossipQueue, config.topology.subscribersGossipExchange, "")
    await ch.bindQueue(directQueue, config.topology.subscribersDirectExchange, instanceId)

    await ch.consume(gossipQueue, (msg) => handleGossip(msg), { noAck: true })
    await ch.consume(directQueue, (msg) => handleDirect(msg), { noAck: true })

    heartbeat = setInterval(() => {
      for (const [owner, last] of lastSeen) {
        if (Date.now() - last < 30000) continue
        lastSeen.delete(owner)
        for (const record of mirror.values()) if (record.ownerInstanceId === owner) mirror.delete(record.subId)
      }
      try {
        publishGossip({ kind: "heartbeat", ownerInstanceId: instanceId, ids: [...locallyOwnedSubIds] })
      } catch (error) {
        terminate(error instanceof Error ? error : new Error(String(error)))
      }
    }, 10000)
    heartbeat.unref?.()
    // Announce ourselves so existing peers re-broadcast their owned claims.
    publishGossip({ kind: "syncRequest", requesterId: instanceId })
  }

  const connect = async (): Promise<void> => {
    if (closed) throw new UnavailableError("Subscription registry is closed")
    if (failure) throw failure
    if (connectPromise) return connectPromise
    connectPromise = doConnect()
    return connectPromise
  }

  return {
    instanceId,

    connect,
    synchronize,

    async close() {
      if (closed) return
      closed = true
      terminate(new Error("Subscription registry is closed"))
      await channel?.close().catch(() => {})
    },

    async claim(record: ClusterSubscriberRecord): Promise<void> {
      if (closed) throw new UnavailableError("Subscription registry is closed")
      if (failure) throw failure
      if (mirror.size >= 16384 && !mirror.has(record.subId)) throw new UnavailableError("Subscription registry capacity exhausted")
      const full: SubscriberRecord = { ...record, ownerInstanceId: instanceId }
      mirror.set(full.subId, full)
      locallyOwnedSubIds.add(full.subId)
      await connect()
      if (failure) throw failure
      if (!locallyOwnedSubIds.has(full.subId)) return
      publishGossip({
        kind: "claim",
        ownerInstanceId: instanceId,
        subId: full.subId,
        queryName: full.queryName,
        payload: full.payload,
      })
      await synchronize()
    },

    async release(subId: string): Promise<void> {
      mirror.delete(subId)
      locallyOwnedSubIds.delete(subId)
      await connect()
      if (closed) return
      publishGossip({ kind: "release", ownerInstanceId: instanceId, subId })
    },

    *records(): IterableIterator<SubscriberRecord> {
      for (const record of mirror.values()) yield record
    },

    async deliver(envelope: DeliverEnvelope): Promise<void> {
      const record = mirror.get(envelope.subId)
      if (!record) return

      if (record.ownerInstanceId === instanceId) {
        deliverHandler?.(envelope)
        return
      }

      await connect()
      if (failure) throw failure
      const ch = requireChannel()
      const payload = Buffer.from(JSON.stringify(envelope))
      const exchange = config.topology.subscribersDirectExchange
      if (!("waitForConfirms" in ch)) {
        // A custom channel source can supply a plain AMQP channel.
        ch.publish(exchange, record.ownerInstanceId, payload, { contentType: "application/json" })
        return
      }
      const messageId = `${instanceId}:${++sequence}`
      await new Promise<void>((resolve, reject) => {
        const finish = (error?: Error) => {
          deliveries.delete(messageId)
          clearTimeout(timer)
          if (error) reject(error)
          else resolve()
        }
        const timer = setTimeout(() => finish(new UnavailableError("Subscription delivery timed out")), 10000)
        deliveries.set(messageId, finish)
        try {
          const confirmed = ch as ConfirmChannel
          confirmed.publish(exchange, record.ownerInstanceId, payload,
            { messageId, mandatory: true, contentType: "application/json" }, finish)
        } catch (error) {
          finish(error instanceof Error ? error : new Error(String(error)))
        }
      })
    },

    setDeliverHandler(handler: (envelope: DeliverEnvelope) => void): void {
      deliverHandler = handler
    },
  }
}
