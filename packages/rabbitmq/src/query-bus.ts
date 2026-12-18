import {
  applySubscriptionFilter,
  qualifiedNameToString,
  updateHandler,
  subscriptionInitialResult,
  type QueryBus,
  type SubscriptionCapableQueryBus,
  type QueryMessage,
  type SubscriptionFilter,
  type SubscriptionQueryResult,
  type UnitOfWork,
  type UpdateHandler,
  type SerializedError,
  UnavailableError,
} from "@kronos-ts/core"
import type { RabbitMqResolvedConfig } from "./rabbitmq.js"
import { deserializeError, serializeError } from "./remote-error.js"
import type {
  DistributedSubscriberRegistry,
  SubscriptionDelivery,
} from "./distributed-subscriber-registry.js"
import type { RabbitMqBusOptions } from "./command-bus.js"

export type RabbitMqQueryEnvelope = {
  readonly kind: "query"
  readonly requestId: string
  readonly message: QueryMessage
  readonly timeoutMs: number
}

export type RabbitMqQueryReplyEnvelope = {
  readonly requestId: string
  readonly ok: boolean
  readonly result?: unknown
  readonly error?: SerializedError
}

export type RabbitMqQueryTransport = {
  dispatch(envelope: RabbitMqQueryEnvelope): Promise<RabbitMqQueryReplyEnvelope>
  subscribe(
    queryName: string,
    handler: (envelope: RabbitMqQueryEnvelope) => Promise<RabbitMqQueryReplyEnvelope>,
  ): void | Promise<void>
}

const DEFAULT_TIMEOUT_MS = 30_000

/**
 * What the bus borrows from the connection. `subscriberRegistry` is optional
 * because a connection without one leaves subscription queries working inside
 * this process only, rather than failing.
 */
export type RabbitMqQueryBusSource = {
  readonly config: RabbitMqResolvedConfig
  readonly queryTransport: RabbitMqQueryTransport
  readonly subscriberRegistry?: DistributedSubscriberRegistry
}

/**
 * A RabbitMQ-backed query bus over YOUR next segment.
 *
 * Request/reply queries go over the broker as commands do on
 * {@link rabbitMqCommandBus}, including a query this instance subscribed:
 * durable per-query queues with competing consumers, an identity-named
 * exclusive reply queue, correlation-id matched replies. `localFirstQueryBus`
 * over this bus answers a co-located query without the broker.
 *
 * ## Subscription queries
 *
 * Distributed-mirror model over the connection's
 * {@link DistributedSubscriberRegistry}. Every `subscriptionQuery` claims its
 * subscriber on the registry so every instance learns about it; every close
 * releases it.
 *
 * `emitUpdate` then walks the mirror LOCALLY — it holds every cluster-wide
 * subscriber's payload — applies the filter, and routes per-subscriber delivery
 * through the registry. Evaluating the filter colocated with the payload is
 * what lets a plain function predicate work across instances; the predicate
 * never crosses the wire. `completeSubscription` and
 * `completeSubscriptionExceptionally` follow the same path.
 *
 * Without a registry, updates reach only the subscribers in this process,
 * rather than failing.
 *
 * ## Where the interceptors go
 *
 * Outside, as on the command side —
 * `interceptingQueryBus(rabbitMqQueryBus(next, rabbit), correlation)`.
 *
 * The outer interceptor transforms subscription queries and update-only
 * registrations too, before either reaches this bus.
 */
export function rabbitMqQueryBus<U extends UnitOfWork = UnitOfWork>(
  next: QueryBus<U>,
  rabbit: RabbitMqQueryBusSource,
  options: RabbitMqBusOptions = {},
): SubscriptionCapableQueryBus<U> {
  const transport = rabbit.queryTransport
  const registry = rabbit.subscriberRegistry
  const timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS

  // UpdateHandlers for subs owned BY this instance, keyed by subId.
  const localOwnedHandlers = new Map<string, UpdateHandler>()

  function applyDelivery(delivery: SubscriptionDelivery): void {
    const handler = localOwnedHandlers.get(delivery.subId)
    if (!handler) return

    if (delivery.kind === "update") {
      if (!handler.active) {
        unregisterSubscription(handler.query)
        return
      }
      const accepted = handler.offer(delivery.update)
      if (!accepted) {
        handler.completeExceptionally(new Error("Subscription query update buffer overflow"))
        unregisterSubscription(handler.query)
      }
    } else if (delivery.kind === "complete") {
      handler.complete()
      unregisterSubscription(handler.query)
    } else if (delivery.kind === "completeExceptionally") {
      handler.completeExceptionally(
        deserializeError(delivery.error, { name: "RemoteSubscriptionError", message: "Remote subscription failed" }),
      )
      unregisterSubscription(handler.query)
    }
  }

  if (registry) {
    registry.setDeliverHandler(applyDelivery)
  }

  function registerSubscription(
    message: QueryMessage,
    bufferSize?: number,
    onClose?: () => void,
  ) {
    const subId = message.identifier
    if (localOwnedHandlers.has(subId)) {
      throw new Error(`Subscription query already registered for identifier "${subId}"`)
    }
    if (localOwnedHandlers.size >= 1024) throw new UnavailableError("Subscription capacity 1024 exhausted")
    const handler = updateHandler(message, bufferSize, () => { unregisterSubscription(message); onClose?.() })
    localOwnedHandlers.set(subId, handler)

    const ready = registry?.claim({
      subId,
      queryName: qualifiedNameToString(message.name),
      payload: message.payload,
    }) ?? Promise.resolve()
    return { handler, ready }
  }

  function unregisterSubscription(message: QueryMessage): void {
    const subId = message.identifier
    const existing = localOwnedHandlers.get(subId)
    if (!existing) return
    localOwnedHandlers.delete(subId)
    existing.complete()
    if (registry) {
      void registry.release(subId).catch(() => {})
    }
  }

  // The unit of work runs hooks in registration order. Once the transaction
  // has committed, propagating a transport error would retry committed work.
  async function afterCommit(uow: UnitOfWork | undefined, send: () => Promise<void>) {
    if (!uow || uow.closed) return send()
    uow.onAfterCommit(async () => {
      try {
        await send()
      } catch (error) {
        console.warn("RabbitMQ subscription delivery failed after commit", error)
      }
    })
  }

  async function distribute(
    target: DistributedSubscriberRegistry,
    queryName: string,
    filter: SubscriptionFilter | undefined,
    delivery: (subId: string) => SubscriptionDelivery,
  ) {
    await target.synchronize?.()
    const matches = [...target.records()].filter(record =>
      record.queryName === queryName && (!filter || applySubscriptionFilter(filter, record.payload)))
    // A disconnected owner must not prevent healthy subscribers receiving
    // the same update. Bound the outstanding broker confirmations.
    const failures: unknown[] = []
    for (let i = 0; i < matches.length; i += 64) {
      const results = await Promise.allSettled(matches.slice(i, i + 64).map(record => target.deliver(delivery(record.subId))))
      for (const result of results) if (result.status === "rejected") failures.push(result.reason)
    }
    if (failures.length === 1) throw failures[0]
    if (failures.length) throw new AggregateError(failures, "Subscription deliveries failed")
  }

  const bus: SubscriptionCapableQueryBus<U> = {
    async query(unstamped: QueryMessage): Promise<unknown> {
      const queryName = qualifiedNameToString(unstamped.name)

      // A transport is not a task: it has no unit of work, so it has no clock.
      // A message that reaches the wire with no instant yet gets one from system
      // time here — the envelope crosses a process boundary and must be fully
      // formed.
      const message = { ...unstamped, timestamp: unstamped.timestamp ?? Date.now() }

      const reply = await transport.dispatch({
        kind: "query",
        requestId: message.identifier,
        message,
        timeoutMs,
      })
      if (!reply.ok) throw deserializeError(reply.error, { name: "RemoteQueryHandlingError", message: "Remote query handling failed" })
      return reply.result
    },

    subscribe(queryName, handler): void {
      next.subscribe(queryName, handler)

      // As on the command side: a handling failure is an `ok: false` reply on
      // an ACKed message, not a nack. Inbound work runs through `next`, so it
      // inherits whatever unit-of-work policy the next segment was built with.
      void transport.subscribe(queryName, async (envelope) => {
        try {
          const result = await next.query(envelope.message)
          return { requestId: envelope.requestId, ok: true, result }
        } catch (error) {
          return { requestId: envelope.requestId, ok: false, error: serializeError(error) }
        }
      })
    },

    subscriptionQuery(
      unstamped: QueryMessage,
      bufferSize?: number,
      initialQuery = bus.query,
    ): SubscriptionQueryResult {
      const message = { ...unstamped, timestamp: unstamped.timestamp ?? Date.now() }
      let closeInitial = () => {}
      const { handler, ready } = registerSubscription(message, bufferSize, () => closeInitial())
      const initial = subscriptionInitialResult(ready.then(() => {
        if (!handler.active) throw new UnavailableError("Subscription closed before registration")
        return initialQuery(message)
      }), (error) => handler.completeExceptionally(error))
      closeInitial = initial.close
      return {
        initialResult: initial.initialResult,
        updates: handler.iterable,
        close: () => unregisterSubscription(message),
      }
    },

    subscribeToUpdates(
      unstamped: QueryMessage,
      bufferSize?: number,
    ): AsyncIterable<unknown> & { close(): void } {
      const message = { ...unstamped, timestamp: unstamped.timestamp ?? Date.now() }
      const { handler, ready } = registerSubscription(message, bufferSize)
      void ready.catch(error => handler.completeExceptionally(error))
      return {
        [Symbol.asyncIterator]: () => handler.iterable[Symbol.asyncIterator](),
        close: () => unregisterSubscription(message),
      }
    },

    async emitUpdate(
      queryName: string,
      filter: SubscriptionFilter,
      update: unknown,
      uow?: UnitOfWork,
    ): Promise<void> {
      return afterCommit(uow, async () => {
        if (registry) {
          return distribute(registry, queryName, filter, subId => ({ kind: "update", subId, update }))
        }

        // No registry: filter and offer against this process's subscribers.
        for (const [id, handler] of localOwnedHandlers) {
          if (!handler.active) {
            localOwnedHandlers.delete(id)
            continue
          }
          const handlerQueryName = qualifiedNameToString(handler.query.name)
          if (handlerQueryName !== queryName) continue
          if (!applySubscriptionFilter(filter, handler.query.payload)) continue

          const accepted = handler.offer(update)
          if (!accepted) {
            handler.completeExceptionally(new Error("Subscription query update buffer overflow"))
            localOwnedHandlers.delete(id)
          }
        }
      })
    },

    async completeSubscription(
      queryName: string,
      filter?: SubscriptionFilter,
      uow?: UnitOfWork,
    ): Promise<void> {
      return afterCommit(uow, async () => {
        if (registry) {
          return distribute(registry, queryName, filter, subId => ({ kind: "complete", subId }))
        }

        for (const [id, handler] of localOwnedHandlers) {
          const handlerQueryName = qualifiedNameToString(handler.query.name)
          if (handlerQueryName !== queryName) continue
          if (filter && !applySubscriptionFilter(filter, handler.query.payload)) continue
          handler.complete()
          localOwnedHandlers.delete(id)
        }
      })
    },

    async completeSubscriptionExceptionally(
      queryName: string,
      error: Error,
      filter?: SubscriptionFilter,
      uow?: UnitOfWork,
    ): Promise<void> {
      return afterCommit(uow, async () => {
        if (registry) {
          return distribute(registry, queryName, filter, subId => ({ kind: "completeExceptionally", subId, error: serializeError(error) }))
        }

        for (const [id, handler] of localOwnedHandlers) {
          const handlerQueryName = qualifiedNameToString(handler.query.name)
          if (handlerQueryName !== queryName) continue
          if (filter && !applySubscriptionFilter(filter, handler.query.payload)) continue
          handler.completeExceptionally(error)
          localOwnedHandlers.delete(id)
        }
      })
    },
  }

  return bus
}
