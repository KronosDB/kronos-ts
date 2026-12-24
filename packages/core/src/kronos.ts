import type { EventStore } from "./event-sourcing/event-store.js"
import type { CommandBus } from "./command-handling/bus.js"
import type { QueryBus } from "./query-handling/bus.js"
import type { CommandHandler } from "./command-handling/handler.js"
import type { QueryHandler } from "./query-handling/handler.js"
import type { EventHandler } from "./event-processing/handler.js"
import type { CommandHandlerContext } from "./command-handling/context.js"
import type { EventHandlerContext } from "./event-processing/context.js"
import type { QueryHandlerContext } from "./query-handling/context.js"
import type { UnitOfWork } from "./unit-of-work/unit-of-work.js"
import { subscribeCommandHandlers } from "./command-handling/subscribe.js"
import { subscribeQueryHandlers } from "./query-handling/subscribe.js"
import type { EventProcessor, RunningProcessor } from "./event-processing/processor.js"
import { runEventProcessor, type ProcessorHandlerEntry } from "./event-processing/running-processor.js"
import { chainError } from "./composition/describe.js"
import { qualifiedNameToString } from "./messaging/messages.js"

// ---------------------------------------------------------------------------
// An app is THREE LISTS. That is the whole surface.
//
// Three, not four, because `kronos` registers BEHAVIOUR — the things that have
// to be subscribed onto a bus or delivered to by a processor — and a state is
// not behaviour, it is data. A state value says which events it folds and how;
// `ctx.load(Course, id)` names it at the call site and the entry's `eventStore`
// says which log to fold. Nothing about that arrangement wants announcing in
// advance, so nothing announces it.
//
// There is no module, no container, no registry, no lifecycle framework and no
// slot resolution. An entry says what it handles (`descriptor`) and names the
// shared things it runs against — its buses, its log, its processor — as bare
// properties. `kronos` follows those references and wires the result. It never
// counts: two entries naming the same object are one group because it is the
// same object, not because anybody declared a group.
// ---------------------------------------------------------------------------

/**
 * What the host attaches to an entry at composition — bare properties, each
 * named for the thing it is.
 *
 * Attached by the HOST, not by the handler's author, because which log a slice
 * lives in is a deployment decision and the slice should not care:
 *
 * ```ts
 * const eventStore = postgresEventStore(pool)
 * kronos({
 *   commandHandlers: billing.map((h) => ({ ...h, eventStore, commandBus, queryBus })),
 * })
 * ```
 *
 * There is no `stores: { ... }` record. A record is only worth its name when
 * something is behind it — one connection, one transaction, one lifecycle — and
 * nothing was: it was four unrelated objects in a bag, so the bag is gone and
 * each rides under its own name.
 *
 * Entries sharing one `eventStore` OBJECT share the folds built over it, and
 * nobody arranged that: `ctx.load` builds a state's repository on first use and
 * remembers it against the store it was built from (`repositoryFor`, a weak
 * per-site cache in `event-sourcing/repository.ts`). Identity is the key, so
 * the spread above costs nothing per entry — and losing the cache would cost
 * nothing but a rebuild, which is the difference between a cache and a
 * registry.
 */
export type HandlerSite<E extends EventStore = EventStore> = {
  /**
   * The log this entry's state is sourced from and appended to — ONE store
   * object, capabilities and all.
   *
   * There is no `snapshotStore` beside it, no `eventScheduler` beside it, and
   * nothing left a host can wire HALF of. A site that caches folds is a site
   * whose log was wrapped; so is a site that can arm a deadline:
   * `postgresSchedulingEventStore(postgresSnapshottingEventStore(postgresEventStore(pg, …), pg, …), pg, …)`
   * is still one object under one name, and every capability it carries rides
   * into `ctx` in this field's TYPE.
   */
  readonly eventStore?: E
  /** Diagnostics label — used in boot errors. */
  readonly name?: string
}

/** An entry plus whatever the host attached to it. */
export type Sited<T, E extends EventStore = EventStore> = T & HandlerSite<E>

/**
 * A command handler `kronos` subscribes onto its command bus.
 *
 * Widened to `<any, any>` on purpose: these are function-carrying objects, so a
 * narrower message type is checked contravariantly and a CONCRETELY typed
 * handler would not be assignable to the defaults.
 */
export type CommandHandlerEntry<
  U extends UnitOfWork = UnitOfWork,
  E extends EventStore = EventStore,
  Q extends QueryBus<U> = QueryBus<U>,
> = Sited<CommandHandler<any, any, CommandHandlerContext<E, Q, U>>, E> & {
  /** The bus this handler is subscribed on, and the one `ctx.send` dispatches through. */
  readonly commandBus: CommandBus<U>
  /**
   * The bus `ctx.query` — and, when it claims the subscription tier,
   * `ctx.emitUpdate` — reach. Its TYPE is what decides whether this handler
   * may emit subscription updates at all: a handler demanding `emitUpdate`
   * refuses an entry whose bus never claimed `SubscriptionCapableQueryBus`.
   */
  readonly queryBus: Q
}

/** A query handler `kronos` subscribes onto its query bus. */
export type QueryHandlerEntry<
  U extends UnitOfWork = UnitOfWork,
  E extends EventStore = EventStore,
> = Sited<QueryHandler<any, any, QueryHandlerContext<U>>, E> & {
  /** The bus this handler is subscribed on, and the one `ctx.query` reaches. */
  readonly queryBus: QueryBus<U>
}

/**
 * An event handler, and the processor that delivers to it.
 *
 * `processor` is REQUIRED and it is a VALUE — the same object (or an equal one
 * under the same name) shared by every handler in that delivery. Handlers
 * naming one processor share one cursor, one batch, one unit of work; handlers
 * naming different processors are independent deliveries that happen to read
 * the same log.
 */
export type EventHandlerEntry<
  U extends UnitOfWork = UnitOfWork,
  E extends EventStore = EventStore,
  Q extends QueryBus<U> = QueryBus<U>,
> = Sited<EventHandler<any, EventHandlerContext<E, Q, U>>, E> & {
  /** Backs `ctx.send`. */
  readonly commandBus: CommandBus<U>
  /** Backs `ctx.query` — and `ctx.emitUpdate`, when its type claims the tier. */
  readonly queryBus: Q
  /** The delivery this handler belongs to. */
  readonly processor: EventProcessor<U>
}

/** One delivery: a processor value plus every handler that named it. */
type ProcessorGroup<U extends UnitOfWork, E extends EventStore> = {
  processor: EventProcessor<U>
  /** How the first entry naming this processor identifies itself, for errors. */
  readonly firstLabel: string
  readonly handlers: ProcessorHandlerEntry<U, E>[]
}

/** How an entry names itself when a boot error has to point at it. */
function labelOf(entry: { name?: string; kind?: string; descriptor?: any }): string {
  if (entry.name) return entry.name
  const descriptorName = entry.descriptor?.name
  if (descriptorName) {
    return typeof descriptorName === "string"
      ? descriptorName
      : `${descriptorName.namespace ?? ""}.${descriptorName.name ?? descriptorName.localName ?? ""}`
  }
  return entry.kind ?? "<unnamed entry>"
}

/**
 * An entry that cannot work without a log, and was not given one.
 *
 * Named rather than counted: "some handler is missing an event store" sends you
 * reading the whole list, and the whole point of a flat list is that each entry
 * stands on its own.
 */
function requireEventStore<E extends EventStore>(
  entry: Sited<{ kind?: string; descriptor?: any }, E>,
  why: string,
): E {
  if (!entry.eventStore) {
    throw new Error(
      `kronos: entry "${labelOf(entry)}" ${why}, but no event store was attached. ` +
        `Attach one at the composition root, e.g. \`{ ...handler, eventStore }\`.`,
    )
  }
  return entry.eventStore
}

/** For each bus object, the message names `kronos` has subscribed on it and the entry that took each. */
type TakenNames = WeakMap<object, Map<string, string>>

// A bus keeps a subscription for as long as it lives: the bus contracts have no
// `unsubscribe`, so a name stays taken after the app that took it has stopped.
const takenCommands: TakenNames = new WeakMap()
const takenQueries: TakenNames = new WeakMap()

/** Record that `label` now holds `messageName` on `bus`. */
function take(taken: TakenNames, bus: object, messageName: string, label: string): void {
  let byName = taken.get(bus)
  if (!byName) {
    byName = new Map()
    taken.set(bus, byName)
  }
  byName.set(messageName, label)
}

/**
 * Refuses an entry that would subscribe a handler for a message name that
 * already has one on the same bus object: from another entry of this call, or
 * from an earlier `kronos` call (`taken`). Called before anything is
 * subscribed, so the second subscription cannot fail half-way through a boot.
 */
function refuseDuplicateSubscriptions(
  kind: "command" | "query",
  entries: ReadonlyArray<{ readonly bus: object; readonly descriptor: { readonly name: any }; readonly label: string }>,
  taken: TakenNames,
): void {
  const seen = new Map<object, Map<string, string>>()
  for (const { bus, descriptor, label } of entries) {
    let byName = seen.get(bus)
    if (!byName) {
      byName = new Map()
      seen.set(bus, byName)
    }
    const messageName = qualifiedNameToString(descriptor.name)
    const earlier = taken.get(bus)?.get(messageName)
    if (earlier !== undefined) {
      throw new Error(
        `kronos: ${kind} "${messageName}" already has a handler on this ${kind} bus, subscribed by an earlier ` +
          `kronos() call. Entries: "${earlier}" (subscribed) and "${label}". A bus has one handler per ${kind}, ` +
          `and keeps it after the app that subscribed it has stopped.`,
      )
    }
    const first = byName.get(messageName)
    if (first !== undefined) {
      throw new Error(
        `kronos: two ${kind} handlers subscribe to ${kind} "${messageName}" on the same ${kind} bus. ` +
          `Entries: "${first}" and "${label}". A bus has one handler per ${kind}.`,
      )
    }
    byName.set(messageName, label)
  }
}

/**
 * Which fields of two processor values disagree.
 *
 * Objects and functions compare by IDENTITY, because that is what they mean
 * here: two token stores are the same cursor table only if they are the same
 * object, and two `sequence` functions lane identically only if they are the
 * same function. A batch size and an interval compare by value because a number
 * IS its value.
 */
function processorConflicts(a: EventProcessor<any>, b: EventProcessor<any>): string[] {
  const conflicts: string[] = []
  if (a.eventStore !== b.eventStore) conflicts.push("eventStore")
  if (a.tokenStore !== b.tokenStore) conflicts.push("tokenStore")
  if (a.unitOfWork !== b.unitOfWork) conflicts.push("unitOfWork")
  if (a.sequence !== b.sequence || a.deadLetterQueue !== b.deadLetterQueue) conflicts.push("deadLettering")
  if (a.retryDelay !== b.retryDelay) conflicts.push("retrying")
  if (a.batchSize !== b.batchSize) conflicts.push("batched")
  if (a.pollingIntervalMs !== b.pollingIntervalMs) conflicts.push("polling")
  if (a.concurrent !== b.concurrent) conflicts.push("concurrent")
  if (a.segments?.count !== b.segments?.count || a.segments?.sequenceOf !== b.segments?.sequenceOf) conflicts.push("segmented")
  return conflicts
}

/**
 * What a running app is: its processors, the infrastructure its handlers were
 * wired with, and the way to stop it.
 *
 * `S`, `C` and `Q` are the TYPES of what the entries carried — each store and
 * bus with every capability it claims, read off the lists `kronos` was handed.
 * A list that is absent contributes `never`, so an app of only query handlers
 * reports no command bus at all rather than "some command bus".
 */
export type App<
  S extends EventStore = EventStore,
  C extends CommandBus<any> = CommandBus<any>,
  Q extends QueryBus<any> = QueryBus<any>,
> = {
  /**
   * The LIVE processors, keyed by name — the durable identity they were
   * grouped under. Distributed control planes (Axon Server, KronosDB) need
   * these to honour pause/start/split/merge and to report status; tests need
   * them to await a projection catching up.
   */
  readonly processors: ReadonlyMap<string, RunningProcessor>
  /**
   * Every distinct event store the app was wired with: each entry's
   * `eventStore` and each processor's, by object identity, in the order they
   * were first met. The object an entry carries is reported, so a wrapped store
   * is the wrapper, and two wrappers over one log are two stores.
   */
  readonly eventStores: ReadonlySet<S>
  /** Every distinct command bus an entry carried, by object identity, in the order first met. */
  readonly commandBuses: ReadonlySet<C>
  /** Every distinct query bus an entry carried, by object identity, in the order first met. */
  readonly queryBuses: ReadonlySet<Q>
  stop(): Promise<void>
}

/**
 * The SHAPE of the three lists, as far as `App` reads it. The entry types
 * decide what may be wired; this is only where the reported types are read
 * from, so it names nothing but the infrastructure fields.
 */
type Lists = {
  readonly commandHandlers?: ReadonlyArray<{
    readonly eventStore?: EventStore
    readonly commandBus: CommandBus<any>
    readonly queryBus: QueryBus<any>
  }>
  readonly queryHandlers?: ReadonlyArray<{ readonly eventStore?: EventStore; readonly queryBus: QueryBus<any> }>
  readonly eventHandlers?: ReadonlyArray<{
    readonly eventStore?: EventStore
    readonly commandBus: CommandBus<any>
    readonly queryBus: QueryBus<any>
    readonly processor: { readonly eventStore: EventStore }
  }>
}

type Item<T> = T extends ReadonlyArray<infer I> ? I : never
type AnyEntryOf<L extends Lists> = Item<L["commandHandlers"]> | Item<L["queryHandlers"]> | Item<L["eventHandlers"]>
/** What one entry carries under `key`, per entry; an entry without the field carries nothing. */
type Carried<T, K extends string> = T extends unknown ? (K extends keyof T ? Exclude<T[K], undefined> : never) : never

/** The stores an app of these lists reports: every entry's, and every processor's. */
export type EventStoresOf<L extends Lists> =
  | Carried<AnyEntryOf<L>, "eventStore">
  | Carried<Carried<Item<L["eventHandlers"]>, "processor">, "eventStore">
/** The command buses an app of these lists reports. */
export type CommandBusesOf<L extends Lists> = Carried<Item<L["commandHandlers"]> | Item<L["eventHandlers"]>, "commandBus">
/** The query buses an app of these lists reports. */
export type QueryBusesOf<L extends Lists> = Carried<AnyEntryOf<L>, "queryBus">

/**
 * Wire an app.
 *
 * Three lists. Nothing else — no states, no buses at this level, no stores, no
 * unit of work, no enhancer, no modules. Every shared thing rides on the
 * entries that use it, under its own name, and `kronos` groups by the DURABLE
 * NAME where a name is what identifies a thing (processors, whose tokens
 * outlive the process) and not at all where nothing needs grouping.
 *
 * ```ts
 * const eventStore = inMemoryEventStore()
 * const commandBus = interceptingCommandBus(localCommandBus(unitOfWork), correlation)
 * const queryBus = interceptingQueryBus(localQueryBus(unitOfWork), correlation)
 * const projection = eventProcessor("courses", eventStore, tokenStore, unitOfWork)
 *
 * const app = kronos({
 *   commandHandlers: billing.map((h) => ({ ...h, eventStore, commandBus, queryBus })),
 *   queryHandlers: reads.map((h) => ({ ...h, eventStore, queryBus })),
 *   eventHandlers: views.map((h) => ({ ...h, commandBus, queryBus, processor: projection })),
 * })
 * ```
 *
 * The states those handlers fold appear in NO list. `ctx.load(Course, id)`
 * takes the value straight from the module that declared it.
 */
export function kronos<
  U extends UnitOfWork = UnitOfWork,
  E extends EventStore = EventStore,
  Q extends QueryBus<U> = QueryBus<U>,
  // The lists exactly as handed over. `U`, `E` and `Q` are what the entries are
  // CHECKED against (a common floor); `L` is only what the app REPORTS, so a
  // store keeps every capability it claims even when another entry's does not.
  L extends Lists = {},
>(
  opts: L & {
    /** Handlers subscribed onto their own command bus. */
    commandHandlers?: ReadonlyArray<CommandHandlerEntry<U, E, Q>>
    /** Handlers subscribed onto their own query bus. */
    queryHandlers?: ReadonlyArray<QueryHandlerEntry<U, E>>
    /** Handlers delivered to by their own processor. */
    eventHandlers?: ReadonlyArray<EventHandlerEntry<U, E, Q>>
  },
): App<EventStoresOf<L>, CommandBusesOf<L>, QueryBusesOf<L>> {
  // ---- Validate everything before ANYTHING is subscribed or started -------
  // A boot that fails leaves the buses as they were, so the same buses can be
  // handed to `kronos` again once the lists are fixed.

  // A wrapper chain that cannot work. Wrappers that described
  // themselves (`describe`) are walked outermost-in; a wrapper using a
  // capability nothing outside it supplies, a capability supplied twice, or a
  // message stamp inside the wrapper that reads it, is a boot error naming the
  // entry and the fix. A typed host already got the same refusal from the
  // compiler; this is for the host that casts, and for JavaScript.
  for (const entry of [
    ...(opts.commandHandlers ?? []),
    ...(opts.queryHandlers ?? []),
    ...(opts.eventHandlers ?? []),
  ]) {
    const problem = chainError(labelOf(entry), entry.handler)
    if (problem) throw problem
  }

  const commandHandlers: ReadonlyArray<CommandHandlerEntry<U, E, Q>> = opts.commandHandlers ?? []
  const queryHandlers: ReadonlyArray<QueryHandlerEntry<U, E>> = opts.queryHandlers ?? []

  // Command handlers always need a log: the handler's UnitOfWork flushes its
  // appended events at PREPARE_COMMIT, and there is nowhere to flush to.
  const commandSites = commandHandlers.map((handler) => ({
    handler,
    eventStore: requireEventStore(handler, "is a command handler and appends to a log"),
  }))

  // One handler per message name per bus, counting the names earlier `kronos`
  // calls subscribed on the same bus objects.
  refuseDuplicateSubscriptions(
    "command",
    commandHandlers.map((h) => ({ bus: h.commandBus, descriptor: h.descriptor, label: labelOf(h) })),
    takenCommands,
  )
  refuseDuplicateSubscriptions(
    "query",
    queryHandlers.map((h) => ({ bus: h.queryBus, descriptor: h.descriptor, label: labelOf(h) })),
    takenQueries,
  )

  // ---- Group event handlers by PROCESSOR NAME ----------------------------
  // Not by object identity: a token persists under the processor's NAME, so two
  // entries naming "courses" ARE one delivery even when a module built its own
  // equal value. Equal configs merge; conflicting ones are a boot error naming
  // both entries, because the alternative is two processors fighting over one
  // cursor.
  /** What one event-handler entry contributes to its delivery. */
  function processorEntry(handler: EventHandlerEntry<U, E, Q>): ProcessorHandlerEntry<U, E> {
    return {
      definition: handler,
      commandBus: handler.commandBus,
      queryBus: handler.queryBus,
      ...(handler.eventStore !== undefined ? { eventStore: handler.eventStore } : {}),
    }
  }

  const processorGroups = new Map<string, ProcessorGroup<U, E>>()
  for (const handler of opts.eventHandlers ?? []) {
    const label = labelOf(handler)
    const processor = handler.processor
    if (!processor) {
      throw new Error(
        `kronos: event handler "${label}" has no processor, so nothing would ever deliver ` +
          `to it. Attach one at the composition root, e.g. ` +
          `\`{ ...handler, commandBus, queryBus, processor }\` where \`processor\` came from ` +
          `\`eventProcessor(name, eventStore, tokenStore, unitOfWork)\`.`,
      )
    }
    const existing = processorGroups.get(processor.name)
    if (!existing) {
      processorGroups.set(processor.name, {
        processor,
        firstLabel: label,
        handlers: [processorEntry(handler)],
      })
      continue
    }
    if (existing.processor !== processor) {
      const conflicts = processorConflicts(existing.processor, processor)
      if (conflicts.length > 0) {
        throw new Error(
          `kronos: two event handlers name a processor called "${processor.name}" but ` +
            `configure it differently — they disagree on ${conflicts.join(", ")}. A processor's ` +
            `name is its DURABLE identity (its token is stored under it), so these two would ` +
            `fight over one cursor. Entries: "${existing.firstLabel}" and "${label}". Share one ` +
            `\`eventProcessor(...)\` value between them, or give them different names.`,
        )
      }
    }
    existing.handlers.push(processorEntry(handler))
  }

  // ---- Subscribe the two synchronous kinds -------------------------------
  // Plainly-typed loops over flat lists. Each entry brings its OWN buses and
  // its OWN site, so there is nothing to group, nothing to resolve and nothing
  // to look up at dispatch: the invocation closes over exactly these objects.
  for (const { handler, eventStore } of commandSites) {
    subscribeCommandHandlers([handler], {
      commandBus: handler.commandBus,
      queryBus: handler.queryBus,
      eventStore,
    })
    take(takenCommands, handler.commandBus, qualifiedNameToString(handler.descriptor.name), labelOf(handler))
  }

  for (const handler of queryHandlers) {
    // A query handler is the only one that legitimately has no log — a read
    // model served from a projection table needs no event store to answer.
    subscribeQueryHandlers([handler], {
      queryBus: handler.queryBus,
      ...(handler.eventStore !== undefined ? { eventStore: handler.eventStore } : {}),
    })
    take(takenQueries, handler.queryBus, qualifiedNameToString(handler.descriptor.name), labelOf(handler))
  }

  // TWO-PHASE START. Every handler is subscribed before ANY processor runs, so
  // an automation replaying from a cold store can never dispatch to a command
  // whose handler is not yet subscribed. With one app per process this removes
  // boot ordering as a concern entirely.
  const processors = new Map<string, RunningProcessor>()
  const started: RunningProcessor[] = []
  for (const group of processorGroups.values()) {
    const running = runEventProcessor({
      processor: group.processor,
      handlers: group.handlers,
    })
    processors.set(group.processor.name, running)
    void running.start()
    started.push(running)
  }

  // ---- Report what the handlers were wired with -------------------------
  // Collected by identity and nothing else: several of each is legal, and the
  // object reported is the one the entry carried, outermost wrapper included,
  // because that is the one a caller would send on or append through.
  const eventStores = new Set<EventStore>()
  const commandBuses = new Set<CommandBus<any>>()
  const queryBuses = new Set<QueryBus<any>>()
  for (const entry of opts.commandHandlers ?? []) {
    if (entry.eventStore !== undefined) eventStores.add(entry.eventStore)
    commandBuses.add(entry.commandBus)
    queryBuses.add(entry.queryBus)
  }
  for (const entry of opts.queryHandlers ?? []) {
    if (entry.eventStore !== undefined) eventStores.add(entry.eventStore)
    queryBuses.add(entry.queryBus)
  }
  for (const entry of opts.eventHandlers ?? []) {
    if (entry.eventStore !== undefined) eventStores.add(entry.eventStore)
    eventStores.add(entry.processor.eventStore)
    commandBuses.add(entry.commandBus)
    queryBuses.add(entry.queryBus)
  }

  return {
    processors,
    // The sets hold exactly the objects `L` was read from; the checker cannot
    // follow a loop over a generic, so the element types are asserted here.
    eventStores: eventStores as ReadonlySet<any> as ReadonlySet<EventStoresOf<L>>,
    commandBuses: commandBuses as ReadonlySet<any> as ReadonlySet<CommandBusesOf<L>>,
    queryBuses: queryBuses as ReadonlySet<any> as ReadonlySet<QueryBusesOf<L>>,
    async stop() {
      await Promise.all(started.map((p) => p.stop()))
    },
  }
}
