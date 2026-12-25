# kronos-ts — SURFACE v2 (the frozen target)

The rules this surface is held to — every export must survive all of them:
- Core is only what cannot be a helper: task lifecycle, bus/store shapes,
  reference-following assembly, the DCB model. Everything else is a package
  of functions over public shapes that anybody could have written.
- Libraries export functions of ALL their real arguments; hosts write the
  arrows. No default-conjured delegates, no curried config-first factories.
- One function per seam; plurality is composed in function space by the host.
- Entries point at shared objects; records contain their own parts; the
  framework follows references and never counts. No module concept.
- Fields for order-free parameters of one algorithm; pipes only where order
  is real. A commuting pipeline stage is a lie.
- Parameter type expresses lifetime. Per-request data enters where the
  message is born (edge); per-handling via ctx; message-derivable via
  Intercept.
- One operation = a function type. A record of functions = shared state.
- THE THREE LAWS OF THE UNREPRESENTABLE. They are one idea said three ways, and
  every capability tier, demand and wrapper in this surface is an instance of
  them:
  1. CAPABILITIES LIVE IN TYPES. A thing that can do more is a thing whose TYPE
     says more, and the only way to acquire one is a function that ADDS it —
     `<T extends Base>(next: T, …) => T & Capability`. There is no flag, no
     option and no field a host can set to claim a capability the value does not
     have.
  2. DEMANDS ARE FLOORS. A consumer says the least it needs and never names an
     implementation: `CommandHandlerContext & ScheduleCapability`,
     never `PostgresEventStore`. A floor admits everything above it — so a
     demand narrows what may be WIRED without narrowing who may supply it, and
     adding a family never touches a consumer.
  3. PIPES PRESERVE. Same-seam wrappers are generic identity
     (`<T extends Base>(next: T, …) => T`); capability adders are additive
     intersections. A wrapper that collapses to the base LAUNDERS: the runtime
     object still delegates everything, but the type threw a capability away, so
     a demand rejects a configuration that works perfectly — which is worse than
     having no demand, because it cannot be fixed from the call site.
- And the sentence the three laws exist to serve: ANYTHING WIREABLE THAT WOULD
  DIE AT RUNTIME FOR A REASON THE COMPILER COULD HAVE STATED IS A BUG IN OUR
  TYPES, NOT IN THE USER'S CONFIG.
- Types ARE function signatures. The `interface` keyword appears nowhere: a
  shape is a `type` alias of function-signature fields, a single operation is
  a bare arrow, and `extends` is an intersection. Classes are Errors only —
  `instanceof` is the one thing a type alias cannot do. Everything with
  behaviour is a closure over its state, so the state is unreachable and the
  value is the whole contract.
- No "factory" naming, no one-field return records, no sentinels in
  signatures, no variadic behavior parameters, no ALS, no registration.

## Package layout
```
packages/core          ← merge of common + messaging + eventsourcing + modelling + app
packages/test
packages/rabbitmq · kronosdb · axon-server            (transports)
packages/postgres      (persistence — the one family; a query builder rides it as app code, not a subpath)
packages/otlp          ← replaces opentelemetry; zero @opentelemetry deps
```
The `extensions/` directory is gone; the concept is gone.

Inside `packages/core/src`, the folders are named for what things MEAN, not for
what they technically are. There is no `buses/`, no `handlers/`, no `stores/` —
those are the same three shapes repeated once per message kind, and filing by
shape scatters each kind's life across the tree. `kronos` takes THREE lists, and
each maps 1:1 onto an activity folder; `event-sourcing/` is the fourth folder and
takes no list, because what lives there is not behaviour to register but the log
and the state VALUES the handlers close over:
```
messaging/          what a message IS, before any kind picks it up. Imports from
                    NOTHING else.
                    messages.ts       ONE file: qualified names · metadata · the
                                      three message kinds · descriptors ·
                                      withNamespace. One subject, one address.
                    tag.ts · identifier.ts · serialized-error.ts   each stands alone
                    standard-schema.ts  the vendored StandardSchemaV1 contract
                    serialization/    serializer seam · json. ENCODING ONLY —
                                      no validating decorator, no registry.
                                      Room for a binary serializer.
unit-of-work/       the task lifecycle everything else runs inside
command-handling/   ← kronos({ commandHandlers })   bus · local-bus · send (BOTH
                    births: the edge verb and ctx.send) · handler · context ·
                    subscribe
query-handling/     ← kronos({ queryHandlers })     bus · local-bus · query (both
                    births) · handler · context · subscribe · subscription-query
                    · subscription-filter · emit-update
event-sourcing/     ← NO list. The log AND the folds over it, because state IS
                    sourcing: event-store · storage-engine · conditions ·
                    consistency-marker · dcb-query · tag-resolver · in-memory ·
                    state · load (BOTH reads — the folded `ctx.load` and the raw
                    `ctx.source`, which share the one piece of bookkeeping that
                    turns a read into an append condition) · append · repository
                    (which also holds the lazy per-site fold cache `ctx.load`
                    goes through) · snapshot (the fold's caching VOCABULARY:
                    what one cached fold is, when one is due, how an id joins a
                    key) · structural-fitness · in-memory-snapshotting-event-store
event-processing/   ← kronos({ eventHandlers })     handler · context ·
                    processor · running-processor · source · tracking-token ·
                    token-store · sequence · dead-lettering ·
                    dead-letter-queue · dead-letter-reprocessor ·
                    dead-letter-retry
event-scheduling/   events that have not happened yet, and the SECOND STORE TIER:
                    scheduler (the capability CONTRACT — ScheduleStoreCapability ·
                    ScheduleCapableEventStore · ScheduleToken · CancelResult) ·
                    schedule (the DEMAND — IfScheduleCapable · SuppliedScheduleCapability —
                    and the ctx verbs behind it) ·
                    in-memory-scheduling-event-store
interception/ · correlation/ · upcasting/ · validation/ · kronos.ts · index.ts
```
FOUR MECHANISMS. `Intercept` is `(message) => message` at the BUS
boundary; an `Upcast` is a step from one event descriptor to another, applied
at the LOG boundary; `correlation/` is
what a handling carries onward; `validation/` is what may CROSS a handling
boundary, inbound and out. None of them is part of `messaging/`, because a
mechanism is not vocabulary: `messaging/` says what a message IS, the others are
things you do to one.

THE LIST IS HONEST BECAUSE OF WHAT IS NOT ON IT. `snapshotting/` was the fifth,
and it is gone — not renamed, dissolved. A mechanism here is a WRAP-IN THAT
LIVES IN CORE and serves every backend the same way, and snapshotting cannot be
one: fusing a cache lookup into a read is a property of the STORE you are
reading from, and the store families live in their own packages. So it is a
CAPABILITY TIER, added by a per-family wrapper, and what stayed in core is only
the vocabulary the fold and the wrappers share — which belongs in
`event-sourcing/`, beside the fold that asks for it.

THERE ARE STILL FOUR MECHANISMS. What grew is the OTHER category: THE STORE-TIER
CATEGORY NOW HAS TWO MEMBERS — SNAPSHOTTING AND SCHEDULING — and naming it a
category rather than a special case is the point. Both are per-family wrappers
on the log, both are ADDITIVE, both are demanded through one `If…Capable` anchor
and offered through one conditional face on the context, and both compose in any
order with each other and with `upcastingEventStore`. Scheduling joined by the
same argument that moved snapshotting: an `EventScheduler` seam had three
implementations and every one of them had to be told which log to fire into —
the in-memory one took an `eventSink`, the postgres one an `eventStore` in its
config, and the KronosDB one existed only because the server appends the event
itself. Three spellings of "and this is the log" is the shape of a capability
that belongs ON the log. A third tier would be a third intersection member on
the context and nothing else would move.

A tag lives in `messaging/`, not `event-sourcing/`, because `event({ tags })` is
where one is written — declaring an event is message vocabulary, and the
sourcing side imports it rather than the other way round. The rule that settles
every such collision: `messaging/` is the bottom of the dependency order and
imports from no activity folder, so anything it needs is vocabulary and moves
down to it.

## @kronos-ts/core

```ts
// primitives
qn(ns, name): QualifiedName · type Metadata · emptyMetadata() · type Tag · tag(k, v)
generateIdentifier(): string · type SerializedError
AppendConditionError · isConflict(error) · UnavailableError · isUnavailable(error) · NoHandlerError · isNoHandler(error) · type FailureKind
  // THE ERROR CONTRACT: what every store throws, and every
  // bus carries back, for a caller that handles it differently. A conflict: the append's condition was violated,
  // nothing was written, load again and decide again. Stores throw the class (or a subclass with their own detail);
  // callers ask with the guard, which reads a `kind` field, because a second installed copy of core builds a class
  // the first's `instanceof` does not know. A remote bus keeps the kind: a handler's conflict on another instance
  // fails the caller's send or query as a conflict, carried as the protocol's own code (KronosDB KRONOS-2000, Axon
  // Server AXONIQ-4004 for commands and AXONIQ-2000 for queries) or as `SerializedError.kind` (RabbitMQ).
  // Unavailable: the store or bus could not serve the request now; retry later. An answer that never came may still
  // have landed. Transports with their own error classes give those the kind; KronosDB and Axon Server carry it as
  // their CONNECTION_FAILED code.
  // No handler: nothing handles the name, on this instance or any the bus reaches. Only the bus that dispatched a
  // message reports it; a handler's own nested no-handler reaches its caller without a kind.
type StandardSchemaV1 · type InferOutput<S>    // the VENDORED schema contract, types only

// SCHEMAS ARE STANDARD SCHEMA. Every payload/result/id constraint is
// `StandardSchemaV1`, so zod, valibot, arktype and anything else carrying a
// `~standard` property all work, and CORE DEPENDS ON NONE OF THEM — zod is out
// of `@kronos-ts/core`'s dependencies entirely. Inference is unchanged: a zod
// schema still gives a handler the exact object type it always did.

// ── task lifecycle: THE primitive ──────────────────────────────────────────
unitOfWork(clock?: () => number): UnitOfWork   // message-agnostic (AF5): a task's processing
                                               // clock ABSENT = system time (the null behaviour)
// THERE IS NO `Clock` TYPE. The arrow IS the contract — the same rule that
// leaves a unit-of-work factory spelled `() => UnitOfWork` and never named. A
// clock reads an INSTANT, epoch ms, the same unit `message.timestamp` carries;
// every seam that takes one writes `clock?: () => number` inline.
type UnitOfWork = {
  execute<R>(action: (uow: UnitOfWork) => Promise<R>): Promise<R>
  on(phase, action) · onPrepareCommit · onCommit · onAfterCommit · onError · whenComplete
  now(): number                                // THE task's instant — every message it births stamps from here
  readonly events: UoWEventBuffer · readonly stateCache: UoWStateCache
  readonly phase · readonly closed
}                    // PURE TASK LIFECYCLE. No transaction surface — adapters own
                     // theirs. No correlation either — see the correlation section.
// ONE CLOCK PER TASK. ctx.append / ctx.send / ctx.query / ctx.schedule all stamp
// `timestamp` from uow.now(); scheduleAfter measures its delay from it too. A test
// that freezes the clock freezes every timestamp under the task, uniformly.

// ── messages & descriptors ─────────────────────────────────────────────────
type CommandMessage · QueryMessage · EventMessage · SequencedEventMessage
// `timestamp?: number` on Message — UNSET MEANS NOT THROUGH A TASK YET. There is
// no `Unstamped<M>` and no `stamped()`: the concept was a type for a moment, not
// a thing a host holds. `EventMessage` narrows it back to REQUIRED, because a
// fact you can read has an instant. WHEN the instant is settled is unchanged —
// the bus fills it from uow.now(), a transport from system time at the wire,
// ctx.append at birth.
command({ name, payload, result? }) · query({ name, payload, result })
// A query always declares what it answers; a command may answer nothing.
event({ name, payload, tags?, version? })
is<D extends MessageDescriptor>(message: Message, descriptor: D): message is <the message type for D>
  // ONE guard, all three kinds: kinds equal AND qualified names equal AND — for
  // an EVENT, the only kind carrying a version on the message — versions equal.
  // Narrows the payload via InferOutput off the descriptor's own schema.
  // The same rule dispatches a stored event to a state's case and to an event
  // handler: a case or handler for X@2.0 is not handed X@1.0. Reading both is
  // one case or handler per version; an upcast lifts 1.0 to 2.0 before either.
  // tags: { key: (p) => string }  — record of extractors; keys ARE the tag keys
  // tags: { key: (payload, metadata) => string | string[] | undefined } — the only form;
  // keys ARE the tag keys, values fan out, an event's tags are a set
withNamespace(ns): { command, query, event }

// ── DCB queries: plain data, spec vocabulary ───────────────────────────────
type QueryItem  = { types?: ReadonlyArray<EventDescriptor | QualifiedName | string>; tags?: Record<string, string> }
type EventQuery = QueryItem | ReadonlyArray<QueryItem>      // items OR · tags ALL-of · types ANY-of

// ── buses: shapes + local segments ─────────────────────────────────────────
type CommandBus<U extends UnitOfWork = UnitOfWork> = {
  dispatch(m: CommandMessage): Promise<unknown>   // `timestamp` may still be unset
  subscribe(name, handler: (m: CommandMessage, uow: U) => Promise<unknown>): void
}
type QueryBus<U extends UnitOfWork = UnitOfWork> = { query(m, uow?); subscribe(name, (m, uow: U) => …) }
//   TWO members. Live updates are THE THIRD CAPABILITY TIER — the first on a
//   bus — added the way snapshotting and scheduling are added to a log:
type SubscriptionBusCapability = { subscriptionQuery · subscribeToUpdates · emitUpdate · completeSubscription · completeSubscriptionExceptionally }
type SubscriptionCapableQueryBus<U> = QueryBus<U> & SubscriptionBusCapability
//   IfSubscriptionCapable<Q, Capable, Bare> is THE anchor (query-handling/bus.ts);
//   SuppliedSubscriptionCapability<Q> derives ctx.emitUpdate from it — structurally ABSENT on a
//   context whose entry wired a bus that never claimed the tier.
type SubscriptionCapability = { emitUpdate }   // ← WHAT A HANDLER WRITES, and all it writes:
//   `ctx: EventHandlerContext & SubscriptionCapability`. A DEMAND NAMES ONLY WHAT IT USES —
//   type parameters are POSITIONAL, so annotating the bus would restate the log the
//   handler had no opinion about. Parameters are the SUPPLY side (the entry threads
//   its bus and log in); intersections are the DEMAND side. Same as the persistence
//   faces (`PostgresCapability`), and the refusal is identical either way. localQueryBus
//   offers the tier natively; kronosdb/axon-server/rabbitmq offer it
//   server- or broker-mediated; a custom bus writes TWO functions or claims it.
//   The subscriptionQuery EDGE VERB demands SubscriptionCapableQueryBus.
localCommandBus<U extends UnitOfWork = UnitOfWork>(unitOfWork: () => U): CommandBus<U>
localQueryBus  <U extends UnitOfWork = UnitOfWork>(unitOfWork: () => U): QueryBus<U>
// `U` is WHAT THE FACTORY MINTS, threaded to the handler's `ctx.unitOfWork`. It
// defaults everywhere, so uncorrelated, unadapted code never writes it. It is
// COVARIANT: a `CommandBus<CorrelatingUnitOfWork>` satisfies a plain
// `CommandBus` slot, and a plain bus does NOT satisfy a correlating one. That
// asymmetry IS the conditional compile error — see the correlation section.
// EDGE DISPATCH IS WHERE THE INSTANT IS SETTLED: the verb builds the message with
// no timestamp, the bus mints the unit of work and fills it from uow.now(). A
// nested query takes the instant of the task it joins. A transport, having no
// task, uses system time at the wire. A message `localFirst…Bus` hands to the
// local bus goes untouched, so the task that handles it supplies the instant.

// ── interception: one seam, one function ───────────────────────────────────
type Intercept<M extends Message = Message> = (message: M) => M
interceptingCommandBus<U>(bus: CommandBus<U>, intercept: Intercept<CommandMessage>): CommandBus<U>
interceptingQueryBus  <U>(bus: QueryBus<U>,   intercept: Intercept<QueryMessage>):   QueryBus<U>

// ── local first: a co-located handler answers without the transport ────────
localFirstCommandBus(next: B, local: CommandBus): B   // a command subscribed through it goes to `local`
localFirstQueryBus  (next: B, local: QueryBus):   B   // likewise for `query`; subscription queries go to `next`
//   const local = localQueryBus(unitOfWork)
//   interceptingQueryBus(localFirstQueryBus(kronosDbQueryBus(local, kdb), local), correlation)
// `local` is the bus the transport subscribes handlers on. Interception goes
// outside, so both branches are intercepted. Work handed to `local` is local
// work: a transport's shutdown, request limits and timeouts do not cover it.

// ── upcasting ──────────────────────────────────────────────────────────────
// Events stored under an outdated descriptor are handed out as a newer one.
// The log is never rewritten.
type Upcast = { from: EventDescriptor, to: EventDescriptor, map: (payload, event) => payload }
upcast(from, to, map): Upcast
upcastingEventStore(next: EventStore, upcasts: ReadonlyArray<Upcast>): EventStore
// Declare the outdated version as a descriptor of its own; `map` is typed by
// both. The two descriptors may differ in version, in name, or in both. An
// event goes through every step that applies, so 1 → 2 and 2 → 3 take a stored
// version 1 to version 3. One upcast per `from` descriptor.
//   upcastingEventStore(store, [upcast(CourseCreatedV1, CourseCreated, (p) => ({ ...p, capacity: 30 }))])
// Where a read, a stream or an append condition names a type, the log is asked
// for it and for every name an upcast to it is declared from.
// Commands and queries need nothing here: a message crossing versions at a BUS
// is what `Intercept` already is. Only events are kept.

// ── snapshotting: NOT A MECHANISM. A CAPABILITY TIER ON THE LOG ───────────
// THE BASE `EventStore` MENTIONS SNAPSHOTS NOWHERE, and it is COMPLETE without
// them: a log you can source, append, stream and subscribe to is everything the
// DCB model needs, and most well-designed projects never need one line more.
// If snapshotting exists at all it exists ON THE EVENT STORE, added by WRAPPING
// one — which is why there is no seam, no `snapshotStore` field, and nothing a
// host can wire half of.
type SnapshotStoreCapability = {          // what a wrapper ADDS; the read is already
  storeSnapshot(key: string, snapshot: Snapshot, uow?: UnitOfWork): Promise<void>
}                                    // in `source()`, via `condition.snapshot`
type SnapshotCapableEventStore = EventStore & SnapshotStoreCapability
type Snapshot = { state: unknown; position: bigint }        // TWO fields. No version.
snapshotIdentifier(id: unknown): string                 // the id flattening a cached state's key uses
matchesInitialStructure(specimen, candidate): boolean   // the safety net
snapshot(state, key, when): State<Id, S, true>          // a cached state; the state passed in is untouched
type SnapshotPolicy = (result: EvolutionResult) => boolean
afterEvents(n) · whenSourcingTimeExceeds(ms)            // the POLICY is a predicate; combine with ||
//
// FOUR WRAPPERS, ONE PER FAMILY, and each is ADDITIVE — `E` in, `E & SnapshotStoreCapability`
// out, so nothing the inner store carried is thrown away:
//   inMemorySnapshottingEventStore(next)                                 // core
//   postgresSnapshottingEventStore(next, pg, serializer)             // ONE round trip
//   kronosDbSnapshottingEventStore(next, kdb, context)                   // ONE fused call — see its section
//   axonServerSnapshottingEventStore(next, conn, context)                // two, client-side
// Postgres fuses the lookup into its own query because it holds the CONNECTION;
// the others fuse client-side because a wire is in the way. That is a difference
// in what a wrapper can REACH, not in what the capability MEANS, and a server
// that grows a fused RPC changes one function body and no host's code.
//
// NO CONTEXT CAPABILITY — and that is the headline. Snapshotting is a STORE
// tier: a handler has nothing new to call, so nothing on any context names it.
// `snapshot(state, key, when)` says a state wants caching, the wrapped log serves it
// through `ctx.load`, and a handler's signature is the bare context:
//
//   const Course = snapshot(state({ … }), "course-v1", afterEvents(100))
//   commandHandler(Open, async (m, ctx: CommandHandlerContext) => {
//     await ctx.load(Course, id)     // the wired log decides; the handler names nothing
//   })
//
// A policy loaded through a log that was never wrapped is refused at RUNTIME,
// loudly, on the first load in any test that runs the handler
// (`capableOrThrow` in `repository.ts`), naming the wrapper. That replaced a
// compile-time demand keyed on the handler's DECLARED store parameter, which
// forced every handler loading a cached state to spell
// `CommandHandlerContext<SnapshotCapableEventStore>` — the positional-parameter
// contamination the bus tier's rule forbids. Same argument that deleted the
// family brand: a check that catches some of a problem and contaminates every
// signature loses to a runtime throw that catches all of it.
//
// THE RULE THIS SETTLED: A CONTEXT CAPABILITY EXISTS ONLY WHEN A HANDLER HAS
// SOMETHING NEW TO CALL. Additive only — no overloads on existing members. A
// tier that is fully served by wiring the store underneath is a store tier and
// the handler never hears of it. `ctx.source` has ONE signature everywhere.
//
// THE RAW LAYER IS THE CAPABILITY; snapshot() IS SUGAR OVER IT. Two primitives, off
// ONE object, and everything else here is those two with the key composition and
// the policy written for you:
//
//   const key = `course-v1:${courseId}`
//   const { snapshot, events, marker } = await eventStore.source(sourcingCondition(query, undefined, { key }))
//   const state = events.reduce(fold, snapshot?.state as S ?? initial)
//   if (events.length > 100) await eventStore.storeSnapshot(key, { state, position: marker.position })
//
// This is the STORE layer — what the repository behind ctx.load runs. The key,
// the fold, judging the cached value, and the `if` that IS the policy.
// `marker.position` is the consistency marker the read reached — what the new
// entry records as its own. Both primitives are MEMBERS OF THE LOG, so there is
// deliberately NO `ctx` capability for either.
//
// THE KEY IS YOURS. A snapshot is filed under a STRING YOU WROTE — nothing is
// derived from your code and nothing is hashed. Which makes invalidation one
// sentence: CHANGED THE FOLD'S MEANING? CHANGE THE KEY. Rename "course-v1" to
// "course-v2" and every old entry is unreachable in the same instant, with no
// migration, backfill or version column. User-space, greppable, reviewable —
// and there is NO automatic rotation, which is the point: deciding when two
// folds are the same fold is a judgement about MEANING, and meaning is not
// derivable.
//
// THE STRATEGY IS SAID ON THE CONDITION, which is what lets ONE address serve
// every family:
//   type SourcingCondition = { query; start?; snapshot?: SnapshotKey }
//   type SnapshotKey       = { key: string }        // ONE user-composed string
//   type SourcingResult    = { events; marker; snapshot?: Snapshot }
// A bare `ctx.source(query)` sets none and reads the whole history, exactly as
// it always did. A log that was never wrapped IGNORES the key and sources in
// full, which is still correct — just not accelerated, and now not reachable by
// accident either.
//
// FUSING DOES NOT NARROW THE APPEND CONDITION. It narrows which EVENTS come
// back, not what was READ: both reads record the same query and the same marker
// on the task, so a fold seeded from a snapshot has exactly the DCB guarantee a
// full replay has.
//
// THE LEADING SNAPSHOT IS NOT AN EVENT. `SourcingResult.snapshot` is its own
// field, never a synthetic first element of `events`: an event is a fact with a
// name and a version and tags, and every reader of `events` is entitled to
// treat it as one. The repository starts from `snapshot.state` instead of
// `initial(id)` when it is there AND still fits.
//
// THE READ IS THE STORE'S; THE WRITE IS THE FOLD'S. `eventSourcedRepository`
// calls `storeSnapshot({ state, position })` when the policy fires — not because
// core knows an optimization, but because the thing being cached is the fold's
// own output at the fold's own position, and nobody else is holding both. A
// wrapper on the read path sees events go past, not the state they add up to.
// Fire-and-forget, failure swallowed: a cache write that could fail a load would
// make the cache load-bearing.
//
// SNAPSHOTS HAVE NO VERSIONS. Versioning is aggregate-era thinking: it assumes
// an ARTIFACT with a lineage to track across deploys. There is none here — a
// snapshot is a cache of ONE WAY OF FOLDING ONE QUERY, and a fold is a
// FUNCTION, not data. So there is no version column, no schema and no
// migration: there is a key you chose, and you change it when you mean to.
//
// STRUCTURAL FITNESS IS A SAFETY NET, NOT A SECOND KEY. The key is the gate
// that handles MEANING and nothing here second-guesses it. This guards the
// layer BELOW the fold: storage corruption, serializer drift, and shape drift
// you did not think of as a change of meaning. The specimen is `initial(id)` —
// free, always current, and a VALUE: no code is inspected. What it cannot catch
// is a change that keeps the structure and changes the meaning (cents to
// dollars is `number` either way) — THAT IS WHAT THE KEY IS FOR. Unfit ⇒
// DISCARD SILENTLY, replay in full, and the policy writes a fresh entry. At the
// raw layer there is no such check: fitness is your fold's judgement.
//
// A CACHE IS NEVER LOAD-BEARING. Miss, unfit entry, or an outright throw from
// the cache: all three fall back to full sourcing, silently.
//
// Composed with upcasting, the documented order is UPCASTING OUTERMOST:
//   upcastingEventStore(postgresSnapshottingEventStore(store, pg, serializer), upcasts)
// The snapshot layer decides WHICH events are read; the upcast layer decides
// what each of them means. Both wrappers are capability-preserving, so BOTH
// orders keep BOTH capabilities in the type — the order is a semantic
// preference, never a typing constraint.

// ── scheduling: THE SECOND CAPABILITY TIER ON THE LOG ──────────────────────
// AN EVENT THAT HAS NOT HAPPENED YET IS STILL AN EVENT, and where it lands when
// its time comes is the LOG. So scheduling is not a seam beside the store, it is
// a tier ON it — added by wrapping, exactly like snapshotting, and demanded
// through the same construction.
type ScheduleStoreCapability = {            // what a wrapper ADDS. TWO members, because
  schedule(event: EventMessage, at: Date, uow?: UnitOfWork): Promise<ScheduleToken>
  cancelSchedule(token: ScheduleToken, uow?: UnitOfWork): Promise<CancelResult>
}                                      // neither half was in EventStore's shape already
type ScheduleCapableEventStore = EventStore & ScheduleStoreCapability
type ScheduleToken  = { id: string }   // opaque; PERSIST IT if you mean to cancel
type CancelResult   = { kind: "cancelled" | "already-appended" | "not-found" }
  // THREE OUTCOMES, AS NEWS RATHER THAN THROWS. Compensating for a deadline that
  // fired first is a branch, not an exception, and every family answers in the
  // same three words so it is written once.
//
// THREE WRAPPERS, ONE PER FAMILY THAT HAS ONE, each ADDITIVE — `E` in,
// `E & ScheduleStoreCapability` out:
//   inMemorySchedulingEventStore(next, { clock? }?)                        // core; Map + setTimeout
//   postgresSchedulingEventStore(next, pg, unitOfWork)   // table + polling worker; tuned by polling(s, ms) and batched(s, n)
//   kronosDbSchedulingEventStore(next, kdb)                                // SERVER-SIDE; no timer here
// Each also adds what only IT can promise, under its own name so a composed
// store carries them without collision: `stopScheduling()` on the in-memory
// tier, `startScheduling()`/`stopScheduling()` on postgres, `listSchedules()` on
// KronosDB. Those are NOT in the capability — a capability is what every member
// of the tier can honestly answer.
//
// AXON SERVER HAS NO WRAPPER, and the absence is deliberate rather than an
// oversight: the generated protobuf carries a `DcbEventScheduler` service, but
// this package never built a client for it — no channel, no service definition,
// nothing in `connection.ts`. There was no scheduler to absorb, and inventing
// one here would be new functionality wearing a refactor's clothes.
//
// KRONOSDB IS THE ODD FAMILY OUT, and the tier makes it visible instead of
// hiding it: its schedules ALREADY RIDE THE KRONOSDB LOG, server-side, so the
// wrapper holds no table, no timer and no poller — and it does NOT join the
// caller's transaction, because the server owns the schedule the instant it is
// told. A handling that arms one and then throws HAS armed it. That was true of
// the standalone scheduler this absorbs; it is now written on the same object as
// the log, where a reader comparing the three families can see it.
//
// THE COMPILE-TIME DEMAND, and it is the mirror of snapshotting's:
//   IfScheduleCapable<E, Capable, Bare>       // THE anchor, in event-scheduling/schedule.ts
//   SuppliedScheduleCapability<E> = IfScheduleCapable<E, { schedule; scheduleAfter; cancelSchedule }, unknown>
// Contexts intersect it, so against a bare log the three verbs are structurally
// ABSENT — "Property 'schedule' does not exist on type 'CommandHandlerContext'" at the
// call site, rather than `throw new Error("No event scheduler configured")` on
// the first deadline anybody armed in production.
//
//   eventHandler(OrderPlaced, async (m, ctx: EventHandlerContext) => {
//     await ctx.scheduleAfter(PaymentTimedOut, { orderId }, 900_000)   // ✗ property does not exist
//   })
//
//   eventHandler(OrderPlaced, async (m, ctx: EventHandlerContext<ScheduleCapableEventStore>) => {
//     await ctx.scheduleAfter(PaymentTimedOut, { orderId }, 900_000)   // ✓ and the entry's log must be wrapped
//   })
//
// THIS IS THE STORE TIER THAT REACHES A CONTEXT. A handler has three new
// members to call, so there is a capability (`ScheduleCapability`) and a
// supply-side conditional (`SuppliedScheduleCapability<E>`) deciding whether the
// entry's log provides it. Snapshotting, the other store tier, adds nothing a
// handler calls and has no context capability at all.
//
// NOTHING RUNS: the demand is erased, and the only runtime trace is one
// defensive assert for JavaScript callers, whose message names the CAPABILITY
// and the wrapper PATTERN (`<family>SchedulingEventStore(store, …)`) rather than
// any one family — core does not know which one this host chose.
//
// THE THREE VERBS ARE UNCHANGED where they exist: `ctx.schedule(d, p, at, md?)`,
// `ctx.scheduleAfter(d, p, delayMs, md?)` — the delay measured from `uow.now()`,
// so a frozen clock gives a predictable fire time — and
// `ctx.cancelSchedule(token)`. What changed is where the capability comes from.

// ── correlation: THE FUNCTIONS YOU WRAP IN ─────────────────────────────────
// Correlation is the CARRYING MECHANISM — metadata jumping from the message a
// handler is handling onto every message that handling births, and on down the
// chain. The correlationId/causationId pair is the DEFAULT CARGO of that
// mechanism, not the mechanism itself.
correlating(uow: UnitOfWork): CorrelatingUnitOfWork     // a task that carries a map
type CorrelatingUnitOfWork = ReturnType<typeof correlating>   // DERIVED, never hand-written
  // + correlationData(): Record<string, string>
  // + attachCorrelationData(partial: Record<string, string>): void
correlatingHandler(next, from: (message: Message) => Metadata): next   // the wrapper
correlation: Intercept        // the EDGE intercept: correlationId ?? identifier ·
                              // causationId ?? identifier (SEEDS ROOTS ONLY — a
                              // wrapped handler re-stamps causation per hop)

// `from` is REQUIRED and never defaulted OR shipped: the mechanism has no
// opinion about what is worth carrying, and even the id pair is the host's two
// lines (DOCUMENTED, not exported — it teaches the mechanism):
//   const correlationFrom = (parent: Message): Metadata => ({
//     correlationId: String(parent.metadata.correlationId ?? parent.identifier),
//     causationId: String(parent.identifier),          // causation = the parent, ALWAYS
//   })
// Compose more cargo by composing a FUNCTION:
//   correlatingHandler(h.handler, (m) => ({ ...correlationFrom(m), actor: String(m.metadata.actor) }))
//
// THE BOOTSTRAP IDIOM — two lines, and the compiler ties them together:
//   const uow = () => correlating(unitOfWork(clock))
//   kronos({ commandHandlers: handlers
//     .map((h) => ({ ...h, handler: correlatingHandler(h.handler, correlationFrom) }))
//     .map((h) => ({ ...h, commandBus: localCommandBus(uow), queryBus, eventStore })) })
//
// OPT-IN, WITH A CONDITIONAL DEMAND — MADE ON THE WRAPPER'S OUTPUT. The handler
// names no task: `correlatingHandler(h)` takes any `(m, ctx: C) => R` and gives
// back `(m, ctx: C & { unitOfWork: CorrelatingUnitOfWork }) => R`, so wiring it
// against a bus or processor built from a bare `() => unitOfWork()` is a COMPILE
// ERROR at the entry, and the handler file never knew. Carrying is done TO a
// handling; a handler writes `U` only if it reaches for the map itself. Wrap
// neither and the concept appears nowhere in your types. The demand exists only for the
// hosts that composed one — an unconditional demand would propagate
// contravariantly through every transport, which is why the previous attempt
// (correlation hardcoded into ctx and the bus signatures) was reverted.

// ── edge verbs: build the message, dispatch it. Nothing named "gateway". ───
send(bus: CommandBus, descriptor, payload, metadata?): Promise<Result>
query(bus: QueryBus, descriptor, payload, metadata?): Promise<Result>
subscriptionQuery(bus: QueryBus, descriptor, payload, metadata?): SubscriptionQueryResult
// THEY ARE UNCLOSED ON PURPOSE, and the host closes them out ONCE (documented,
// not exported — it is two lines and they are the host's two lines):
//   export const dispatch = (d, payload, actor) => send(commandBus, d, validate(d, payload), { actor })
//   export const ask      = (d, payload, actor) => query(queryBus, d, validate(d, payload), { actor })
// Controllers never see the unclosed verb, so validation and per-request
// metadata are one visible decision in one file. The edge can await, so an
// asynchronous schema is at home here.

// ── handlers: three contexts (the safety), one definition shape ────────────
commandHandler(descriptor, (message, ctx: CommandHandlerContext) => result)
queryHandler(descriptor,  (message, ctx: QueryHandlerContext) => result)
eventHandler(descriptor,  (message, ctx: EventHandlerContext) => void)
// A HOST NAMES ITS OWN CONTEXT ONCE and every handler writes that one word:
//   type CmdCtx = CommandHandlerContext & ScheduleCapability & SubscriptionCapability & PostgresCapability
// The app's floor lives on ONE line — add a tier and no handler is edited. NO
// TYPE PARAMETERS IN SLICE CODE: a demand is a capability intersected onto the
// base, never a store or bus named positionally. There are no per-package
// `<Pkg><Kind>Context` aliases; this one line is what they were a worse
// spelling of. Keep it a FLOOR: name capabilities, never a concrete store or bus.
//
// ONE NAMING RULE. `<Tier>Capability` is what a handler intersects on ctx
// (`ScheduleCapability`, `SubscriptionCapability`, `PostgresCapability`).
// `<Tier>StoreCapability` / `<Tier>BusCapability` is what a wrapper adds to a
// store or bus (`SnapshotStoreCapability`, `ScheduleStoreCapability`,
// `SubscriptionBusCapability`). `<Tier>Capable<Thing>` is the alias a
// composition root wires. Snapshotting has only the store half.
type EventHandlerContext<E extends EventStore = EventStore, Q extends QueryBus = QueryBus, U extends UnitOfWork = UnitOfWork> =
  { load · source · send · query · isReplay · unitOfWork: U }
  & SuppliedScheduleCapability<E> & SuppliedSubscriptionCapability<Q>   // ← the tiers that reach a context
type CommandHandlerContext<E, Q, U> = EventHandlerContext<E, Q, U> & { append }  // the atomic decide-append boundary
type QueryHandlerContext<U> = { load · source · query · unitOfWork: U }
  // A query handling cannot schedule at any tier — a read gives birth to nothing — and
  // no tier reaches it, so it has no store parameter at all.
  // `E` AND `Q` ARE THE SUPPLY SIDE, written by the ENTRY, never by a handler: the
  // composition root threads its real log and bus through the subscribe glue, the
  // conditionals resolve, and assignability of the supplied context to the demanded
  // intersection is the whole check. `U` is the task, minted by a bus or processor, and a
  // handler names it only when it reaches for the task directly. Buses never carry a
  // store; entries carry both.

// ── the two reads: state() derives, ctx.source lets you write ──────────────
ctx.source(query: EventQuery): Promise<ReadonlyArray<EventMessage>>
  // ONE SIGNATURE, on every context, whatever the log can do. The fused read a
  // snapshotting store serves is consumed by the repository behind `ctx.load`.
  // THE RAW LAYER — you write the query, you run the fold, the append condition still holds.
  // The read is recorded on the task exactly as `ctx.load`'s is, so a hand-rolled `is()` +
  // `reduce` gets the identical DCB guarantee a decision state gets. Declaring `types`
  // narrows the conflict window; omitting it is legal and widens it — that narrowing is one
  // of the things `state()`'s derivation was doing for you.
  //
  // THE PLAIN CALL IS UNCHANGED — an events array, exactly as before. WITH A SNAPSHOT KEY
  // it is the FUSED read: the latest entry filed under that EXPLICIT string, plus only the
  // events after its position (full history + `undefined` on a miss). `position` is the
  // consistency marker the read reached — what a snapshot you write from this fold records
  // as its own. Sourcing is recorded IDENTICALLY either way, so the append condition holds
  // unchanged: fusing narrows which EVENTS come back, not what was READ. Served through the
  // same `SourcingCondition.snapshot` path a wrapped store serves — see snapshotting above.
  // THIS PLUS `eventStore.storeSnapshot(key, …)` IS THE WHOLE CAPABILITY, and BOTH halves
  // come off the ONE object the entry already carries; `snapshot(state, key, when)` is those four
  // lines with the key composition and the policy written for you.

// EVERY BIRTH VERB TAKES A TRAILING `metadata?`, mirroring the edge verbs:
//   ctx.send(descriptor, payload, metadata?)      ctx.append(descriptor, payload, metadata?)
//   ctx.query(descriptor, payload, metadata?)     ctx.append([[D, p, metadata?], …])
//   ctx.schedule(d, p, at, metadata?)             ctx.scheduleAfter(d, p, delayMs, metadata?)
// A birth's metadata is EXACTLY that argument. ctx carries NOTHING over from the
// message being handled — carrying is a policy, and a policy belongs to a host.
// `correlatingHandler` is the mechanism, and this parameter is where it injects.

// ── event delivery: tracked only; the processor is a value ────────────────
type Sequence = (event: EventMessage) => string    // TOTAL — (e) => e.identifier = own sequence = no constraint
//   by a payload field, written out: (e) => (e.payload as { accountId?: string }).accountId ?? e.identifier
eventProcessor<U extends UnitOfWork = UnitOfWork, S extends EventStore = EventStore>(
  name: string, eventStore: S, tokenStore: TokenStore<U>, unitOfWork: () => U,   // constitutive, positional
): EventProcessor<U, S>       // `U` is read off the factory and threads to the event handler's ctx.unitOfWork;
                              // `S` is the log's own type, kept so the app reports it whole (`App.eventStores`)
// WHAT A PROCESSOR ASKS OF ITS LOG. It opens its stream with the union of its
// handlers' event types as the query, and a store that can filter (KronosDB on the
// server, Postgres in its WHERE clause) sends nothing else. The query is a
// REQUEST: an event nobody handles is still dropped on arrival, so a store that
// ignores it is only slower. A filtered stream may also say how far it has looked
// (`MessageStream.progressToken`, optional; KronosDB's Progress frame, the
// in-memory and Postgres stores' own account) and the processor stores that as its
// token when it has nothing to do — otherwise a processor of rare events sits at
// its last match, a restart reads the quiet stretch again, a monitor sees it
// behind forever, and a replay whose last events are quiet never ends.
// UNWRAPPED, a batch is one event at the head and up to 1000 BEHIND it (replaying,
// or short of where the log ended when it started, or its last batch left events
// waiting); `batched(p, n)` makes it up to n in both. The retry of a failed batch is
// one event at a time until the token is past the failure, so a poison event ends
// up alone. THE BOUND IS MEMORY:
// the batch is held decoded until it commits, and the stream reads ahead that far
// (`StreamingCondition.readAhead`).
// THE PROCESSOR IS WHERE THE COMPILER MEETS THE FACTORY AND THE STORES, and it
// now enforces TWO things it used to discover at boot:
//   1. A DEAD-LETTER QUEUE IMPLIES SEQUENCES. `deadLettering(p, queue, sequenceOf)`
//      takes them as an argument, so a queue without them cannot be written. (It
//      used to be a demand on a config object, and before that a throw at boot.)
//   2. NO MIXING PERSISTENCE FAMILIES — enforced by the STORES, not by a type
//      here: a token store or DLQ handed a task carrying no transaction of its
//      own throws, naming the factory to build `unitOfWork` with. See the
//      persistence section for why that beats the brand it replaced.
type EventProcessor<U, S> · RunningProcessor · EventProcessorStatus · SegmentStatus
// WHAT A PROCESSOR DOES WITH ITS BATCH, said as functions over the value. Each
// returns a new value; the host composes them with whatever `pipe` it uses.
batched(p, size: number): EventProcessor<U>                     // up to `size` READY events a batch, head and behind alike
polling(p, ms: number): EventProcessor<U>                       // look again every `ms` when idle (default 500); base of the retry delay
//   `batched` and `polling` take anything with the field they set, so they tune a
//   store's polling worker the same way: polling(batched(postgresSchedulingEventStore(…), 200), 250)
concurrent(p: P, sequenceOf: Sequence): P                       // the batch's sequences side by side; one sequence in log order
deadLettering(p: P, queue: SequencedDeadLetterQueue<U>, sequenceOf: Sequence, laneOf?: Sequence): P & { deadLetterQueue, sequence }   // park per sequence, or per lane within it
retrying(p: P, delay: RetryDelay): P                            // the processor replays a parked lane itself when it is due
segmented(p: P, count: number, sequenceOf: Sequence): P         // start as `count` segments (a power of two)
//   all six are generic identity over the processor value (`P extends EventProcessor`), so its log's type survives them
//   `deadLettering` also says in its type that the processor now parks, and `retrying` takes only that:
//   retrying a processor without a queue does not compile, wherever the other wrappers sit
//   pipe(eventProcessor(name, eventStore, tokenStore, unitOfWork), (p) => batched(p, 1000), (p) => concurrent(p, byAccount))
// A SEQUENCE IS ORDERED, SEQUENCES ARE NOT. Without `concurrent` the processor
// hands over one event at a time in log order, whatever the sequences say. With it,
// every handler on that processor runs concurrently across sequences, so a handler
// touches only what belongs to its event's sequence. The batch is still ONE unit of
// work: without a queue a failure fails it once every sequence has SETTLED (the
// others are running against its transaction); with a queue the failing sequence
// parks and the rest commit. `concurrent`, `deadLettering` and `segmented` must be
// given the SAME function — a sequence running beside another cannot be parked behind
// it, and one spread over two segments loses its order — and a second wrapper with
// another function throws. `ctx.isReplay()` is fixed per event.
// A PROCESSOR IS SEGMENTS, each with its own token row and CLAIM. Unwrapped, one
// segment: one node handles it, the others wait. `segmented` starts it as `count`,
// an event's segment decided by hashing its sequence id. A node claims every free
// segment on start and every half claim timeout (5 s) after, renews what it holds,
// releases on stop; every token write is FENCED on the claim, so a node that lost
// one fails its batch — handlers' writes included — instead of writing over the
// new holder. The segments a node holds share ONE read of the log. Balancing and
// scaling are NOT HERE: the controls are on the running processor, and whoever
// operates the system decides when to call them.
// A PARKED LANE IS RETRIED BY ITS PROCESSOR, when it is wrapped in `retrying`.
type RetryDelay = (attempts: number, cause: Error, event: EventMessage) => number   // ms until the next attempt
exponentialBackoff(initialMs: number, maxMs: number): RetryDelay   // doubles to the cap, ±25%
// `delay` is asked on every failure, live and replayed, with the error just
// thrown. The running processor wakes for the EARLIEST parked event that is due
// — no interval — replays the due lanes of the segments this node holds, once
// each, and sleeps; never more often than the polling interval, and it looks at
// least once a minute. It DELAYS AND NOTHING ELSE: nothing is evicted, and there
// is no answer that stops a lane (a delay that is not a finite number ≥ 0 throws
// and fails the batch). The state is `diagnostics.backoff = { attempts, retryAt }`
// on the letter. `reprocessDeadLetters` replays a lane at once, whatever its
// delay says. A letter also records `replay: true` when its event was delivered
// as a replay of the log, and `ctx.isReplay()` says so when the letter is replayed.
// BUFFERING IS NOT HERE. A projection that folds a batch in memory and writes it
// once is app code over the batch's unit of work: a repository on `ctx`, its write
// in `onPrepareCommit`, which runs before the token is stored. With `concurrent`,
// the `get`s of a batch arrive together and can be read in one statement.

// ── assembly: three lists. Nothing else. ──────────────────────────────────
kronos<U extends UnitOfWork = UnitOfWork>({
  commandHandlers?: ReadonlyArray<CommandHandlerEntry<U>>,   // handler ctx, commandBus, queryBus all keyed on U
  queryHandlers?:   ReadonlyArray<QueryHandlerEntry<U>>,
  eventHandlers?:   ReadonlyArray<EventHandlerEntry<U>>,     // …and the processor too
}): App<S, C, Q>                // S, C, Q read off what the entries (and their processors) carry
// THREE, because `kronos` registers BEHAVIOUR and a state is DATA. There is no
// `states` list, no `StateEntry` and no `StateOptions`: `ctx.load(Course, id)`
// names the state at the call site and takes the log off the entry's site, and
// the repository for that pair is built on first use and remembered in a weak
// per-store cache. Losing the cache costs a rebuild; losing a registry used to
// cost everything.
// The entry types are what tie a handler's demand to the infrastructure it is
// wired against: one `U` per app, inferred, defaulting to the bare UnitOfWork.
// A correlatingHandler-wrapped handler + a bare bus = a compile error naming
// the field that disagrees.
// THERE IS NO `eventScheduler` FIELD. There is no scheduler seam left to put on
// one: scheduling is a tier on the entry's `eventStore`, so which log an
// automation arms a deadline in is the same deployment fact as which log it
// reads, said once. A site that can schedule is a site whose log was wrapped.
type App<S extends EventStore, C extends CommandBus, Q extends QueryBus> = {
  processors: ReadonlyMap<string, RunningProcessor>
  eventStores: ReadonlySet<S>      // every entry's `eventStore` and every processor's, by identity
  commandBuses: ReadonlySet<C>     // every entry's `commandBus`, by identity
  queryBuses: ReadonlySet<Q>       // every entry's `queryBus`, by identity
  stop(): Promise<void>
}
// WHAT THE HANDLERS WERE WIRED WITH, for code that is handed only the app (a test
// fixture, an edge that would rather take one object). Collected by OBJECT
// IDENTITY, first met first; the object reported is the one the entry carried,
// outermost wrapper included, because that is the one you would send on. Two
// modules wrapping one bus differently report two buses. Several of each is legal
// and no boot error: a module may share some infrastructure and keep some private.
// The TYPES are kept: each member is the store or bus with every capability its
// wrapper claimed (a union when entries carry different ones), and an absent list
// contributes `never`. Grabbing a bus where you built it stays the normal way.
// grouping: processors by NAME (the durable identity — tokens persist by name
// across restarts). Same name + equal config ⇒ one delivery; same name +
// conflicting config ⇒ boot error. Stores are not grouped at all any more —
// entries naming one `eventStore` OBJECT share its folds because the lazy cache
// is keyed on that object, which nobody had to declare.
// boot errors name the entry: missing eventStore, missing processor, processor field conflicts
// app.processors.get(name)!.resetTokens(from?, reset?: (uow) => …) — stopped first, started
// after. The replay runs up to where the processor HAD GOT TO, not the head: an event
// it was never handed is not a replay. Reset to where it is or past it, or before it
// ever ran, and nothing is replayed. `reset` runs in the unit of work that stores the
// new token, so clearing the projection and the reset commit together; it throws, and
// neither happens. The replay is stored with the token and survives a restart.
// Every segment is reset; a segment another node holds refuses it.
// .segments() — what this node holds · .releaseSegment(id, forMs?) — let another
// node claim it · .splitSegment(id) · .mergeSegment(id) — this node must hold, or be
// able to claim, what it changes. A merged segment reads from the half that was
// behind and passes over what the other half had already handled.

// ── decision models ────────────────────────────────────────────────────────
state({ id, tags: (id) => TagRecord | readonly [TagRecord, ...],
        evolve: [(id) => S, [EventDescriptor, fold], ...] })
  // FIELD ORDER IS READING ORDER: tags are a function of id; evolve carries its own initial state
  // ELEMENT ZERO IS THE INITIAL STATE — the evolver of nothing; it may read the identity it
  // is folded for. The fold is `cases.reduce(...)` starting from evolve[0](id), so the
  // initial lives in the same list as the evolvers of something, and `S` is read off it.
  // IT IS HANDED THE ID, the same inferred record `tags` takes: nothing has happened yet, so
  // the identity is the one thing a zeroth state can honestly know, and a fold that carries
  // its own key stops having to learn it from an event. An initial that does not care
  // DECLINES the argument — `() => ({…})` stays assignable to `(id) => S` by arity.
  // Destructured once (`const [initial, ...cases] = evolve`); no Array.isArray anywhere.
  // It is also the SPECIMEN the snapshot fitness check is made against — see snapshotting.
  // DCB query DERIVED per event type from tags × evolve.slice(1)
  // There is NO `name` field on `state()`. Diagnostics name a state by its process
  // `identity` plus the events it folds.
snapshot(state, key, when)   // the state, cached: returns State<Id, S, true>; `state` is untouched
  // `key` is WHERE entries are filed and `when` WHEN one is written. `key` is REQUIRED and
  // EXPLICIT: a string YOU wrote, nothing derived and nothing hashed. Entries are filed under
  // `${key}:${snapshotIdentifier(id)}`, so one key serves every id without collision.
  // INVALIDATION IS ONE SENTENCE: changed the fold's meaning? change the key — greppable,
  // reviewable, and never automatic. The config rides on the state VALUE; the CAPABILITY is a
  // SITE fact riding on the entry's `eventStore`, and a cached state loaded through a log that
  // cannot serve it throws on the first load. Takes a state that is not cached yet, so a second
  // key on top of the first does not compile.

// ── store seams + in-memory implementations ────────────────────────────────
type EventStore                       // COMPLETE for event sourcing; says nothing about caches or deadlines
type SnapshotCapableEventStore = EventStore & SnapshotStoreCapability   // added by WRAPPING
type ScheduleCapableEventStore = EventStore & ScheduleStoreCapability   // added by WRAPPING
type TokenStore<U = UnitOfWork>              // members take (processorName, …, uow?: U)
type SequencedDeadLetterQueue<U = UnitOfWork> // members take (processingGroup, …, uow?: U)
  // `process` takes a unit-of-work FACTORY, not a unit of work: one per letter, and a failed letter's is rolled back
  // FUNCTION-TYPED FIELDS, NOT METHOD SHORTHAND. It costs nothing and keeps the
  // parameter positions checked contravariantly, the way a reader expects.
inMemoryEventStore() · inMemorySnapshottingEventStore(next) · inMemoryTokenStore()
inMemorySchedulingEventStore(next, { clock? }?)   // clock absent = system time

// ── serialization: the wire, for adapters that own one ─────────────────────
type Serializer · SerializedObject · SerializerDecorator
jsonSerializer()
  // ENCODING, AND NOTHING ELSE. No validating decorator and no registry for one
  // to read: a serializer holds a type NAME and a revision, which is the only
  // reason validating from inside it ever needed a lookup. See `validation/`.
  // Room to grow — a binary serializer lands beside this one.

// ── validation: the gate. TWO functions, and NO registry ───────────────────
validate(descriptor, payload): InferOutput<D["payload"]> | Promise<…>
validatingHandler(next, descriptor): (message, ctx) => Promise<Awaited<R>>
  // WHY NO REGISTRY: every site that validates already holds the descriptor as
  // an ARGUMENT — the edge verbs take one, the ctx birth verbs take one, an
  // entry pairs one with its handler — and a descriptor carries its own payload
  // schema. A registry answers "which schema goes with this type name"; nobody
  // needs to ask. Nothing registers, nothing is looked up, and losing the wiring
  // is a compile error rather than a silently unvalidated message type.
  //
  // `validate` is the PRIMITIVE, usable wherever a descriptor is in hand. What
  // comes back is the PARSED value — standard validation is a parse, so a
  // schema's coercions and defaults are part of what it says, and the returned
  // value replaces the input. A sync schema answers synchronously (no await
  // tax); an async one answers a promise the caller awaits. Failure throws,
  // naming the qualified name and joining the issues.
  //
  // `validatingHandler` is the MECHANISM, composed at the ENTRY — the one place
  // a descriptor and a handler already sit together:
  //   .map((h) => ({ ...h, handler: validatingHandler(h.handler, h.descriptor) }))
  // INBOUND it validates against the ENTRY's descriptor and hands `next` a
  // message whose payload is the parse. OUTBOUND it overlays the ctx birth verbs
  // exactly the way `correlatingHandler` does — wrapping only the verbs the
  // context has — and each verb validates against the descriptor IT was called
  // with (append's batch form: per tuple). `send`/`query` already answer
  // promises, so an async schema is awaited; `append`/`schedule` give birth in
  // the caller's turn, so an async schema there throws, naming the verb.
  // RESULT: what the handler returns is validated against the entry
  // descriptor's `result` schema (none declared: not checked), and the caller
  // gets the parse. A bad answer throws inside the handler's unit of work, so a
  // command's appends roll back. `ctx.emitUpdate` is not wrapped.
  // It demands NOTHING of `C`, so a wrapped handler wires against exactly the
  // buses the unwrapped one did, and it composes with `correlatingHandler` and
  // `otlpHandler` in any order.
```
Core contains ZERO tracing vocabulary, and no resilience vocabulary either: the
retry/health helpers are a package-private module in each of the three packages
that use them (axon-server · kronosdb · postgres). They only ever touched
`setTimeout` and a function, which makes them a helper, and a helper lives with
its users — the same rule that moved the transaction glue out.

## @kronos-ts/rabbitmq — dumb pipe: client-side routing, configurable
```ts
rabbitMqConnection(url, { serviceName, instanceId, topology?, retry? }): Promise<RabbitMqConnection>  // start()/close()
rabbitMqCommandBus(next: CommandBus, rabbit, { timeoutMs? }?): CommandBus      // every dispatch over the broker
rabbitMqQueryBus(next: QueryBus, rabbit, { timeoutMs? }?): SubscriptionCapableQueryBus   // live updates broker-mediated
// co-located handlers without the broker: localFirstCommandBus / localFirstQueryBus
```

## @kronos-ts/kronosdb — smart hub: server-side routing
```ts
kronosDbConnection({ host, port, componentName }): Promise<KronosDbConnection>   // ONE native socket for everything; start()/close()
kronosDbEventStore(kdb, context: string, streaming?: SubscriptionOptions): EventStore   // open(): reads ahead as asked (≥ 500 credits); with a query, Progress every second
kronosDbSnapshottingEventStore<E>(next: E, kdb, context): E & SnapshotStoreCapability
kronosDbSchedulingEventStore<E>(next: E, kdb, context?): E & ScheduleStoreCapability & { listSchedules(); scheduleIdempotent(event, at, token) }
kronosDbCommandBus(next: CommandBus, kdb, bus?: string): CommandBus   // inbound runs through YOUR local bus
kronosDbQueryBus(next: QueryBus, kdb, bus?: string): QueryBus
kronosDbControlPlane(kdb, processors): ControlPlane
```
EVERYTHING IS NATIVE. The stores, the buses and the platform stream speak
KronosDB's native binary protocol (`protocol/` in the server repository,
vendored here as `src/protocol/` and checked against its golden fixtures) and
there is no gRPC and no protobuf in this package: one `node:net` / `node:tls`
socket per connection, opened on first use, every request a stream multiplexed
on it, every frame written in the tick it was issued in one socket write. With
TLS the server expects the handshake first on the same port (no plaintext
fallback). Beside the `EventStore` shape, as functions of all their arguments:
`kronosDbSubscription(kdb, context, condition, { progressIntervalMs })` (a
stream that also reports `Progress` frames), `kronosDbTail`,
`kronosDbPositionAt`.

A COMMAND OR QUERY IS A STREAM OF ITS OWN, cancelled at its deadline (the server
then abandons it); a HANDLER IS A LONG-LIVED STREAM per bus, opened at the first
`subscribe`, announced from scratch on every incarnation and re-opened with
backoff. The server grants a handler one command per credit, and a credit raises
EVERY name the stream subscribed, so the window is counted per name. A handler
stream is registered under the connection's client id (a newer one of the same
client REPLACES an older one, which is how a restarted handler takes over); a
second bus built for the same bus name on one connection gets a suffixed id of
its own. `kdb.start()` waits for the server to acknowledge every handler, so the
very next dispatch from anywhere is routable. A provider holds the updates a
subscription query's subscriber has no credit for, and fails a subscription whose
subscriber never grants any, instead of letting the bus drop them.

BUSES ARE NAMES, CONTEXTS ARE LOGS (server ADR-0006, 0.9). The store wrappers
address a CONTEXT and the bus wrappers address a BUS, and the two are
independent dimensions — plain strings both, each defaulting (`config.context` /
`"default"`). A bus is bound to a small id on the connection (`BindBus`, like a
context) and every messaging request names it, with NO fallback to the
connection's context; a 1:1 topology is the host naming the bus after the
context, and N contexts sharing one command fabric is N stores and one bus
name. Since 0.9 the bus name is also the CLUSTER-WIDE identity (ADR-0007):
subscribe via any node, dispatch via any node, the server forwards.

## @kronos-ts/axon-server — same family as kronosdb
```ts
axonServerConnection(…) · axonServerEventStore(conn, ctx)
axonServerSnapshottingEventStore<E>(next: E, conn, ctx): E & SnapshotStoreCapability
axonServerCommandBus(next, conn) · axonServerQueryBus(next, conn) · axonServerControlPlane(conn, processors)
```
KRONOSDB FUSES THE READ NATIVELY, IN ONE CALL. Since 0.8 its snapshots ride the
log (ADR-0005): the standalone `SnapshotStore` service is GONE, and `EventStore`
serves `AppendSnapshot` (the write) and `SnapshottedSource` (the fused read —
≤1 snapshot frame, always first, then event batches, then the SAME consistency
marker a plain `Source` ends with, so an append condition holds identically on
both paths). There is no client-side fallback. The marker is NEXT-EXCLUSIVE, so
the server resumes AT `snapshot.position`, never at `position + 1` — which is
what the deleted client-side fusion did, and it could drop an event that landed
between the fold and the snapshot write. `GetSnapshot` also exists server-side
and is deliberately NOT wired: reading a cached fold is not a second call.

AXON SERVER STILL FUSES CLIENT-SIDE — `getLast`, then a source after its
position, inside the one function. It serves `DcbSnapshotStore`
(Add/Delete/List/GetLast) — probed against `axoniq/axonserver:2025.2.5` AND
`2026.0.4`, both answer — but `SnapshottedDcbEventStore.Source`, the fused RPC
the public API describes, is UNIMPLEMENTED on both, so there is nothing to call.
When it lands it changes ONE function body and no host's code, because the
capability was never a promise about round trips. It is latest-only over a
service that is not: `add` sets `prune: true` and `getLast` is the only read,
which is the narrowing doing its job — the framework programs against the cache
it needs, not everything a backend offers.

## @kronos-ts/postgres — the FULL persistence family, no ORM required
```ts
postgresPool(connectionString | adapter): PostgresResource   // start()/close()
postgresEventStore(pg): EventStore                    // no serializer, no tag seam; knows no snapshots
postgresSnapshottingEventStore<E>(next: E, pg, serializer): E & SnapshotStoreCapability
postgresUnitOfWork<U>(next: () => U, pg): () => U     // THING-FIRST; lazy tx — its honest default
postgresTokenStore(pg, { claimTimeoutMs? }?): TokenStore   // joins the SAME tx as your raw-sql writes; processors renew every half claimTimeoutMs
postgresDeadLetterQueue(pg): SequencedDeadLetterQueue
postgresTransaction(uow) · activePostgresTransaction(uow)
postgresHandler(handler, pg): handler                 // wraps the FUNCTION; ctx gains sql(): Sql | Tx
type PostgresCapability = { sql(): Sql | Tx }             // a slice writes `ctx: CommandHandlerContext & PostgresCapability`
postgresSchedulingEventStore<E>(next: E, pg, unitOfWork):   // tuned by polling(s, ms) and batched(s, n)
  E & ScheduleStoreCapability & { startScheduling(); stopScheduling() }
```
POSTGRES FUSES THE READ IN ONE ROUND TRIP, and "fused" is not a feature — it is
just OWNING THE QUERY. `postgresSnapshottingEventStore.source` handles
`condition.snapshot` itself: a CTE over `kronos_snapshots` keyed on the single
`key` column, a start position derived from the entry it found, the event query
from there and the head, in ONE statement. A wrapper that had to talk over a
wire cannot beat that, because two calls is the best a wire allows. ONE WRAPPER
OWNS BOTH HALVES — the upsert and the fused read — so there is ONE serializer on
ONE object, and the class of mistake where the writing side and the reading side
got different ones no longer exists.
ADAPTER UNIT-OF-WORK DECORATORS ARE THING-FIRST AND CAPABILITY-PRESERVING:
`<pkg>UnitOfWork(next, client)` — the factory being decorated comes first, the
client is configuration. Each returns `() => U` for whatever `U` it was handed
and decorates the SAME handle rather than rebuilding a record, so a composed
capability survives both the type and the runtime:
```ts
const uow = postgresUnitOfWork(() => unitOfWork(clock), pg)
//    ^ () => UnitOfWork on that clock, marked transactional, its transaction keyed on that very object
```

PRINCIPLE: persistence is keyed by TRANSACTION IDENTITY — the token store/DLQ
must write through the same transaction the handlers write through. There is
ONE family, postgres. A query builder (Drizzle, say) is a CLIENT the app
constructs over `ctx.sql().unwrap()`; it never owns a transaction. Kronos
ships no builder integration, so no builder version is pinned by it. The former ORM-owned families are deprecated on npm
and removed from this repository.

NEVER MIX FAMILIES WITHIN ONE PROCESSOR — AND THE STORES SAY SO THEMSELVES. A
token store or dead-letter queue handed a unit of work carrying no transaction
of its own THROWS, naming the factory to build the processor's `unitOfWork`
with. It does not fall back to its plain handle, which is what used to make this
the worst-shaped failure there is: the token committed OUTSIDE the batch, every
test passed, and then a crash between the projection write and the token write
left a read model permanently wrong with nothing to read as the cause.

A HANDLER'S ACCESSOR STILL FALLS BACK, and the asymmetry is the point: whether
the seam a handler runs in is transactional is a DEPLOYMENT decision, so
`ctx.sql()` works either way. A token store has no such freedom — being in the
projection's transaction is the whole reason it exists — so absence is an error
rather than a default.

THERE IS NO FAMILY TYPE, and there was one. A phantom brand on the unit of work
refused `drizzleTokenStore` against a postgres task at COMPILE time, which
sounds strictly better until you count what it bought: it never refused
`inMemoryTokenStore()` against a real task — a bare store is assignable
everywhere — so the likeliest spelling of the same mistake walked straight
past it, and the silence it existed to prevent was a bug in the fallback one
layer down rather than a fact of life. Fix the fallback and the failure is loud
on the first token write, in any test that runs the processor. A concept that
catches some of a problem a one-line fix catches all of is a concept to delete.

EACH PACKAGE OWNS ITS TRANSACTION GLUE, PRIVATELY. The registry (a WeakMap keyed
by unit of work), the factory builder and the open/observe accessors behind
`postgresTransaction` / `activePostgresTransaction` are a package-private
module — `src/transaction-glue.ts`, exported from no barrel. Core
has no `./transaction` subpath and no transaction vocabulary of any kind: that
glue only ever touched the PUBLIC phase API (`uow.on(Phase.COMMIT, …)`,
`uow.onError(…)`), which is what makes it a helper rather than a primitive, and
a helper lives with its users. The binding is LAZY: claimed at mint, begun only
when a writer asks, so read paths pay no begin/commit and claim no connection.

## Your query builder over the task's transaction — app code, not a package
```ts
const db = drizzle(ctx.sql().unwrap<Sql>())               // inline, in a handler naming PostgresCapability
wrap = (h) => postgresHandler(drizzleHandler(h), pg)      // or the app's own wrapper supplying ctx.db
```
No subpath, no peer dependency: the builder's types are the version the app
installed. The app's wrapper (recipe in `@kronos-ts/postgres`'s README) builds
the client over `ctx.sql().unwrap()`, puts it on `ctx.db`, and may `describe`
itself for the boot walk. It goes INSIDE `postgresHandler`, which supplies the
`ctx.sql()` it builds from — trace-bound when `otlpHandler` is outside, so
every statement the builder issues is a `db.statement` span under the handler.
HANDLER WRAPPERS ARE FUNCTION-LEVEL — `(next, ...config) => (message, ctx) =>
result` — the host wraps by spreading the entry, and the erasure is
DIRECTIONAL, so a wrapper ordered wrong is a compile error and a boot error
naming the entry, the chain and the fix.

## @kronos-ts/otlp — the protocol, not the ecosystem
```ts
otlpExporter({ endpoint, serviceName, flushIntervalMs?, errors? }): OtlpExporter   // resource: batches, close()
  // errors?: (error: unknown) => string — what a failed span's status says. ABSENT = the
  // error's type, never its message; a function can record messages or redact them.
  // temporality?: "cumulative" | "delta" — ABSENT = cumulative (the OTLP default, what
  // Prometheus requires): running totals since the exporter started, every series every flush.
  // resource["service.instance.id"] ABSENT = a random UUID per exporter, so replicas never collide.
otlpCommandBus(bus, exporter): CommandBus       // span per dispatch; W3C traceparent into metadata
otlpQueryBus(bus, exporter): QueryBus
otlpHandler(handler, exporter, label?): handler        // parents (command/query msgs) / links (event msgs)
// (the three standard series and `ctx.metrics` come from otlpHandler; there is no metrics-only wrapper)
  // label?: (message: Message) => string — ABSENT = the message's qualified name.
  // Parent-vs-link and SERVER-vs-CONSUMER come from `message.kind`; there is no
  // kind argument and no entry to ask, so both wrappers are pre-appliable.
```
Zero `@opentelemetry/*` dependencies. No SDK, no global tracer, no patching.
otel-js interop = the consumer writes wrappers over the same public shapes.

## @kronos-ts/test — scenarios against the app you built
```ts
// ── the vocabulary: one constructor per message kind, doubling as the expectation
event(descriptor, payload, metadata?): EventValue        // a fact, an arrival, or an expectation
command(descriptor, payload, metadata?): CommandValue    // the act, or an expected dispatch
query(descriptor, payload, metadata?): QueryValue        // the act (a read is never a consequence)
any(schema?: StandardSchemaV1): Any                      // the positional payload hole — renders as `*`

// ── the fixture: the running app, and nothing else
fixture<A extends RecordedApp>(app: A | Promise<A>): Fixture<OutcomeOf<A>>   // the app, and nothing else; many scenarios
type RecordedApp = App<EventStore & EventRecording, CommandBus & CommandRecording, QueryBus>
  .given(...events)          → ScenarioStart             // what the act starts from, handled live; repeatable, in order
  .advance(duration)         → same shape                // at any joint, repeatable — ONLY when the log has a clock
  .when(command | query | event) → ScenarioActed         // the act
  .then(...assertions)       → Judged                    // RUNS (after the fixture's earlier scenarios); resolves with the Outcome
  .storyline(query(Q, p))    → .shows(expected | assertion) · .after(...events)   // Promise<void> & { shows; after }, told once
type Judged<O> = Promise<O> & { and: ScenarioStart<O> }  // `and`: the same world, continued

// ── the claims: functions of what happened
type Assertion<O = Outcome> = ((outcome: O) => void | Promise<void>) & { label?: string; claimsError?: boolean }
type Outcome = { act; result; threw; error; events; commands; app }   // app = the App
type TimedOutcome = Outcome & { schedules }                           // a log with a clock
events(...eventValues) · noEvents()      // the EXACT, ORDERED list the act appended
commands(...commandValues) · noCommands()// the same over dispatches, the act's own command excluded
result(value)                            // deep-strict, `any()` holes; refused for an event act
error(matcher: string | RegExp | ((e: unknown) => boolean))   // claims the throw
scheduled(event(...), after) · cancelled(event(...))          // Assertion<TimedOutcome>

advanceableClock(from?) · FIXTURE_EPOCH · ScenarioAssertionError
```

The test composes its app EXACTLY as `main.ts` does — `kronos({ … })` over entries
that carry their stores and buses, wrapped the way production wraps them — with
the infrastructure wrapped ONCE, at the top, where it is built, and hands the
fixture the app:

```ts
const clock = advanceableClock()
const uow = () => unitOfWork(clock)
const eventStore = recordingEventStore(inMemoryEventStore(), { clock })
const commandBus = recordingCommandBus(interceptingCommandBus(localCommandBus(uow), correlation))
const queryBus = interceptingQueryBus(localQueryBus(uow), correlation)
const app = kronos(lists({ eventStore, commandBus, queryBus, tokenStore: inMemoryTokenStore(), unitOfWork: uow }))

await fixture(app).given(event(ItemAdded, a)).when(command(AddItem, b)).then(events(event(ItemAdded, b)))
```

The fixture BUILDS NOTHING and is handed NOTHING but the app — no options. It
finds the log and the buses on what the app reports (`app.eventStores`,
`app.commandBuses`, `app.queryBuses`), appends history, performs the act,
settles the app's processors (`app.processors`) after each, and reads the
recorders. The processors keep running as `kronos` started them: the fixture
never stops, resets or replays them. It NEVER STOPS THE APP: the test does, with
whatever else it opened (a database to drop), in its runner's hooks.

ONE FIXTURE, MANY SCENARIOS. Build the app once per spec file or suite — the
WHOLE app, where a scenario also sees what other slices set off, or ONE slice,
tested on its own — call `fixture(app)` once, and start every scenario from it:
- each scenario has its OWN OBSERVATION WINDOW: `events`, `commands` and
  `schedules` are what its act did, nothing earlier;
- NOTHING IS RESET. The log may be real and the read models are the app's, so
  the fixture could not wipe them consistently; the log, the processors'
  positions and the read models carry on, and scenarios stay apart by MINTING
  THEIR OWN IDS. (A list read model shows other scenarios' rows too.)
- the clock is the TEST'S OWN and carries on from one scenario to the next;
- each scenario starts with an EMPTY DEADLINE BOOK: a deadline lives through
  its scenario and that scenario's `.and` steps, never into the next one (only
  the clocked recorder's in-memory book is cleared, never the log);
- scenarios on one fixture run ONE AT A TIME, even when the runner starts them
  together, because their windows read the same recorders.

ITS TYPE IS THE CHECK. A fixture covers the whole app, so an app whose log or
command bus is not recorded does not compile — a processor reading an unrecorded
log included — and the refusal names the property the recorder adds. `advance`
exists, and `scheduled`/`cancelled` are accepted, only on a fixture whose log was
given a clock. The query bus need not be recorded: the fixture asks through it
and claims nothing about what was asked. The same checks run when the scenario
does, with the line that fixes each, for JavaScript and casts.

ONE OF EACH. A fixture drives one module: an app reporting more than one event
store, command bus or query bus is refused when the scenario runs, naming the
count — build the fixture's app from the configuration of the module under test.
(A composition-root function that should keep its objects' types — so the app
reports a recorded log as recorded — is generic over what it is handed.)

An assertion is a plain function — the built-ins are nothing more — so a
convention lives where it belongs, beside the code that has it:

```ts
const rejected = (code: string) => ({ result }: Outcome) =>
  expect(result).toMatchObject({ ok: false, rejection: code })
```

Semantics, pinned:
- `given` events are what the act STARTS FROM, and the app handles them as it
  handles any event: they are appended through the recorded log, and the running
  processors handle them LIVE (`ctx.isReplay()` is false — a given event is not a
  replay). What an event handler does with them HAPPENS: a projection folds them,
  an automation dispatches its command, a deadline is armed. An automation that
  decides from the state it loads, not from the single event, is right either way.
  A fact is stamped from the log's clock when it has one, and from now when it
  does not.
- `when` opens a FRESH OBSERVATION WINDOW, then acts. What `given`, and an
  `advance` before the act, set off is not in the outcome; a deadline they armed
  is, once it fires or is cancelled.
- `when(command | query)` dispatches through the app's bus. `when(event)` means the
  event ARRIVES: appended, and the processors DO react.
- After the history, the act and each `advance`: QUIESCE — wait until every
  processor is at the head of the app's log and caught up, and the head stays put
  (what a handler dispatched has finished), rather than polling for an outcome.
- `advance(d)` moves the log's clock, appends through the log every deadline it
  reached, then quiesces.
- `then` judges every claim, once, and reports every failure. A throw no claim
  declares (`error()`, or `claimsError: true`) surfaces as itself.
- Awaiting a builder without `then` runs it with no claims — `then` makes the
  builder thenable, so this is defined rather than a hang.

```ts
// recorders: thing-first decorators, same shape + a readable log and reset()
recordingEventStore(store): E & { appended; reset() }
recordingEventStore(store, { clock }):
  E & { appended; reset() } & ScheduleStoreCapability & { clock; schedules; advance(d) }
  // WITH A CLOCK it also holds the deadlines in memory — no timer — and `advance`
  // fires them through the real store. The LOG stays real (in memory, Postgres,
  // KronosDB); only the deadline book is held, in place of the store's own tier.
recordingCommandBus(bus):   B & { dispatched; reset() }
recordingQueryBus(bus):     B & { queried;    reset() }
```
ONE WRAPPER FOR TIME, not a scheduling tier of its own: there is no controllable
`inMemorySchedulingEventStore` and no separate controllable store, because either
would be a second way to say "the test owns the clock". Testing a real store's own
scheduler belongs to the shared scheduling suite, not here.

Unit level needs no fixture at all: folds are reduces over evolve tuples;
handlers are functions called with an inline ctx record.

## Deleted to reach this surface (from the current worktree)
`kronosDbContext` · `distributedCommandBus`/`distributedQueryBus` + connector
interfaces + `SubscriptionRegistry` · `correlatingCommandBus`/`correlatingQueryBus`
+ the metadata/correlation-data seams they needed · variadic interceptor params ·
`amqpConnection` name · the `postgres()` bundle · `SpanFactory`/`MetricsRecorder`
seams + `tracingHandler`/`meteringHandler` in core · `@kronos-ts/opentelemetry`
package · `trackingProcessor`/`subscribingProcessor` builders + `SequencingPolicy`
objects · `sequentialPerTag` and the processor's config fields (`batchSize`, `replayBatchSize`,
`sequence`, `deadLetterQueue`) with `SequenceDemand` · processors as a kronos list · on-commit delivery + any eventBus ·
`drizzleCommandHandler`×3 (one generic) · the ENTRY level of the handler wrappers
(same names, now taking `h.handler`) and the entry-constraint types they needed
(`DrizzleHandlerEntry`, `WithDrizzleSupplied`, `PostgresHandlerDefinition`, `Supplied`,
`KnexHandlerEntry`, `WithKnexSupplied`, `KyselyHandlerEntry`, `WithKyselySupplied`,
`PrismaHandlerEntry`, `WithPrismaSupplied`, `TypeormHandlerEntry`, `WithTypeormSupplied`,
`OtlpHandlerEntry`) · DLQ constructor table/group params ·
`deadLetterBackoff` + `retryNow` + `DeadLetterBackoffPolicy`/`DeadLetterBackoffFailure` and the
`"hold"` answer (pacing is `retrying(p, delay)` on the processor, which also does the replaying) ·
`AnyTagCriteria` · the five-package core split · the `extensions/` directory ·
`uow.correlationData()`/`uow.contributeCorrelationData()` and the correlation map
on the base unit of work · `ctx.contributeCorrelationData` · the processor's
correlation stamping · the IMPLICIT WHOLESALE CARRY (ctx verbs using the handled
message's metadata as their base) ·
the test package's triple-record fixture (`run({ given, when, then })`, `Slice`,
`EventFact`, `CommandAct`, `ErrorExpectation`, `ThenRecord`) and its
zero-argument `recordingEventStore()` ·
`type Unstamped<M>` and `stamped()` — `timestamp` is optional on `Message`
instead, and the stamping is an unexported internal ·
`type Clock` — the arrow IS the contract, so every site writes
`clock?: () => number` inline ·
THE `EventScheduler` SEAM ENTIRELY, with `inMemoryEventScheduler`,
`postgresEventScheduler`, `createKronosDbScheduler` (and its `KronosDbScheduler`
type, `ScheduleOptions`, `ScheduleAlreadyResolvedError`, `ScheduleNotFoundError`),
`controllableScheduler`, and the `eventScheduler` field on every entry,
`HandlerSite`, `HandlerContextDeps`, `CommandInvocationDeps`,
`ProcessorHandlerEntry` and `RunEventProcessorOptions` — scheduling is a
CAPABILITY TIER on the event store now, added by three per-family wrappers, and a
schedule fires into the log the handling that armed it already reads. The
per-context `ContextScheduleFunction`/`ContextScheduleAfterFunction` duplicates
went with it: the verb types live with the tier that contributes them. The
KronosDB caller-supplied idempotency token is gone from the shared contract too —
neither other family can honour one, and a capability is what every member can
promise; the service is still reachable at `connection.scheduler.scheduleAppend`
for a host that wants it. The three cancel outcomes that used to be thrown
KronosDB errors are the same `CancelResult` every other family answers with ·
the CONSTRUCTION-TIME THROW for `deadLetterQueue` without `sequence` as the ONLY
guard — it is a compile error now, and the throw survives as one defensive
assert for JavaScript callers ·
`validatingSerializer` · `SchemaRegistry` · its `.register()` ceremony · and the
three registry factories (`eventSchemaRegistry` / `commandSchemaRegistry` /
`querySchemaRegistry`) — validation moved OFF the serializer and became the
fourth mechanism, `validation/`. The serializer holds a type name and a
revision, which is the only reason it ever needed a registry to look a schema
up; every site that validates now holds the descriptor itself, so the question
the registry answered is not asked any more. `jsonSerializer()` encodes and
that is all it does ·
`upcastTo` — `is()` in `messaging/messages.ts` replaced it, and writing the
match by hand IS the documented idiom ·
THE `SnapshotStore` SEAM ENTIRELY, with `inMemorySnapshotStore`,
`postgresSnapshotStore`, `kronosDbSnapshotStore`, `axonServerSnapshotStore`, the
generic `snapshottingEventStore` decorator, the `snapshotStore` field on every
entry, and the whole `snapshotting/` folder — snapshotting is a CAPABILITY TIER
on the event store now, added by four per-family wrappers, and a snapshot is
`{ state, position }`. `state({ name })` is gone entirely too — a state that
caches its fold is wrapped, `snapshot(state, key, when)`, instead. A cache has a current
entry, so replacing it IS how you invalidate it and there is nothing to delete; a
cache entry carries no cargo, so there is no metadata to carry; and nobody read
the timestamp back, so it is a column an operator sorts by rather than a field
the framework holds. The `unknown` state id is gone with them, and so is the
`{ name, identifier }` PAIR — the seam takes ONE opaque key string, filed as one
column, composed by whoever asked for the read. The repository composes
`${key}:${snapshotIdentifier(id)}` at the one site that knows the id's shape,
because six implementations inventing six encodings is six ways for an id to miss
its own entry ·
the DERIVED cache key — `snapshotCacheKey`, the id/tag/event/source-text hash and
every reflection caveat that came with it (`Function.prototype.toString`
normalization, bound evolvers, bytecode-only runtimes, closure collisions). A key
is a decision about MEANING, and meaning is not derivable: you write the string,
and you change it when the fold's meaning changes ·
the repository's DIRECT snapshot READ (`snapshots.load(...)` + a computed start
position) — the read is the STORE's now, asked for by a key on the sourcing
condition and served by a wrapped log. The repository still writes: the fold owns
its own cache, through `storeSnapshot` on the log it already holds ·
the `states` list on `kronos`, `StateEntry`, `StateOptions`, `StateManager` /
`stateManager()` / `StateManagerLike` and the `Sited<State…>` forms — a state is
a value `ctx.load` is handed, so nothing about it is registered, and the
repository per (log, state) pair is built lazily in a weak cache instead ·
`state({ initial })` as a FIELD — the initial state is `evolve[0]` now (still taking the
id, as `initial` did), and the snapshot policy moved onto the state value as
`state({ snapshot })` ·
`withRetry` / `healthCheck` / `ResilienceConfig` / `RetryEvent` IN CORE — each
consuming package owns a private copy ·
the whole first upcasting surface: `EventUpcaster` (a `canUpcast`/`upcast`
method pair — a class in disguise), `upcasterChain` (runtime dispatch over a
list, replaced by function composition), `IntermediateEventRepresentation`,
`singleEventUpcaster` and `upcastingSerializer` — upcasting moved from the WIRE
to the LOG, where an upcaster works in the domain form and an in-memory store
gets it too ·
zod as a DEPENDENCY of `@kronos-ts/core` and `@kronos-ts/test` ·
`state({ snapshot })` as a FIELD — a state is cached by wrapping it,
`snapshot(state, key, when)`, so `state()` only describes the fold ·
`SnapshotPolicy` as an object (`shouldSnapshot` + `.or`) and `noSnapshotPolicy()` —
a policy is a predicate, two combine with `||`, and a state that never snapshots
is simply not wrapped ·
`state({ lifecycle })` / `StateLifecycle` (`onCreate`, `onStateChange`, `onDelete`,
`isDeleted`) — hooks that fired while a load folded, so on every load rather than
when the events happened, and `onCreate` stopped firing once a snapshot existed.
Reacting to what happened is an event handler.
`preferLocal` (rabbitmq) and `shortcutQueriesToLocalHandlers` (Axon Server,
KronosDB) — a switch on each transport for the same routing decision, now
`localFirstCommandBus` / `localFirstQueryBus` over any of them ·
`runEventProcessor({ pollingIntervalMs })` — `kronos()` never passed it; the
interval rides on the processor value as `polling(p, ms)` ·
`postgresSchedulingEventStore`'s options object — the worker is tuned by
`batched(store, n)` and `polling(store, ms)` ·
`runEventProcessor({ claimIntervalMs })` — the claim pace is half the token
store's `claimTimeoutMs`, so the two cannot be set apart ·
`PostgresSnapshottingEventStoreConfig` — the serializer is the third argument ·
`KronosDbSchedulingOptions` — scheduled payloads use the connection's serializer ·
`otlpExporter({ errors: "type" | "message" })` — a function now, `errors: (error) => string`.

## Renamed to reach this surface
`message/` → `messaging/`, and the five declaration files inside it
(`qualified-name` · `metadata` · `message` · `descriptor` · `namespace`) merged
into one `messages.ts` — they were one subject filed as five imports. The
serializer seam moved down into `messaging/serialization/`, and upcasting moved
OUT, up to `upcasting/`, beside the other mechanisms.

`upcastingSerializer` →
`upcastingEventStore` · `State.create` → `State.initial` (element zero of `evolve`
is the INITIAL STATE, the evolver of nothing — but it is still handed the id it
is being folded for, because being the evolver of nothing is not the same as
being the knower of nothing) · `event-sourcing/manager.ts` folded into `repository.ts`, which is
where the fold and its cache both live.

`CommandHandlerDefinition` → `CommandHandler` · `QueryHandlerDefinition` →
`QueryHandler` · `EventHandlerDefinition` → `EventHandler` · `StateModule` →
`State`. What `commandHandler(...)` returns is a command handler; "Definition"
was the word for a shape that had to be registered somewhere, and nothing is
registered any more. The type and value namespaces are separate, so `type
CommandHandler` and the `commandHandler` function coexist by design. Entry
types (`CommandHandlerEntry`, …) keep their names — an entry is a different
thing from the handler it points at.

`AmqpRabbitMqCommandTransport` · `AmqpRabbitMqQueryTransport` ·
`AmqpDistributedSubscriberRegistry` were the last behaviour classes; they are
`amqpRabbitMqCommandTransport(config, channels)`,
`amqpRabbitMqQueryTransport(config, channels)` and
`amqpDistributedSubscriberRegistry(config, channels)` — closures over the same
state, constructed with a call instead of `new`. The two transport names
survive as the TYPES of what those functions return.


## Consumer idiom (karma's — NOT the framework; documented as the reference style)
- `slice({...})`: host constructor normalizing the three arrays; slices are plain
  exported VALUES. Event handler entries carry `processor` as a PARTIALLY APPLIED
  function — the slice closes out its semantics (name, sequence, DLQ-or-not as its
  parameter list), the module calls it full-handed; shorter parameter lists decline
  trailing arguments by TS assignability.
- `module(eventStore)`: creates its db, names its resources as consts, contributes
  them via plain flatMap/map chains. ONE store parameter — a module whose states
  cache their folds takes a WRAPPED log, and the compiler says so.
- Slice FOLDER convention: wire edges live beside domain code, not in it —
  `slice/controller.ts` (oRPC today; pubsub or anything later), `slice/slice.ts`
  (state → handlers, top-down), `slice/index.ts` ties them. Wire stuff stays at
  the edge; the slice never imports a transport.
- The edge stamps per-request metadata on BOTH verbs: send AND query carry actor.
- The composition root names ONE cargo function and wraps every handler with it,
  so `actor` keeps riding once the edge has put it on the first message:
  `correlatingHandler(h.handler, (m) => ({ ...correlationFrom(m), actor: String(m.metadata.actor) }))`.
