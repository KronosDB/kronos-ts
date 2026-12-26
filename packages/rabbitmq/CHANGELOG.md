# @kronos-ts/rabbitmq

## 0.12.1

### Patch Changes

- Updated dependencies [0d5cea2]
  - @kronos-ts/core@0.17.0

## 0.12.0

### Minor Changes

- c9a20a5: PostgreSQL automatically redistributes existing processor segments across live replicas. Use the optional positive integer `capacity` on each PostgreSQL token store to weight its share (default 1). Bootstrap the new membership table before deployment or use buildProcessorMembersDDL for manual migrations. Set balancing to false on the token store for manual placement or during a mixed-version rollout.

  RabbitMQ subscriptions wait for registration before the initial query, honor local-first routing, reconcile stale subscribers and report delivery failures. Reconnect and resubscribe after a disconnect.

### Patch Changes

- Updated dependencies [c9a20a5]
  - @kronos-ts/core@0.16.0

## 0.11.2

### Patch Changes

- Updated dependencies [2972ccc]
  - @kronos-ts/core@0.15.0

## 0.11.1

### Patch Changes

- Updated dependencies [b2cd3c5]
  - @kronos-ts/core@0.14.0

## 0.11.0

### Minor Changes

- 52e3ca1: **Breaking:** the `durableQueues` topology option is removed. Nothing read it: handler queues were declared durable whatever it was set to, and they still are. A `topology` that sets `durableQueues` no longer compiles; delete the property.

### Patch Changes

- 32bed2b: The comments on `rabbitMqCommandBus` and `rabbitMqQueryBus` say what the buses do: every dispatch goes over the broker, including one for a handler in the same process, and `localFirstCommandBus` / `localFirstQueryBus` handle a co-located message without it. They described a bus that sent a subscribed name to the local bus instead. No behaviour changes.
- 96b4da4: A command or query that times out says what is known about why: `Command X timed out after Nms. A queue is bound for the name, and RabbitMQ does not report whether a handler is consuming it`. It is still an `UnavailableError`, at the bus timeout.

  A name whose handler has stopped keeps its queue on the broker, and RabbitMQ accepts a request for it like any other, so the caller cannot be told `no-handler` for it. The transports' code comments say so, and tests against a broker cover both cases: a name no queue is bound for fails at once with `NoHandlerError`, and a stopped handler's queue fails at the timeout with `UnavailableError`. The request expires in the queue, so a handler that starts later does not run it.

- Updated dependencies [75cc1bd]
- Updated dependencies [2fe5e79]
- Updated dependencies [a4fc328]
- Updated dependencies [fb59e8c]
- Updated dependencies [ba44d08]
- Updated dependencies [3ca13ee]
- Updated dependencies [985b765]
- Updated dependencies [4dae039]
- Updated dependencies [8cf5f8f]
- Updated dependencies [1113651]
- Updated dependencies [ae31d93]
  - @kronos-ts/core@0.13.0

## 0.10.5

### Patch Changes

- Updated dependencies [b984e85]
  - @kronos-ts/core@0.12.0

## 0.10.4

### Patch Changes

- Updated dependencies [67c568c]
- Updated dependencies [6616907]
- Updated dependencies [0da2e42]
- Updated dependencies [a33243d]
  - @kronos-ts/core@0.11.2

## 0.10.3

### Patch Changes

- Updated dependencies [f8a07cb]
  - @kronos-ts/core@0.11.1

## 0.10.2

### Patch Changes

- Updated dependencies [d0e193f]
  - @kronos-ts/core@0.11.0

## 0.10.1

### Patch Changes

- Updated dependencies [258fa1d]
  - @kronos-ts/core@0.10.1

## 0.10.0

### Minor Changes

- c8ba5de: A handler's conflict on another instance fails the caller's `dispatch` or `query` with a conflict that `isConflict` recognises: the reply's error carries its `kind`, and the caller rebuilds core's `AppendConditionError` from it, keeping the remote name, message and stack. A subscription query completed with an error does the same.
- 014d680: A command or query for a name no queue is bound to fails with core's `NoHandlerError`, which `isNoHandler` recognises, instead of a plain `Error`.
- 083025e: Failures to retry later throw core's `UnavailableError`, which `isUnavailable` recognises: a transport or registry that is not connected or closed, a shutdown, a full publish or reply buffer, a closed channel, a timed-out request and a full subscription table. A handler's unavailable failure reaches a caller on another instance with its kind.

### Patch Changes

- Updated dependencies [c8ba5de]
- Updated dependencies [7062b12]
- Updated dependencies [014d680]
- Updated dependencies [0ed8665]
- Updated dependencies [ce0fb14]
- Updated dependencies [083025e]
  - @kronos-ts/core@0.10.0

## 0.9.1

### Patch Changes

- Updated dependencies [c89309c]
- Updated dependencies [884cc2b]
- Updated dependencies [ad65e6e]
- Updated dependencies [e9bb537]
- Updated dependencies [ee507a7]
- Updated dependencies [cb5af13]
  - @kronos-ts/core@0.9.0

## 0.9.0

### Minor Changes

- 8600eef: `localFirstCommandBus(next, local)` and `localFirstQueryBus(next, local)` hand a message whose handler was subscribed through them to `local` instead of `next`. They replace `preferLocal` on the RabbitMQ buses and `shortcutQueriesToLocalHandlers` on the Axon Server and KronosDB query buses.

  - RabbitMQ buses send every dispatch over the broker unless wrapped. `preferLocal` defaulted to `true`, so wrap `rabbitMqCommandBus(local, rabbit)` in `localFirstCommandBus(…, local)`, and the query bus likewise, to keep local handling.
  - `shortcutQueriesToLocalHandlers: true` becomes `localFirstQueryBus(axonServerQueryBus(local, conn), local)` or `localFirstQueryBus(kronosDbQueryBus(local, kdb), local)`.
  - A message handled locally is no longer counted by the transport: its shutdown does not wait for it, and its request limit and timeout do not apply.
  - A RabbitMQ subscription query fetches its initial result over the broker, even when the handler is in this process.

### Patch Changes

- Updated dependencies [8600eef]
- Updated dependencies [8600eef]
- Updated dependencies [8600eef]
- Updated dependencies [b8ecc48]
- Updated dependencies [d4565ea]
- Updated dependencies [62c4e0c]
- Updated dependencies [8600eef]
  - @kronos-ts/core@0.8.0

## 0.8.4

### Patch Changes

- Updated dependencies [7e7c908]
- Updated dependencies [d7b7b17]
- Updated dependencies [cce420c]
- Updated dependencies [1b501ec]
  - @kronos-ts/core@0.7.0

## 0.8.3

### Patch Changes

- Updated dependencies [034826d]
  - @kronos-ts/core@0.6.0

## 0.8.2

### Patch Changes

- Updated dependencies [b853dd5]
  - @kronos-ts/core@0.5.2

## 0.8.1

### Patch Changes

- Updated dependencies [926b661]
  - @kronos-ts/core@0.5.1

## 0.8.0

### Major Changes

- 84a74d9: Queries always run in a task of their own, correlation belongs to the invocation, and statements are observable on the postgres family.

  - `QueryBus.query(message)` no longer takes a unit of work. Every bus mints a fresh one for every query, so a `ctx.query` from a handler never shares the handler's transaction, clock or correlation, and a co-located query behaves the same as a remote one. Transports pass the message only.
  - Build the query bus from the plain `unitOfWork` factory. `postgresUnitOfWork` returns a factory marked transactional, and `localQueryBus` refuses it at compile time and at construction: a read needs no transaction.
  - `correlatingHandler(next, from?)` keeps its cargo in the invocation closure instead of on the unit of work, so a batch delivering several events on one task stamps each event's own cause. It demands nothing of the unit of work. `from` defaults to the new `messageOrigin` (correlation id inherited or seeded, causation id the handled message, `traceparent` carried when present).
  - Removed from core: `correlating()`, `CorrelatingUnitOfWork`, `attachCorrelationData`, `correlationData`. Delete `correlating(...)` around your factory; cargo previously attached mid-handling is a cargo function now.
  - New in core: `Logger`, `consoleLogger`, `loggingHandler` supplying `ctx.log` with message, correlation and trace fields; `describe()` for wrappers that say what they supply, use, stamp and read, which `kronos()` walks at boot and refuses with an error naming the entry, the chain and the fix. Every shipped wrapper describes itself.
  - `@kronos-ts/otlp`: `otlpHandler` stamps its span onto the handled message as `traceparent`, supplies `ctx.trace`, and opens a `commit` span from the handler's end to the task's completion; `trace(exporter, parent)`, `inertTrace`, `Trace`, `TraceCapability`; `otlpLogger` over `/v1/logs`. The exporter records an error's type rather than its message by default (`errors: "message"` opts in), bounds its buffers, puts a deadline on every POST, records nothing after `close()`, and reports export failures to `onExportError`.
  - `@kronos-ts/postgres`: `observed(pg)` makes every statement through the adapter, and through the driver client `unwrap()` hands out, a `db.statement` span under the handler that issued it; `postgresHandler` built from an observed pool supplies a trace-bound `ctx.sql()` and demands `trace` on its context. Construct Drizzle or Kysely over `ctx.sql().unwrap()` in a slice-owned wrapper; no package is needed.

### Patch Changes

- Updated dependencies [84a74d9]
  - @kronos-ts/core@0.5.0

## 0.7.0

### Minor Changes

- ba218a7: Handle nested commands and queries concurrently over the same adapter connection, with independent response correlation, fresh units of work, bounded admission, and shutdown draining. A handler awaiting another handler on its connection no longer blocks that child's delivery.

  ```ts
  // Before: the receive loop waits for the current handler.
  await handleAndReply(request);

  // After: each handler owns its response and drain accounting.
  void handleAndReply(request);
  ```

  New defaults limit each wire bus/transport to 128 running handlers and 1024 pending outgoing requests. Configure `limits.maxConcurrentHandlers`, `limits.maxPendingRequests`, and `limits.observe` to tune and observe capacity. Overload rejects immediately instead of queuing a nested child behind its waiting parent. RabbitMQ uses one additional prefetch credit to deliver those overload responses.

  **Compatibility:** gRPC query timeouts now default to 30 seconds, replacing the previous one-hour server timeout. Set the query bus's `timeoutMs: 3_600_000` explicitly to retain that duration. gRPC command callers also have a 30-second default deadline. Connection shutdown has a configurable `shutdownTimeoutMs` (30 seconds by default); expiry rejects close and still tears down the transport. Caller timeout does not release the slot of a handler that is still running.

  Subscription updates and completion respect unit-of-work commit/rollback. Closing an iterator, initial-result failure/cancellation, overflow, EOF, or shutdown settles waiters and releases registrations. Small consumer buffers no longer imply a one-credit wire window. Streams remain transient; this release does not promise durable replay or lossless delivery through server credit exhaustion.

  Fix gRPC reconnect readiness, provider stream backoff, monitoring recovery, and provider RPC cancellation on close. KronosDB provider streams use unique incarnation IDs to prevent collisions across named buses and reconnects. Axon acknowledges and accounts for control frames, retains response credits that arrive before their query, and drains admitted replies during shutdown.

  RabbitMQ now surfaces unroutable returns, isolates failed channels, observes publisher backpressure, cleans partial initialization, and bounds request/handler state. Failed transports require explicit connection replacement; ambiguous commands are not automatically replayed.

  See `docs/messaging-reliability.md` for defaults, migration notes, delivery contracts, and verification boundaries. Validation includes 1083 unit tests, 263 integration tests across 32 suites, package builds, and strict messaging-test type checks.

- 303f268: Live updates are the third capability tier — the first on a bus. The base
  `QueryBus` shrinks to two members; the subscription surface moves to
  `SubscriptionCapability`, and `ctx.emitUpdate` exists only against a bus that
  claims it. BREAKING.

  ```ts
  // before — every QueryBus implementer carried seven members
  type QueryBus<U> = {
    query;
    subscribe;
    subscriptionQuery;
    subscribeToUpdates;
    emitUpdate;
    completeSubscription;
    completeSubscriptionExceptionally;
  };

  // after — the seam is two; the tier is claimed, never implied
  type QueryBus<U> = { query; subscribe };
  type SubscriptionCapableQueryBus<U> = QueryBus<U> & SubscriptionCapability;
  ```

  Same construction as the two store tiers: `IfSubscriptionCapable<Q, …, …>` is
  the anchor, `SubscriptionEmit<Q>` derives the context face, and the contexts
  take the bus beside the log — `EventHandlerContext<E, Q, U>` /
  `CommandHandlerContext<E, Q, U>`, each parameter defaulted so plain code never
  writes any of them.

  ```ts
  // a projection that pushes live updates says so — and an entry whose bus
  // cannot serve them refuses it at compile time
  eventHandler(Enrolled, async (m, ctx) => {
    ctx.emitUpdate(Watch, …)        // ✗ property does not exist
  })
  eventHandler(Enrolled, async (m, ctx: EventHandlerContext & EmitCapability) => {
    ctx.emitUpdate(Watch, …)        // ✓ and the entry's queryBus must claim the tier
  })
  ```

  A handler demands the tier by intersecting `EmitCapability` — one name for the
  one thing it uses. The type parameters are the SUPPLY side (an entry threads
  its bus in, and `Q` is inferred from the bus the entry names, so hosts write no
  type arguments on either side); intersecting is the DEMAND side, exactly as the
  persistence packages' `DrizzleCapability` / `PostgresCapability` are written.

  The `subscriptionQuery` edge verb demands `SubscriptionCapableQueryBus`.
  `localQueryBus` offers the tier natively; the kronosdb, axon-server and
  rabbitmq buses offer it server- or broker-mediated; `interceptingQueryBus`,
  `otlpQueryBus` and `recordingQueryBus` preserve whatever tier the wrapped bus
  carried (`B` in, `B` out) instead of naming the members.

  Interception wraps the tier where it exists: `subscriptionQuery` /
  `subscribeToUpdates` run the same intercept the primary `query` runs, so
  subscription queries travel correlated across transports — the KNOWN-GAP
  comments in kronosdb/axon-server described an older core and are retired,
  pinned by a test.

### Patch Changes

- Updated dependencies [2fb9245]
- Updated dependencies [0a6a030]
- Updated dependencies [303f268]
- Updated dependencies [303f268]
- Updated dependencies [ba218a7]
- Updated dependencies [6890230]
- Updated dependencies [796abc6]
- Updated dependencies [303f268]
- Updated dependencies [ddc8eb6]
  - @kronos-ts/core@0.4.0

## 0.6.0

### Minor Changes

- 1aef927: **BREAKING — transport buses take the local bus FIRST, connection after.** `rabbitMqCommandBus(rabbit, local)` was the last decorator family violating the standing rule: the decorated thing comes first, config after. A transport wraps YOUR bus — same species as `interceptingCommandBus(bus, intercept)` and `otlpCommandBus(bus, exporter)`, which already lead with the bus.

  ```ts
  // before
  rabbitMqCommandBus(rabbit, local, { preferLocal });
  kronosDbCommandBus(kdb, local);
  axonServerCommandBus(conn, local);

  // after — the wrapped bus leads, everywhere
  rabbitMqCommandBus(local, rabbit, { preferLocal });
  kronosDbCommandBus(local, kdb);
  axonServerCommandBus(local, conn);
  ```

  The parameter is named `next` in every bus wrapper — transports, intercepting, otlp alike — the same word every handler wrapper uses for the thing it wraps. One pattern, whatever the species: take `next`, return the same shape, config trails.

  Stores are unchanged (`kronosDbEventStore(kdb, context)`) — a store is built FROM a connection, not wrapped around a bus, so the resource leads there.

  Also in core: interception moved into its own folder, `core/src/interception/` — it is a mechanism of the setup in its own right, built the same way as everything else (functions wrapping over the configuration, providing new capabilities, typechecked at the composition site), and now it sits beside `correlation/` as a peer. Barrel exports are unchanged.

- 1aef927: Types are function signatures. The `interface` keyword is extinct across every package: 581 declarations are now `type` aliases, `extends` is an intersection, and an interface that was nothing but a call signature is a bare arrow (`ContextSendFunction`, `ContextQueryFunction`, `EmitUpdateFunction`). Nothing changed shape — a record of functions is still a record, because that is what shared state looks like — so this is source-compatible for anyone who was not declaration-merging our types, which nothing in the emitted `.d.ts` ever invited.

  The handler definitions lose the word "Definition". It was the name for a shape that had to be registered somewhere, and nothing is registered any more:

  - `CommandHandlerDefinition` → `CommandHandler`
  - `QueryHandlerDefinition` → `QueryHandler`
  - `EventHandlerDefinition` → `EventHandler`
  - `StateModule` → `State`

  Type and value namespaces are separate, so `type CommandHandler` and the `commandHandler` function coexist. The entry types (`CommandHandlerEntry`, `QueryHandlerEntry`, `EventHandlerEntry`) keep their names: an entry is a different thing from the handler it points at.

  The last behaviour classes are closures. `unitOfWork()` no longer instantiates a `ManagedUnitOfWork` — the phase buckets, the status and the correlation map are closed over, `phase`/`closed` are accessors because only the lifecycle advances them, and the execute-once guard still throws synchronously. In `@kronos-ts/rabbitmq` the three AMQP components are constructed with a call instead of `new`:

  - `new AmqpRabbitMqCommandTransport(config, channels)` → `amqpRabbitMqCommandTransport(config, channels)`
  - `new AmqpRabbitMqQueryTransport(config, channels)` → `amqpRabbitMqQueryTransport(config, channels)`
  - `new AmqpDistributedSubscriberRegistry(config, channels)` → `amqpDistributedSubscriberRegistry(config, channels)`

  The two transport names survive as the TYPES those functions return. Classes are Errors only now, everywhere — `instanceof` is the one thing a type alias cannot do, and error discrimination is the only place we need it.

  No types were removed. Every candidate we went looking for is still load-bearing: `AnyTagCriteria` is the `{ kind: "any-tag" }` shape four stores switch on, `EventBus`/`SubscribableEventSource`/`EventStorageEngine` are the halves `EventStore` is declared as, and `TagCriteria`/`TypeRestrictedCriteria`/`EitherCriteria` have live readers (`SchemaRegistry` and `IntermediateEventRepresentation` were still live at this point; both were deleted by later changes in this same release — see the upcasting and validation changesets).

### Patch Changes

- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
- Updated dependencies [1aef927]
  - @kronos-ts/core@0.3.0

## 0.5.0

### Minor Changes

- 4d7b0ee: One clock per task: `Clock` enters at `unitOfWork`, and every message a task
  gives birth to stamps its instant from there.

  `Date.now()` was called at eight different message-birth sites, so nothing agreed
  about "now" and nothing could be frozen. The instant is a fact about the TASK —
  so it enters where the task does, and `uow.now()` is the one place that answers.

  ```ts
  // before
  export function unitOfWork(): UnitOfWork
  // … and, scattered across the birth sites:
  timestamp: Date.now()

  // after
  type Clock = () => number                      // epoch ms — an instant
  export function unitOfWork(clock?: Clock): UnitOfWork   // absent = system time
  interface UnitOfWork { …; now(): number }
  timestamp: uow.now()
  ```

  `ctx.append`, `ctx.send`, `ctx.query` and `ctx.schedule` all stamp from
  `uow.now()`, and `ctx.scheduleAfter` measures its delay from it — so a frozen
  clock gives a fire-time a test can name.

  ## Edge dispatch settles the instant

  The `send` / `query` / `subscriptionQuery` verbs build the message with no
  timestamp at all, because the instant belongs to a task that does not exist yet.
  The bus mints the unit of work, then stamps:

  ```ts
  // before — the verb guessed, and the handling task disagreed
  send(bus, CreateCourse, payload)   //  timestamp: Date.now()

  // after — the verb builds, the bus that mints the task stamps
  type Unstamped<M extends Message> = Omit<M, "timestamp"> & { timestamp?: number }
  stamped(message, clock)            //  idempotent; already-stamped passes through
  CommandBus.dispatch(m: Unstamped<CommandMessage>)
  QueryBus.query(m: Unstamped<QueryMessage>, uow?)
  ```

  A nested `ctx.query` is stamped by the task it JOINS, so a consulting read and
  the decision that provoked it share one instant. A transport has no task, so it
  stamps from system time at the wire — and hands a locally-shortcut message on
  unstamped, letting the local task supply the instant instead.

  `inMemoryEventScheduler`'s `now?` option is renamed `clock?: Clock`.

  ## `eventScheduler` rides on the entry

  `kronos` never wired a scheduler, so `ctx.schedule` threw in every assembled app.
  It is now a `HandlerSite` field, attached per entry exactly as the buses are —
  which scheduler an automation arms is a deployment fact.

  ```ts
  kronos({
    commandHandlers: billing.map((h) => ({
      ...h,
      eventStore,
      commandBus,
      queryBus,
      eventScheduler,
    })),
  });
  ```

  Still no default: a scheduler is durable infrastructure with a worker behind it,
  and there is nothing honest to conjure.

  ## Left on `Date.now()`, deliberately

  `inMemoryTokenStore`'s claim timestamps, `inMemoryDeadLetterQueue`'s
  `enqueuedAt` / `lastTouched`, and the snapshot record `eventSourcedRepository`
  writes. None of them is a message, none of them is read by a handler, and the
  repository has no unit of work in hand — a lease that expires on a frozen clock
  would be a lease that never expires.

- 4d7b0ee: One core package, and edge verbs instead of gateways.

  `@kronos-ts/common`, `@kronos-ts/messaging`, `@kronos-ts/eventsourcing`,
  `@kronos-ts/modelling` and `@kronos-ts/app` are gone. They were one thing split
  five ways: every one of them depended on the next, no host ever installed a
  subset, and the split bought nothing but five version numbers to keep in step.
  They are now `@kronos-ts/core`, whose internal layout still separates them —
  `unit-of-work/`, `messages/`, `query/`, `buses/`, `handlers/`, `processor/`,
  `state/`, `stores/`, `assembly/` — because the SECTIONS were the real idea and
  the package boundaries were not.

  ```ts
  // before
  import { qn } from "@kronos-ts/common";
  import { commandHandler, localCommandBus } from "@kronos-ts/messaging";
  import { inMemoryEventStore } from "@kronos-ts/eventsourcing";
  import { state } from "@kronos-ts/modelling";
  import { kronos } from "@kronos-ts/app";

  // after
  import {
    qn,
    commandHandler,
    localCommandBus,
    inMemoryEventStore,
    state,
    kronos,
  } from "@kronos-ts/core";
  ```

  ## Edge verbs replace the gateways

  A gateway was an object with one method that closed over a bus. The verb is the
  same operation with the bus as its first argument — a function of all its real
  arguments, which a host partially applies itself if it wants the bus fixed.

  ```ts
  // before
  const result = await app.commandGateway.send(
    CreateCourse,
    { courseId },
    metadata
  );
  const view = await app.queryGateway.query(GetCourse, { courseId });

  // after
  const result = await send(commandBus, CreateCourse, { courseId }, metadata);
  const view = await query(queryBus, GetCourse, { courseId });
  ```

  `subscriptionQuery(queryBus, descriptor, payload, metadata?)` completes the set.
  `App` loses both gateways and its state managers: it is now
  `{ processors: ReadonlyMap<string, RunningProcessor>; stop(): Promise<void> }`.

  ## One interceptor, one function

  `correlatingCommandBus`/`correlatingQueryBus` took a VARIADIC list of metadata
  providers, so two far-apart call sites could fight over the order. There is one
  seam and one function now, and plurality composes in function space where the
  order is written down:

  ```ts
  // before
  correlatingCommandBus(bus, lineageProvider, tenancyProvider);

  // after
  interceptingCommandBus(bus, (m) => tenancy(lineage(m)));
  ```

  `Intercept<M> = (message: M) => M` takes the MESSAGE, not its metadata, because
  `causationId` is the message's identifier and a metadata transform cannot see
  it. `lineage` is exported as the rule everybody needs. `MetadataProvider` and
  `CorrelationDataProvider` are both deleted: `ctx` carries the handled message's
  metadata outward on `send` / `query` / `append` — uniformly, command leg and
  event leg alike — so there is nothing left for a provider seam to do.

  ## The processor is a value

  The `trackingProcessor(...)` / `subscribingProcessor(...)` builders, the
  `processors` list on `kronos`, `SequencingPolicy` objects and the whole
  enqueue-policy machinery are deleted.

  ```ts
  // before
  processors: [
    {
      ...trackingProcessor("balances")
        .eventHandlers(onDebited, onCredited)
        .build(),
      eventStore,
      tokenStore,
      unitOfWork,
      sequencingPolicy: sequentialPerTag("accountId"),
      deadLetterQueue: dlq,
    },
  ];

  // after
  const balances = eventProcessor({
    name: "balances",
    eventStore,
    tokenStore,
    unitOfWork,
    sequence: sequentialPerTag("accountId"),
    deadLetterQueue: dlq,
  });
  eventHandlers: [
    { ...onDebited, commandBus, queryBus, processor: balances },
    { ...onCredited, commandBus, queryBus, processor: balances },
  ];
  ```

  `Sequence = (event) => string` is TOTAL — "no ordering constraint" is the lane
  `(e) => e.identifier`, not a missing answer — and `eventProcessor` REJECTS a
  `deadLetterQueue` given without a `sequence`, because parking is a lane
  operation. Subscribing (on-commit) delivery is gone; delivery is tracked.

  ## `kronos` takes four lists and nothing else

  ```ts
  kronos({ commandHandlers, queryHandlers, eventHandlers, states });
  ```

  Buses ride on the entries that use them, under their own names, exactly as the
  event store already did. Stores group by OBJECT identity; processors group by
  NAME, because a token persists under that name across restarts — two entries
  naming `"balances"` are one delivery, and two that name it with conflicting
  config are a boot error naming both entries.

  ## Seams carry their partition per call

  `SequencedDeadLetterQueue` now takes `processingGroup` as its first argument on
  every method, mirroring `TokenStore`'s `processorName`. One queue object is one
  table, and which partition a call touches is a property of the caller — not
  something baked into a constructor, which made `clear()` mean two different
  things depending on which object you were holding.

  ```ts
  // before
  const dlq = drizzleDeadLetterQueue(db, kronosDeadLetters, "balances");
  await dlq.enqueue(letter, uow);

  // after
  const dlq = drizzleDeadLetterQueue(db); // the table is the adapter's
  await dlq.enqueue("balances", letter, uow);
  ```

  Drizzle's table moved into the adapter and is exported as `kronosDeadLetters`
  for migrations; it is no longer passed back in.

  ## Core contains zero tracing vocabulary

  `SpanFactory`, `MetricsRecorder`, `tracingHandler`, `meteringHandler` and
  `tracingCommandBus` are out of core. Observability is a package of functions
  over the public shapes.

  ## Also

  - The named type `UnitOfWorkFactory` is deleted — seams spell it `() => UnitOfWork`.
  - `@kronos-ts/test`'s `testFixture` takes the four lists and exposes the
    `commandBus` / `queryBus` it built; there is no `processors` option.

- 4d7b0ee: Connection is an explicit resource; everything else is a function over it.

  All three transports shipped as a bundle that hid one connection behind a
  `{ components, start, close }` record. A bundle is only legitimate when its
  members share a hidden resource — so the resource is named, and each capability
  becomes a function of it.

  **RabbitMQ.** `rabbitMq(options)` is DELETED. `rabbitMqConnection(url, {
serviceName, instanceId, topology?, retry? })` is the resource — one broker
  connection, its three channels, and the lifecycle — and the buses are plain
  functions over it.

  ```ts
  // before — one bundle, both buses whether you wanted them or not
  const rabbit = await rabbitMq({
    url,
    identity: { serviceName, instanceId },
    localCommandBus: base.commandBus,
    localQueryBus: base.queryBus,
  });

  // after — the resource is named; take only the capabilities you need
  const rabbit = await rabbitMqConnection(url, { serviceName, instanceId });
  const commandBus = interceptingCommandBus(
    rabbitMqCommandBus(rabbit, base.commandBus),
    lineage
  );
  await rabbit.start(); // unchanged: bind-and-consume barrier, after handlers register
  ```

  The old channel-only `amqpConnection(url, connect)` is now `amqpChannelSource`,
  which is what a transport borrows.

  **KronosDB and Axon Server.** `kronosDb(options)` and `axonServer(options)` are
  DELETED — each opened a gRPC channel, a platform stream and a heartbeat PER
  CALL, so a service addressing N contexts paid N connections. `kronosDbConnection`
  / `axonServerConnection` own the one channel.

  `kronosDbContext(kdb, options)` — the four-components-at-once record that sat in
  between — is DELETED too, and so is Axon's `AxonServerBackend`. A context is not
  a thing you build; it is a STRING two functions take:

  ```ts
  // before — one connection per context, then a bundle per context
  const billing = await kronosDb({
    componentName,
    context: "billing",
    serializer,
    unitOfWorkFactory,
  });

  // after — one channel, N contexts, one function per seam
  const kdb = await kronosDbConnection({ componentName, serializer });
  const billingEvents = kronosDbEventStore(kdb, "billing");
  const catalogEvents = kronosDbEventStore(kdb, "catalog");
  await kdb.start(); // ONE readiness barrier, idempotent, covering every context
  ```

  Both still share the one socket — the per-call context header is the whole
  difference — and now the caller who wants only an event store builds only an
  event store.

  The SERIALIZER moves onto the connection options. It is a property of this
  client's wire, not of a context or a bus, and a store keyed by
  `(connection, context)` had nowhere honest to put it. The remaining per-bus
  knobs (flow control, load factor, query timeout, the local-shortcut flag,
  resilience) live in one trailing optional record.

  `start()` keeps the platform-start / subscriptionsAcked ordering and is
  memoised, so N contexts share one barrier. `close()` drains every bus latch
  registered on the connection before stopping the platform stream and the
  channel. `kronosDbControlPlane(kdb, app.processors)` /
  `axonServerControlPlane(conn, app.processors)` take the connection.

- 4d7b0ee: kronos is two buses and three plainly-typed lists; enhancement is a
  user-composed function.

  **`kronos({ commandBus, queryBus, commandHandlers, queryHandlers, states,
processors })` is the entire options surface.** `module()`, `AppModule`, `ModuleStores`, the `modules` array,
  `unitOfWorkFactory` and `enhance` are all DELETED. The word "module" is gone
  from kronos vocabulary.

  ```ts
  // before — a module wrapper whose only job was to hold stores
  kronos({
    commandBus,
    queryBus,
    unitOfWorkFactory: uow,
    modules: [module("billing", { eventStore }, ...billingSlice)],
  });

  // after — four named lists, persistence rides on the items that need it
  kronos({
    commandBus: correlatingCommandBus(localCommandBus(uow)),
    queryBus: correlatingQueryBus(localQueryBus(uow)),
    states: [{ ...Bill, eventStore }],
    commandHandlers: [{ ...openBill, eventStore }],
    queryHandlers: [{ ...getBill, eventStore }],
    processors: [{ ...billProjection, eventStore, tokenStore }],
  });
  ```

  The word "registration" is gone with the ceremony it named — nothing is
  registered on anything. So is the union that held the mixed list: there is no
  `Registration`/`Handler` union, no `kind` read anywhere in assembly, and no
  array-vs-record predicate. The caller says what each thing is by choosing the
  field, and `kronos` walks four plainly-typed lists.

  **Sited properties are BARE — there is no `stores` record.** `HandlerStores`
  is DELETED. A record earns its name when something is behind it — one
  connection, one transaction, one lifecycle — and nothing was: it was four
  unrelated objects in a bag. Each now rides under its own name.

  ```ts
  // before — a bag with nothing behind it
  const stores = { eventStore, snapshotStore, tokenStore, tagResolver }
  commandHandlers: billing.map((h) => ({ ...h, stores })),

  // after — the same spread, minus a level
  commandHandlers: billing.map((h) => ({ ...h, eventStore })),
  ```

  An item may carry `eventStore`, `snapshotStore?`, `tagResolver?` and an optional
  `name` for diagnostics; a processor entry additionally carries `tokenStore?`,
  `deadLetterQueue?` and `unitOfWork?` — the last two of which a TRACKING
  processor must actually be given (see below). Items sharing one `eventStore`
  OBJECT share one repository set and one stream — identity is the grouping key.
  States, command handlers and processors without an event store are a boot error
  naming the item; query handlers may legitimately have none, because a read model
  served from a projection table needs no log.

  **Processor persistence arrives at composition; the builder keeps only policy.**
  `trackingProcessor` / `subscribingProcessor` LOSE `.tokenStore(...)`,
  `.deadLetterQueue(...)` and `.unitOfWork(...)`, and the built definition no
  longer carries those values. Where a cursor is kept, where poison pills are
  parked and what transaction a batch runs in are DEPLOYMENT facts — a slice that
  names them cannot be redeployed without editing it. Everything the builder still
  has is policy: `.batchSize`, `.pollingIntervalMs`, `.errorHandler`,
  `.enqueuePolicy`, `.sequencingPolicy`, `.deadLetterListener`,
  `.resetClearsDeadLetters`, `.dlqRetryInterval`, `.initialSegmentCount`,
  `.onReset`.

  ```ts
  // before — two doors: some persistence on the builder, some on the entry
  processors: [{ ...trackingProcessor("bills").eventHandlers(...).tokenStore(ts).build(), stores }]

  // after — one door, and both topologies are one .map()
  processors: projections.map((p) => ({ ...p, eventStore, tokenStore }))              // uniform
  processors: projections.map((p) => ({ ...p, eventStore, tokenStore: tsFor(p.name),  // per-module
                                        deadLetterQueue: dlq(db, p.name) }))
  ```

  A tracking processor entry with no `tokenStore` is now a BOOT ERROR naming the
  processor. It used to fall back to a fresh in-memory cursor store, which booted
  fine and then replayed the whole log on every restart — a defect that only ever
  showed up in production as duplicate projections. Subscribing processors keep no
  cursor and need none. `deadLetterQueue` is deliberately per-ENTRY, not per log:
  the queue is keyed by sequence identifier alone, so two processors sharing one
  object would interleave each other's letters.

  `registerCommandHandlersNatively` / `registerQueryHandlersNatively` are now
  `subscribeCommandHandlers` / `subscribeQueryHandlers` — named for what they do.

  `app.stateManagers` is now keyed by the event store object rather than a module
  name. `[state, options]` tuples live in `states` and are otherwise unchanged
  apart from the state carrying its own stores.

  **The buses own the unit of work.** `localQueryBus(unitOfWork)` now captures a
  factory exactly as `localCommandBus(unitOfWork)` always has, so
  `queryGateway(bus)` needs nothing but the bus and `kronos` needs no factory at
  all. Processors name their own `unitOfWork` — there is no app-level one to
  inherit. It is a property on the processor ENTRY, alongside its stores, because
  it is a binding rather than a store and belongs with the other deployment facts.

  A TRACKING processor entry must carry BOTH `tokenStore` and `unitOfWork`, or
  `kronos` refuses to boot and names the processor. The token store guard already
  existed; the unit-of-work guard is new and rests on a sharper argument. A
  tracking processor commits a cursor alongside whatever its handlers wrote, and a
  silently-supplied bare factory makes those two unrelated effects: a crash landing
  between them either replays an event the projection already applied or skips one
  it never did. That boots clean and surfaces much later as a read model nobody
  can explain — so it is a boot error instead. Subscribing processors keep no
  cursor and need neither.

  **Enhancement is host-side data transformation.** `enhance` is gone from
  `kronos`, and the `handlerEnhancer` plumbing is gone from the processors and the
  handling modules. `tracingEnhancer`/`meteringEnhancer` are replaced by
  handler transformers named for what you get:

  ```ts
  // before — one enhancer, applied to everything, invisibly
  kronos({ enhance: (h, i) => tracing(metering(h, i), i), modules }); // gone

  // after — a map, at the call site, over the handlers you choose
  const handlers = billing
    .map(meteringHandler(recorder))
    .map(tracingHandler(spanFactory));
  ```

  `HandlerEnhancer`, `HandlerMetadata` and `multiHandlerEnhancerDefinition` are
  deleted. `openTelemetry()` now returns `{ spanFactory, tracingHandler }`, and
  `openTelemetryMetrics()` returns a transformer.

  **Tooling.** TypeScript 7 across the workspace.

  **`state()` takes correlated-tuple data, not a callback DSL.** The `on()` pairing
  helper and `EvolverRegistration` are DELETED, replaced by the same mapped-tuple
  technique the append batch API already used:

  ```ts
  // before — a builder callback whose only job was to pair the two
  state({ evolve: (on) => [on(BillOpened, (s) => …), on(LineBilled, (s, m) => …)] })

  // after — the pairing IS the data
  state({ evolve: [
    [BillOpened, (s) => ({ ...s, open: true })],
    [LineBilled, (s, m) => ({ ...s, total: s.total + m.payload.amount })],
  ]})
  ```

  Per-element inference is preserved: a wrong payload access is reported at the
  offending tuple element, not on the array as a whole.

- 4d7b0ee: kronos() flattened; interceptors and correlation are wrapper functions.

  **`kronos()` takes four named things, not a record.** `Components`,
  `inMemoryComponents` and `resolveComponents` are DELETED. Stores are module-only:
  an event store is the system of record for a bounded slice, and an app-level one
  only ever meant "whichever module forgot to say".

  ```ts
  // before — a record, with defaults filled in behind you
  kronos({
    components: inMemoryComponents({ eventStore }),
    modules: [module("billing", ...slices)],
  });

  // after — the buses are yours to build and wrap
  kronos({
    commandBus: correlatingCommandBus(localCommandBus(unitOfWork)),
    queryBus: correlatingQueryBus(localQueryBus(unitOfWork)),
    modules: [module("billing", { eventStore }, ...slices)],
  });
  ```

  `module(name, stores, ...items)` required a stores record naming an
  `eventStore`. (Both the module wrapper and the record are deleted outright by
  the flat-fields change below; what survives is that persistence is attached by
  the host, per item, at composition.) Per-state `[state, options]` tuples are
  unchanged.

  The UoW-capture trap doc moved onto `localCommandBus`, where the capture
  actually happens: the runner you hand the bus and the one you hand `kronos` have
  to be the same value, and writing them on adjacent lines is what makes that
  checkable.

  **Interceptors are wrapper functions.** `interceptingCommandBus`,
  `interceptingQueryBus`, `interceptingEventBus`, `interceptingEventStore`,
  `DispatchInterceptor`, `HandlerInterceptor` and both
  `registerDispatchInterceptor` / `registerHandlerInterceptor` are DELETED.

  ```ts
  // before — a registry, and two far-apart call sites fighting over order
  const bus = interceptingCommandBus(routing);
  bus.registerDispatchInterceptor(correlationDataDispatchInterceptor());

  // after — order is argument order
  const bus = correlatingCommandBus(routing, (m) =>
    metadataAnd(m, "tenantId", tenant)
  );
  ```

  **Providers are functions, and there are two kinds.** A `MetadataProvider` is a
  plain `(metadata: Metadata) => Metadata` handed to `correlatingCommandBus` /
  `correlatingQueryBus` — it runs per DISPATCH and sees only metadata. A
  `CorrelationDataProvider` is `(message: Message) => Record<string, string>`,
  runs ONCE per handler INVOCATION, and can see the incoming message's identifier
  — which is what `causationId` is. Neither has a factory any more:
  `messageOriginProvider`, `simpleCorrelationDataProvider`, `messageOrigin()`,
  `copyMetadataKeys()` and `defaultCorrelationDataProviders` are all DELETED. A
  host writes the rule, because the rule is two lines and reads better than a name
  for it:

  ```ts
  // before — a framework factory, and a registry to hand it to
  app.correlationDataProvider(messageOriginProvider());

  // after — a function the host names, passed where the invocation is built
  const lineage: CorrelationDataProvider = (m) => ({
    correlationId: String(m.metadata.correlationId ?? m.identifier),
    causationId: m.identifier,
  });
  trackingEventProcessor({
    ...opts,
    correlationDataProviders: [lineage, actor],
  });
  ```

  `correlationDataProviders` is gone from `kronos()`. It lives on the CONSTRUCTION
  SITE that builds the invocation wrapper — `subscribeCommandHandlers`,
  `subscribeQueryHandlers`, and all three event processors — defaulting to lineage
  alone. Note the asymmetry that makes the seam necessary: a command handler's
  unit of work is opened from `message.metadata`, so the whole inbound metadata map
  already rides forward through `ctx.send` / `ctx.append` with no provider at all;
  a processor's batch unit of work is opened from `emptyMetadata()`, so a host key
  crosses the automation boundary only if a provider extracted it.

  **One optional enhancer function.** `kronos({ enhance })` replaces
  `handlerEnhancer`. `multiHandlerEnhancerDefinition` is DELETED — two enhancers
  compose the way two functions compose, and writing it out says the nesting order
  that an array argument only implied.

  ```ts
  // before
  handlerEnhancer: multiHandlerEnhancerDefinition([tracing, metering]);

  // after
  enhance: (handler, info) => tracing(metering(handler, info), info);
  ```

  `tracingHandlerEnhancerDefinition` → `tracingEnhancer`,
  `meteringHandlerEnhancerDefinition` → `meteringEnhancer`.

- 4d7b0ee: A transport takes your local bus and returns a bus. Core learns no transport vocabulary.

  Core briefly owned a generic routing layer — `distributedCommandBus` /
  `distributedQueryBus` over a `CommandBusConnector` / `QueryBusConnector` seam,
  plus a `SubscriptionRegistry` for the query side, plus `RoutingStrategy`. All of
  it is DELETED. Nothing but a transport ever implemented those interfaces, and
  splitting one routing decision across a package boundary meant the reply
  timeout, the identity-named reply queue and the prefer-local fork lived in two
  places that had to agree.

  Every transport now exposes the SAME two-argument shape: it takes your local
  segment and returns a bus of the same type, so composition is uniform and
  interception always wraps from outside.

  ```ts
  // before — a generic router in core, a connector in the transport
  interceptingCommandBus(
    distributedCommandBus(local, rabbitMqCommandConnector(rabbit)),
    lineage
  );

  // after — the transport owns its own routing
  interceptingCommandBus(rabbitMqCommandBus(rabbit, local), lineage);
  interceptingCommandBus(kronosDbCommandBus(kdb, local), lineage);
  interceptingCommandBus(axonServerCommandBus(conn, local), lineage);
  ```

  **Deleted from `@kronos-ts/core`:** `CommandBusConnector`, `QueryBusConnector`,
  `RemoteDispatchOptions`, `SubscriptionRegistry`, `SubscriberRecord`,
  `SubscriptionDelivery`, `distributedCommandBus`, `distributedQueryBus` and their
  options types, `RoutingStrategy`, `metadataRoutingStrategy`,
  `payloadFieldRoutingStrategy`. `SerializedError` survives, moved to the
  primitives beside `generateIdentifier`. Core now contains no word for "remote".

  **`@kronos-ts/rabbitmq`** — `amqpConnection` is renamed `rabbitMqConnection`,
  and its options are exactly what the broker topology needs:
  `rabbitMqConnection(url, { serviceName, instanceId, topology?, retry? })`. The
  connector pair is gone; `rabbitMqCommandBus(rabbit, local, { preferLocal?,
timeoutMs? }?)` and `rabbitMqQueryBus(rabbit, local, { preferLocal?, timeoutMs?
}?)` absorb what the router and the connector did together. Reply timeouts moved
  from the connection to the bus, where the dispatch that waits actually is.
  Client-side routing semantics are unchanged: competing consumers on durable
  per-command queues, identity-named exclusive reply queues, correlation-id
  matched replies, dead-lettering, and the gossip subscriber mirror that lets a
  plain function predicate filter subscription queries across instances.

  **`@kronos-ts/kronosdb` and `@kronos-ts/axon-server`** — the local segment
  becomes a REAL bus. It used to be a private `Map<string, handler>`, and an
  inbound server-routed command was run in a freshly minted `unitOfWork()` that
  the bus was separately handed. Now `subscribe` registers on `local` and
  announces the name to the server, and inbound work is dispatched INTO `local`:

  ```ts
  // before — two sources of truth for one policy
  kronosDbCommandBus(connection, unitOfWork, latch, serializer, flowControl, loadFactor)

  // after — `local` carries the unit-of-work policy, and only `local`
  kronosDbCommandBus(kdb, localCommandBus(unitOfWork))
  kronosDbCommandBus(kdb, postgresUnitOfWork(pg, unitOfWork) |> localCommandBus)
  ```

  That is what makes a `postgresUnitOfWork` apply to server-routed work exactly as
  it applies to local work. Server-side routing is untouched: both are smart hubs,
  so an outbound dispatch still always goes to the server — there is no
  client-side prefer-local fork on either.

- 4d7b0ee: The unit of work is handed down as a parameter. AsyncLocalStorage is deleted.

  **`UoWRunner` hands the unit of work to the action.** Per-message state used to
  live in an `AsyncLocalStorage` holding a `Map<symbol, unknown>`; every capability
  a handler used reached into it at call time. There is now an explicit
  `UnitOfWork` handle, and it travels as an argument.

  ```ts
  // before — the action took nothing; state was ambient
  export type UoWRunner = <R>(
    metadata: Metadata | undefined,
    action: () => Promise<R>
  ) => Promise<R>;

  // after — the action is given the unit of work
  export type UoWRunner = <R>(
    metadata: Metadata | undefined,
    action: (uow: UnitOfWork) => Promise<R>
  ) => Promise<R>;
  ```

  `UnitOfWork` carries as REAL TYPED FIELDS what the resource-key map held loosely:
  `metadata`, `phase`, `closed`, the lifecycle registrations (`on` /
  `onPrepareCommit` / `onCommit` / `onAfterCommit` / `onError` / `whenComplete`),
  `correlationData()` / `contributeCorrelationData()`, the append buffer and
  sourcing infos (`uow.events`), the per-UoW state cache (`uow.stateCache`),
  `replaying`, and the adapter transaction (`transaction()` /
  `activeTransaction()` / `setTransaction()` / `setTransactionOpener()`).

  The phase model is UNCHANGED — `PRE_INVOCATION → INVOCATION → POST_INVOCATION →
PREPARE_COMMIT → COMMIT → AFTER_COMMIT`, same numeric values, same
  late-registration draining (an action registered while its own phase is running
  still runs in that phase; earlier phases are already past).

  **Deleted.** `processing-state.ts` and the whole resource-key system:
  `resourceKey` / `ResourceKey`, `getResource` / `setResource` /
  `computeIfAbsent` / `removeResource` / `hasResource` / `updateResource`,
  `withOverride`, `processingStateStorage`, `initialProcessingState`,
  `requireInvocationPhase`, and every `*_KEY` (`COMMAND_BUS_KEY`, `QUERY_BUS_KEY`,
  `TRANSACTION_KEY`, `CORRELATION_DATA_KEY`, `BUFFERED_EVENTS_KEY`,
  `SOURCING_INFOS_KEY`, `STATE_MANAGER_KEY`, `STATE_CACHE_KEY`,
  `STATE_MODULES_KEY`, `EVENT_SCHEDULER_KEY`, `REPLAY_STATE_KEY`,
  `EVENT_FLUSH_REGISTERED_KEY`, `MARKER_RESOURCE_KEY`, `TAG_RESOURCE_KEY`). Also
  gone: `getActiveTransaction` / `getOrBeginActiveTransaction`,
  `activeCorrelationData`, the module-level `contributeCorrelationData`, the
  no-arg `isReplay()`, the frozen `HANDLER_CONTEXT` / `EVENT_HANDLER_CONTEXT` /
  `QUERY_HANDLER_CONTEXT` singletons, and the `MinimalConfiguration` config-shim.

  `NoActiveUnitOfWork` and `WrongUoWPhase` REMAIN. `closed` replaces the
  ALS-absence check: a ctx used after its unit of work committed throws
  `NoActiveUnitOfWork`; a mutator called outside INVOCATION throws
  `WrongUoWPhase`.

  **Handler contexts are built fresh per invocation.** They were three frozen
  shared singletons that only worked because every capability re-resolved through
  ALS. Each is now a closure over that invocation's unit of work, the buses the
  caller already holds, and the item's stores.

  ```ts
  // before — one frozen object, every capability an ambient lookup
  export const HANDLER_CONTEXT: HandlerContext = Object.freeze({ load, append, send, … })
  handler(message, HANDLER_CONTEXT)

  // after — a closure over this invocation's unit of work
  handler(message, handlerContext({ uow, stateManager, commandBus, queryBus, eventScheduler }))
  ```

  `handlerContext` / `eventHandlerContext` / `queryHandlerContext` are exported.
  Contexts gain `unitOfWork`, `contributeCorrelationData`, and — on the event and
  command contexts — `isReplay()`, which replaces the deleted module-level
  `isReplay()`.

  **Correlation lineage rides on the message.** `correlatingCommandBus` /
  `correlatingQueryBus` no longer read ambient correlation data; they apply their
  `MetadataProvider`s and nothing else. `ctx.send` / `ctx.query` stamp the unit of
  work's lineage onto the outgoing message BEFORE any bus sees it, so the local
  and the remote branch carry identical metadata. End-to-end lineage behaviour is
  unchanged. `applyCorrelationData(uow, message, providers)` takes the unit of
  work first.

  **`TokenStore` and `SequencedDeadLetterQueue` take the unit of work as a
  trailing parameter**, on every method. It is OPTIONAL, because the lifecycle and
  admin paths (`initializeSegments`, the startup `get`, `resetTokens`, `clear`,
  `sequenceIdentifiers`) legitimately run outside any unit of work — exactly where
  the old permissive `getActiveTransaction()` returned `undefined`.

  ```ts
  // before
  store(processorName: string, segment: number, token: TrackingToken): Promise<void>
  enqueue(letter: DeadLetter): Promise<void>

  // after
  store(processorName: string, segment: number, token: TrackingToken, uow?: UnitOfWork): Promise<void>
  enqueue(letter: DeadLetter, uow?: UnitOfWork): Promise<void>
  ```

  Every implementation follows suit — the in-memory ones plus `drizzle`, `knex`,
  `kysely`, `postgres`, `prisma` and `typeorm`. Their writer helper changes shape
  and nothing else:

  ```ts
  // before
  function getDb() {
    return getActiveTransaction<DrizzleTransaction>() ?? config.db;
  }

  // after
  function getDb(uow?: UnitOfWork) {
    return uow?.activeTransaction<DrizzleTransaction>() ?? config.db;
  }
  ```

  `EventScheduler.schedule/cancel`, `EventSink.publish` and
  `EventStorageEngine.append/appendEvents` gain the same trailing `uow?`, so a
  scheduler insert, an event append and a token write inside one unit of work land
  in one adapter transaction.

  **Bus signatures.** `CommandBus.subscribe` and `QueryBus.subscribe` hand the unit
  of work to the handler: `(message, uow) => Promise<unknown>`. `QueryBus.query`
  takes a trailing `uow?` — passing one NESTS the read in that unit of work, which
  is how `ctx.query` shares the handler's transaction. `QueryBus.emitUpdate` /
  `completeSubscription` / `completeSubscriptionExceptionally` take a trailing
  `uow?` so updates defer to its AFTER_COMMIT. `CommandBus.dispatch` deliberately
  does NOT take one: every command is its own fresh unit of work.

  `runInNewUoW` (always fresh) and `runInUoW` (reuse if given) stay distinct;
  `runInUoW(uow, metadata, action, runner?)` now expresses "is one active" as
  "was one passed in".

### Patch Changes

- 4d7b0ee: The `extensions/` directory is gone, and so is the concept.

  ```
  packages/{core,test,rabbitmq,kronosdb,axon-server,postgres,drizzle,knex,kysely,prisma,typeorm,otlp}
  ```

  An "extension" implied a plugin contract that this framework does not have and
  does not want: every one of these is a package of ordinary functions over the
  public core shapes, no more privileged than something you write yourself. Nested
  under `extensions/` they read as a second tier, which made "should this be core
  or an extension?" a question anybody could ask about anything.

  Published package names are unchanged; only repository paths, the workspace
  globs, the tsconfig include and the CI globs moved.

- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
- Updated dependencies [4d7b0ee]
  - @kronos-ts/core@0.2.0

## 0.4.2

### Patch Changes

- Updated dependencies [2f42ed2]
  - @kronos-ts/messaging@0.11.0
  - @kronos-ts/eventsourcing@0.4.2
  - @kronos-ts/modelling@0.3.2

## 0.4.1

### Patch Changes

- Updated dependencies [9ad1a3c]
  - @kronos-ts/eventsourcing@0.4.1
  - @kronos-ts/messaging@0.10.1
  - @kronos-ts/modelling@0.3.1

## 0.4.0

### Minor Changes

- b46a045: Functional composition — the container is gone.

  BREAKING. The app builder, slot registry, decorator pipeline, lifecycle
  stages, extensions-as-mutators and `defineModule` are removed. The entry
  point is `kronos({ components, modules })`; a module is
  `module(name, overrides?, ...registrations)` with per-state snapshot
  options as `[state, options]` tuples; dependencies are plain function
  arguments.

  Handlers receive their capabilities as a typed context argument
  (`load`/`append`/`send`/`emitUpdate`/`schedule`/`transaction`); the
  module-level `append`/`load`/`send`/`emitUpdate` helpers are no longer
  exported. Query handlers get a read-only context (`load`/`transaction`).
  `append` accepts a batch of `[descriptor, payload]` tuples. `on()` is
  evolver/query only; `onEvent()` is removed.

  Every backend extension is an async factory returning
  `{ components, start(), close() }` with a uniform no-arg `start()`.
  Remote processor administration moved to opt-in control planes
  (`kronosDbControlPlane`, `axonServerControlPlane`) fed by
  `app.processors`. Correlation lineage now survives distributed dispatch
  (interception sits above the local/remote fork) and is seeded from
  incoming messages in the invocation wrappers. Axon reconnect detection is
  armed by the data path, independent of the control plane.

  All 59 `create*`-prefixed factories are renamed to what they return
  (`inMemoryEventStore`, `localCommandBus`, `postgresEventStore`, …).
  Drizzle stores no longer take the ORM operator bundle — only
  `{ db, table }`.

### Patch Changes

- Updated dependencies [b46a045]
  - @kronos-ts/messaging@0.10.0
  - @kronos-ts/eventsourcing@0.4.0
  - @kronos-ts/modelling@0.3.0

## 0.3.11

### Patch Changes

- Updated dependencies [f3f9fbc]
  - @kronos-ts/common@0.1.2
  - @kronos-ts/messaging@0.9.2
  - @kronos-ts/modelling@0.2.10
  - @kronos-ts/eventsourcing@0.3.3
  - @kronos-ts/app@0.5.3

## 0.3.10

### Patch Changes

- Updated dependencies [ad944b9]
  - @kronos-ts/messaging@0.9.1
  - @kronos-ts/app@0.5.2
  - @kronos-ts/eventsourcing@0.3.2
  - @kronos-ts/modelling@0.2.9

## 0.3.9

### Patch Changes

- Updated dependencies [9eb84ff]
  - @kronos-ts/messaging@0.9.0
  - @kronos-ts/app@0.5.1
  - @kronos-ts/eventsourcing@0.3.1
  - @kronos-ts/modelling@0.2.8

## 0.3.8

### Patch Changes

- Updated dependencies [56bfb6d]
- Updated dependencies [56bfb6d]
- Updated dependencies [56bfb6d]
  - @kronos-ts/messaging@0.8.0
  - @kronos-ts/app@0.5.0
  - @kronos-ts/eventsourcing@0.3.0
  - @kronos-ts/modelling@0.2.7

## 0.3.7

### Patch Changes

- Updated dependencies [dafdf12]
  - @kronos-ts/messaging@0.7.0
  - @kronos-ts/app@0.4.1
  - @kronos-ts/eventsourcing@0.2.3
  - @kronos-ts/modelling@0.2.6

## 0.3.6

### Patch Changes

- Updated dependencies [291acd2]
- Updated dependencies [291acd2]
  - @kronos-ts/messaging@0.6.0
  - @kronos-ts/app@0.4.0
  - @kronos-ts/eventsourcing@0.2.2
  - @kronos-ts/modelling@0.2.5

## 0.3.5

### Patch Changes

- Updated dependencies [4ac26c0]
  - @kronos-ts/eventsourcing@0.2.1
  - @kronos-ts/app@0.3.4
  - @kronos-ts/messaging@0.5.1
  - @kronos-ts/modelling@0.2.4

## 0.3.4

### Patch Changes

- Updated dependencies [6a3dca4]
  - @kronos-ts/eventsourcing@0.2.0
  - @kronos-ts/messaging@0.5.0
  - @kronos-ts/app@0.3.3
  - @kronos-ts/modelling@0.2.3

## 0.3.3

### Patch Changes

- Updated dependencies [dc0f67e]
- Updated dependencies [f5ed7da]
  - @kronos-ts/messaging@0.4.0
  - @kronos-ts/app@0.3.2
  - @kronos-ts/eventsourcing@0.1.5
  - @kronos-ts/modelling@0.2.2

## 0.3.2

### Patch Changes

- Updated dependencies [4b8faa5]
  - @kronos-ts/messaging@0.3.1
  - @kronos-ts/app@0.3.1
  - @kronos-ts/eventsourcing@0.1.4
  - @kronos-ts/modelling@0.2.1

## 0.3.1

### Patch Changes

- Updated dependencies [c1a1cf5]
- Updated dependencies [74dc43d]
  - @kronos-ts/modelling@0.2.0
  - @kronos-ts/app@0.3.0
  - @kronos-ts/messaging@0.3.0
  - @kronos-ts/eventsourcing@0.1.3

## 0.3.0

### Minor Changes

- Add distributed subscription queries via a gossip-mirror subscriber registry.
  Every `subscribe` publishes a claim over a fanout gossip exchange; each
  instance maintains a cluster-wide `Map<subId, SubscriberRecord>` mirror.
  `emitUpdate` walks the local mirror (where every subscriber's payload lives),
  applies the `SubscriptionFilter`, and routes per-subscriber delivery over a
  direct exchange keyed by the owner's instanceId — so function-form filters
  work across instances by executing colocated with their payloads. A joiner
  publishes a syncRequest on connect and peers re-broadcast owned claims to fill
  its mirror. Topology: `kronos.subscribers.gossip` (fanout) +
  `kronos.subscribers.direct` (direct). Instance-death failover and owner
  election are out of scope.

### Patch Changes

- Updated dependencies
- Updated dependencies
  - @kronos-ts/messaging@0.2.0
  - @kronos-ts/app@0.2.0
  - @kronos-ts/eventsourcing@0.1.2
  - @kronos-ts/modelling@0.1.2

## 0.2.1

### Patch Changes

- Publish via `bun publish` so `workspace:*` resolves to concrete versions in published manifests. Previously `changeset publish` shelled out to `npm publish`, which does not understand Bun's workspace protocol, leaving literal `"workspace:*"` strings in published manifests and breaking installs for consumers.
- Updated dependencies
  - @kronos-ts/common@0.1.1
  - @kronos-ts/messaging@0.1.1
  - @kronos-ts/modelling@0.1.1
  - @kronos-ts/eventsourcing@0.1.1
  - @kronos-ts/app@0.1.1

## 0.2.0

### Minor Changes

- f50be5e: Add distributed query transport. The RabbitMQ extension now decorates the
  `queryBus` alongside the `commandBus`: direct request/reply queries route over a
  dedicated `kronos.queries` exchange with per-query handler queues and a
  per-process reply queue, mirroring the command transport. Subscription queries
  remain process-local. Adds a `queries` config block (`preferLocalHandlers`,
  `alwaysUseDistributedBus`, `defaultTimeoutMs`).

  The command and query transports now share a single broker connection (one per
  process), each taking its own channel, instead of opening a connection each.

## 0.1.1

### Patch Changes

- Correct the package description — the RabbitMQ extension provides distributed
  command and query transport, not event transport.
