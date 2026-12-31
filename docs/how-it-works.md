# How it works

Seven concepts. Each section says what the thing is, and shows the code that is
it. Everything here is `@kronos-ts/core`.

## Messages and descriptors

A descriptor declares a message type: a qualified name, a payload schema, a
result schema (required for a query, optional for a command, absent for an
event), and — for events — how tags come off the payload.

The payload schema is any [Standard Schema](https://standardschema.dev) — zod,
valibot, arktype, or one you write by hand. Core depends on none of them; the
examples here use zod because it is what most people reach for, and the
inference is the same whichever you pick.

```ts
const ns = withNamespace("university")

const SubscribeStudent = ns.command("SubscribeStudent", {
  payload: z.object({ courseId: z.string(), studentId: z.string() }),
})

const StudentSubscribed = ns.event("StudentSubscribed", {
  payload: z.object({ courseId: z.string(), studentId: z.string() }),
  tags: { courseId: (p) => p.courseId, studentId: (p) => p.studentId },
})

const GetCourseView = ns.query("GetCourseView", {
  payload: z.object({ courseId: z.string() }),
  result: z.object({ courseId: z.string(), name: z.string(), enrolled: z.number() }),
})
```

`withNamespace(ns)` returns `{ command, event, query }`. The unprefixed
`command({ name: qn(ns, name), … })`, `event({ … })` and `query({ … })` do the
same with the qualified name written out.

`tags` is a **record of extractors**, and this shape is load-bearing. The
record's own keys *are* the tag keys, so the framework knows which tags an event
type carries without running anything — which is what lets a state derive its
DCB query per event type (below). An extractor returns the value for its key —
or several values, when one fact is about several entities, and the event then
carries one tag per value under that key:

```ts
const CopiesRelabelled = event({
  name: qn("library", "CopiesRelabelled"),
  payload: z.object({ copyIds: z.array(z.string()), shelf: z.string() }),
  tags: { copyId: (p) => p.copyIds },   // copyId=a, copyId=b, … — a state for any of them sees it
})
```

Returning `undefined` or `[]` carries no tag under that key for that payload.
An event with no `tags` at all has a known key set — the empty one — so a state
that folds it is refused at boot for sharing no key with it.

`query` is one exported binding doing two jobs — `query({ name, payload, result })`
declares a query type, `query(bus, descriptor, payload)` dispatches one. Arity
tells them apart: the declaration takes a single definition object, the dispatch
takes a bus first.

### The four faces of a descriptor

A descriptor is not a type declaration that then gets out of the way. It is the
value you keep passing, and it has exactly four faces — every one of them a
function of `(descriptor, …)`:

| Face | What it looks like | What it is |
| --- | --- | --- |
| **DECLARE** | `const SubscribeStudent = ns.command("SubscribeStudent", { payload })` | the descriptor is born |
| **CONSTRUCT** | `send(bus, SubscribeStudent, payload, metadata)` · `ctx.append(StudentSubscribed, payload)` | hand it the parts, get a message |
| **ACCEPT** | `commandHandler(SubscribeStudent, ({ payload }) => …)` | take its message apart |
| **MATCH** | `is(message, StudentSubscribed)` | ask whether a message is one of these |

Read that column again: the descriptor is an **argument** at every face except
the first. That is why validation needs no registry and no `.register()` call —
a schema registry exists to answer "which schema goes with this type name", and
at every site where the question could arise the answer is already in your hand.
`validate(descriptor, payload)` is the whole mechanism, and
`validatingHandler(next, descriptor)` is it composed at the entry. See
[the validation section](#validation-the-gate) and
[the edge idiom](building-an-application.md#the-edge-is-yours).

## The unit of work

`unitOfWork()` is the one primitive in core. It is scoped to a **task's
processing**, not to a message: a command bus opens one per command, an event
processor opens one per *batch*. So it holds no message and no message metadata.

It drives a fixed phase protocol:

```ts
export const Phase = {
  PRE_INVOCATION: "pre-invocation", // transaction begin
  INVOCATION: "invocation", // the handler runs
  PREPARE_COMMIT: "prepare-commit", // event flush, token store write
  COMMIT: "commit", // driver transaction commit
  AFTER_COMMIT: "after-commit", // subscription updates, notifications
} as const
```

```ts
await unitOfWork().execute(async (uow) => {
  uow.onPrepareCommit(() => { /* flush the event buffer */ })
  uow.onCommit(async () => { /* commit the driver transaction */ })
  uow.onAfterCommit(() => { /* publish subscription updates */ })
  uow.onError((error, phase) => { /* rollback, compensate */ })
})
```

`execute` drives the protocol; one unit of work executes exactly once. It also
carries `events` (the buffer `ctx.append` writes into, plus one `SourcingInfo`
per `ctx.load` — those two together become the DCB append condition),
`stateCache` (so a repeated `load` of the same state does not re-source, and an
`append` evolves the cached state), and `replaying`.

**There is no correlation surface here either.** A unit of work is pure task
lifecycle and never will carry anything: carrying metadata from one message to
the next lives entirely in the invocation's closure, held by `correlatingHandler`
— see the section below.

**There is no transaction surface here.** No `uow.transaction()`, no
`ctx.transaction`. A transaction is a fact about a driver and only the adapter
that owns the driver can type it, so each persistence package keeps its
transaction in package-private state keyed by the unit of work and exports a
typed accessor pair. The registry/factory/accessor glue behind that pair is
package-private too: it only ever needed the PUBLIC phase API (`uow.on(Phase.
COMMIT, …)`, `uow.onError(…)`), which made it a helper. The postgres family
binds its transaction lazily — a pure read never opens one.

The unit of work is **handed down, never ambient**. It reaches infrastructure as
a trailing parameter (`tokenStore.storeToken(name, token, uow)`), and it reaches
handlers only through the `ctx` built around it. Nothing reads it from a global,
which is why a capability used outside a handler is a compile error. A `ctx`
that outlives its unit of work throws `NoActiveUnitOfWork` off the `closed`
flag; a mutating capability called from a lifecycle hook throws `WrongUoWPhase`.

## Buses

A bus is a record of functions. That is the whole definition.

```ts
type CommandBus = {
  dispatch(message: CommandMessage): Promise<unknown>
  subscribe(commandName: string, handler: (m, uow) => Promise<unknown>): void
}
```

`dispatch` takes no unit of work, deliberately: every command — primary, or
dispatched from inside another handler via `ctx.send` — is handled in its **own
fresh** unit of work, so there is nothing to hand in. Commands compose by
independent commit, not by sharing a transaction. `QueryBus.query(message)` is
the same story: a query is **always its own task**, whether it arrived at the
edge or from `ctx.query` inside a handler — a read never shares the caller's
transaction, clock or correlation. That is also why a query bus is built from
the plain `unitOfWork` factory rather than a persistence family's — a read
needs no transaction to join, so minting one would be pure waste. (An earlier
design let a co-located read nest into the caller's unit of work; that made a
co-located read behave differently from a remote one, and let a nested read
overwrite the caller's correlation.)

`localCommandBus(unitOfWork)` and `localQueryBus(unitOfWork)` are the local
segments — an in-process handler map, plus the factory that opens a unit of work
per dispatch.

A transport is not a bus implementation you select. It is a function that takes
**your** local segment and returns a bus of the same shape:

```ts
rabbitMqCommandBus(local, rabbit)   // over the broker; inbound runs through YOUR local bus
kronosDbCommandBus(local, kdb)      // inbound from the server runs through YOUR local bus
```

A transport sends everything over the wire. To let a handler that is subscribed
in this process answer without it, wrap the transport in
`localFirstCommandBus(transport, local)` or `localFirstQueryBus(transport, local)`,
where `local` is the bus the transport subscribes handlers on. Work handed to
`local` is local work: the transport's shutdown, request limits and timeouts do
not cover it.

With RabbitMQ, local-first also routes a subscription's initial query to a
co-located handler. The connection still owns cross-node updates. Registration
goes through the broker before the initial query starts. Emitters consume
earlier announcements before evaluating structured or function filters.
The initial result and stream can overlap, so use idempotent updates.

The subscription registry reconciles active IDs every 10 seconds and expires
peers on the first sweep after 30 seconds without a heartbeat (up to 40 seconds
after the last heartbeat). Upgrade RabbitMQ participants together. Older nodes
do not announce heartbeats, so upgraded peers can expire their subscriptions.
A newly joined emitter can miss updates while it learns existing subscriptions.
With KronosDB, every instance that handles a query holds its subscription
queries, not only the instance the server asked for the initial result. The
instance that calls `emitUpdate` is whichever projected the event, and its
filter is a function of that process, so the server gives each subscription to
all of them: an update reaches the subscriber whichever instance emits it, and
so does a completion. An instance that starts later is given the subscriptions
that are open, and a subscription goes on while any instance still handles its
query. Two instances that emit the same update send it twice. This needs
KronosDB 0.19 or later. An older server gives a subscription only to the
instance it asked, and an update any other instance emits reaches nobody.

Live updates use mandatory routing
and publisher confirms on the standard connection. A broker confirmation does
not guarantee the client read the update. A disconnect ends the stream with
an error. Open a replacement connection and resubscribe for a fresh snapshot.
There is no replay of missed updates. Direct sends reject on transport errors.
After commit, a failed delivery logs a warning and subsequent updates still run.
Retrying the committed transaction could duplicate its effects. Without a distributed bus, only local
subscribers receive updates, even when replicas share PostgreSQL.

Core never learns the word "remote". Routing lives with the wire format that
determines it.

### Interception

One seam, one function:

```ts
type Intercept<M extends Message = Message> = (message: M) => M
```

Not a list, not a registry. Plurality composes in function space, where the
order is written down and readable:

```ts
const tenancy: Intercept<CommandMessage> = (m) => ({
  ...m,
  metadata: { ...m.metadata, tenantId: "acme" },
})

const commandBus = interceptingCommandBus(
  localCommandBus(unitOfWork),
  (m) => tenancy(correlation(m)),
)
```

It takes the whole message, not its metadata, because `causationId` is the
message's *identifier* and that does not appear in metadata.

The wrap goes on the **outside** of a transport —
`interceptingCommandBus(localFirstCommandBus(rabbitMqCommandBus(local, rabbit), local), correlation)`
— so it covers both the local branch and the wire. Wrapping on the
inside is the classic correlation defect: commands that leave over the wire carry no
correlation at all.

### Correlation

```ts
export const correlation = <M extends Message>(message: M): M => ({
  ...message,
  metadata: {
    ...message.metadata,
    correlationId: String(message.metadata.correlationId ?? message.identifier),
    causationId: String(message.metadata.causationId ?? message.identifier),
  },
})
```

Both fields **seed**; neither clobbers. That `??` on `causationId` is the whole
point. `correlation` seeds *roots* — messages born at an edge with no cause.
Every subsequent hop is stamped by a wrapped HANDLER, not by the bus (next
section). An unconditional `causationId: message.identifier` at the bus edge
would overwrite that and collapse the causal graph into self-loops.

Applying `correlation` twice is a no-op on both fields, which is what lets a
transport bus wrap a local segment that is itself intercepting.

## Correlation: the functions you wrap in

**Correlation is the carrying mechanism** — metadata jumping from the message a
handler is handling onto every message that handling gives birth to, and from
there onto everything *those* births cause. The correlationId/causationId pair
is the *default cargo* of that mechanism, not the mechanism itself.

Core carries nothing. `ctx.send`, `ctx.query`, `ctx.append`, `ctx.schedule` and
`ctx.scheduleAfter` each take a trailing `metadata?`, and a birth's metadata is
*exactly* that argument. One function turns that into propagation:

```ts
correlatingHandler(h.handler)
```

Wrapped, `h.handler` gives birth to messages carrying `messageOrigin(parent)` —
the default cargo:

```ts
export const messageOrigin = (parent: Message): Metadata => ({
  correlationId: String(parent.metadata.correlationId ?? parent.identifier),
  causationId: String(parent.identifier),
  ...(typeof parent.metadata.traceparent === "string" ? { traceparent: parent.metadata.traceparent } : {}),
})
```

The asymmetry is the rule. `correlationId` is the **chain**: inherited when the
parent has one, seeded from the parent otherwise. `causationId` is the
**parent**, unconditionally — never the parent's own causationId, which would
name the grandparent and collapse the chain. So an automation's dispatched
command is caused by the *event it reacted to*, not by the command that appended
that event.

A host that carries more spreads the default rather than replacing it:

```ts
correlatingHandler(h.handler, (m) => ({
  ...messageOrigin(m),
  actor: String(m.metadata.actor ?? ""),
}))
```

### The cargo lives in the invocation, not the task

`from(message)` is computed **once per invocation** and held in that
invocation's own closure; the context's birth verbs are wrapped to overlay it
through their trailing `metadata` parameter. Nothing is written onto the unit
of work — there is no map to compose there any more, and no task type to name:

```ts
correlatingHandler<M extends Message, C, R>(
  next: (message: M, context: C) => R,
  from: (message: Message) => Metadata = messageOrigin,
): (message: M, context: C) => R
```

`C` in, `C` out — the wrapper demands nothing of the context and adds nothing
to what a wrapped handler asks a bus for. A wrapped handler wires against
exactly the buses and processors the unwrapped one did, bare `unitOfWork`
included:

```ts
kronos({
  commandHandlers: [{
    ...h,
    handler: correlatingHandler(h.handler),
    commandBus: localCommandBus(unitOfWork),   // ← no error: nothing was ever demanded
  }],
})
```

This used to be a demand on the wrapper's *output* — `ctx.unitOfWork:
CorrelatingUnitOfWork` — written by composing `correlating(unitOfWork())` into
the task itself. That map is gone. The reason: it was per-*task*, not
per-*invocation* — a nested handling on the same task (a processor batch
delivering several events) overwrote its caller's cargo, so a message sent
after the nested handling claimed the wrong cause. Held in the closure, two
invocations on one task cannot see each other's cargo, which is also what
`ctx.query` and `ctx.send` — each its own fresh task — need: nothing about a
task's *type* has to change for correlation to reach across that boundary.

## Validation: the gate

The fourth mechanism, and the same shape as the other three: a function you
compose, not a thing you configure. It is two exports.

```ts
validate(descriptor, payload)              // the primitive, anywhere
validatingHandler(next, descriptor)        // the mechanism, at the entry
```

**There is no registry, and nothing to register.** Look back at the four faces: a
descriptor is an *argument* at every site where validation could be a question,
and it carries its own payload schema. A schema registry exists to answer "which
schema goes with this type name" — a question that only arises somewhere holding
a name and not a descriptor, which used to be the serializer. So the serializer
went back to doing one thing (encoding) and the check moved to where the
descriptor already is.

```ts
kronos({
  commandHandlers: handlers
    .map((h) => ({ ...h, handler: validatingHandler(h.handler, h.descriptor) }))
    .map((h) => ({ ...h, commandBus, queryBus, eventStore })),
})
```

Wrapped, a handling is gated in both directions. **Inbound**, the message's
payload is checked against the entry's own descriptor — a message off a wire is
a claim, not a fact. **Outbound**, every birth verb the context has is wrapped,
and each checks its payload against the descriptor *it* was called with. That
second half is the one that matters most:

```ts
// the log never accepts a lie
ctx.append(Charged, { accountId })     // ← missing `amount`: throws HERE,
                                       //   not in a replay years from now
```

**The answer** a command or query handler returns is checked against the entry's
descriptor's `result` schema. A bad answer throws inside the handler's unit of
work, so a command's appended events roll back with it. A command that declares
no `result` is not checked, and `ctx.emitUpdate` is not wrapped.

**The parsed value replaces the input**, on every path. Standard validation is a
*parse* — coercions, defaults and transforms are part of what a schema says — so
the handler is handed the message the schema produced, each verb gives birth
to the produced value, and the caller gets the parsed answer.

`ctx.send` and `ctx.query` already answer promises, so a schema that validates
asynchronously is simply awaited. `ctx.append` returns `void` and `ctx.schedule`
(where the log provides it)
builds its message in the caller's turn, so an async schema *there* throws,
naming the message type and the verb. Use `validate` yourself at the edge, where
you can await, and the birth verbs never see the question.

Validation asks the context for nothing, so — like `correlatingHandler` — it
adds no demand: a validated handler wires against exactly the buses the
unvalidated one did, and the wrappers compose in any order.

## Handlers and the three contexts

A handler is a function of `(message, ctx)`. Which `ctx` you get is the safety
model — the capabilities you must not have are *absent from the type*, not
merely discouraged.

```ts
type EventHandlerContext<E extends EventStore = EventStore, Q extends QueryBus = QueryBus, U extends UnitOfWork = UnitOfWork> =
  { load · source · send · query · isReplay() · unitOfWork: U }
  & SuppliedScheduleCapability<E>       // schedule · scheduleAfter · cancelSchedule — only when the log holds deadlines
  & SuppliedSubscriptionCapability<Q>   // emitUpdate — only when the bus can serve live subscribers
type CommandHandlerContext<E, Q, U> = EventHandlerContext<E, Q, U> & { append }
type QueryHandlerContext<U extends UnitOfWork = UnitOfWork> = { load · source · query · unitOfWork: U }
```

The parameters are the *supply* side: the entry threads its log (`E`), its
query bus (`Q`) and its task (`U`) in, and slice code never writes them. A
handler *demands* a tier by intersecting the capability it calls —
`ctx: EventHandlerContext & ScheduleCapability` — and the entry that places it
must carry a log that supplies it.

**A context is assembled by intersection.** The first line is what every handling
gets; the other two are what the entry's *log* and *bus* contribute, and against
a log or bus that was never wrapped they resolve to `unknown` and vanish. So the
three scheduling verbs and `emitUpdate` are structurally *absent* rather than
present-and-failing — the diagnostic is "property does not exist", at the call
site. Snapshotting adds no context member at all: `snapshot(state, key, when)` says a
state wants caching, `ctx.load` asks the entry's log for it, and a policy loaded
through a log that cannot serve it throws at runtime, on the first load — see
[Snapshotting](#snapshotting-a-cache-over-the-fold).

`U` is whatever the seam's unit-of-work factory mints, `E` is the entry's log and
`Q` its query bus. All three default — `UnitOfWork`, `EventStore`, `QueryBus` —
so a handler that wants nothing special writes nothing special.

### Name your app's context once

A demand names only what it uses, and it says so by **intersecting a face** —
never by restating parameters it has no opinion about.
But an app that depends on several capabilities would then repeat the same
intersection in every handler, and every handler would have to be edited the
day the deployment learns a new trick. So name it once, in your own vocabulary:

```ts
// yours, in your app — not something the framework ships
type UniversityCommandContext =
  CommandHandlerContext & ScheduleCapability & SubscriptionCapability

const enrollStudent = commandHandler(EnrollStudent, async ({ payload }, ctx: UniversityCommandContext) => {
  const course = await ctx.load(Course, { courseId: payload.courseId })   // any state, snapshotting or not
  ctx.append(StudentEnrolled, payload)
  await ctx.scheduleAfter(EnrollmentLapses, payload, 86_400_000)          // needs the schedule tier
  ctx.emitUpdate(WatchCourse, (q) => q.courseId === payload.courseId, …)  // needs the subscription tier
})
```

One word per handler, one line to change when the app's floor moves — and the
line still reads as a floor, so every entry is checked against it exactly as
before. The per-package `<Pkg>CommandContext` / `<Pkg>EventContext` aliases
adapter packages used to ship are gone — a host names its own context once, in
its own vocabulary, the way `UniversityCommandContext` does above.

Keep it a *floor*, not a description of your infrastructure: name the
capability tiers you use, never a concrete store or bus type. `state()` and the
entries do the rest.

**A query context cannot `send`.** Dispatching a command from a query breaks
command/query separation, so there is no `send` on it — and no `append`, because
a query must not write. `query` *is* there: a read composing another module's
read stays a read.

**An event context cannot `append`.** An automation is a stateful reactor: it
loads decision state and expresses intent as a *command*. Since `dispatch` always
opens a fresh unit of work, the command handler is its own atomic
decide-and-append boundary with the full DCB treatment. Appending from inside a
processor's unit of work would bypass that boundary, so the type makes it
unrepresentable.

```ts
const subscribe = commandHandler(SubscribeStudent, async ({ payload }, ctx) => {
  const s = await ctx.load(Subscription, payload)
  if (!s.registered) throw new Error("student is not registered")
  if (s.taken >= s.capacity) throw new Error("course is full")
  ctx.append(StudentSubscribed, payload)
})

const closeWhenFull = eventHandler(StudentSubscribed, async ({ payload }, ctx) => {
  const s = await ctx.load(Subscription, payload)
  if (s.taken >= s.capacity) await ctx.send(CloseEnrollment, { courseId: payload.courseId })
})

const getCourseView = queryHandler(GetCourseView, async ({ payload }) =>
  views.get(payload.courseId))
```

The context is built fresh per invocation as a closure over that invocation's
unit of work, buses and stores. `ctx.append` **buffers**; the command path's
PREPARE_COMMIT flush turns the buffer plus the sourcing infos into one
conditional event-store write — that write *is* the DCB consistency check.
`ctx.append` also evolves the cached state, so a handler that appends and then
loads sees its own writes.

`ctx.unitOfWork` is how a handler reaches a transaction:
`activePostgresTransaction(ctx.unitOfWork) ?? db` to write inside whatever is
already open, or `await postgresTransaction(ctx.unitOfWork)` to open one.

## States and the derived DCB query

A state is a decision model: an id schema, the tags it is scoped by, and one
`evolve` tuple — the initial state at position zero, then a `[EventDescriptor, fold]`
pair per event type it folds.

```ts
const Subscription = state({
  id: { courseId: z.string(), studentId: z.string() },
  tags: (id) => ({ courseId: id.courseId, studentId: id.studentId }),
  evolve: [
    (id) => ({ courseId: id.courseId, capacity: 0, taken: 0, registered: false }),
    [CourseCreated,     (s, { payload }) => ({ ...s, capacity: payload.capacity })],
    [StudentRegistered, (s) => ({ ...s, registered: true })],
    [StudentSubscribed, (s) => ({ ...s, taken: s.taken + 1 })],
  ],
})
```

`evolve` is correlated-tuple **data**, not a builder. Element zero is *always*
the initial state: the fold is `cases.reduce(...)` starting from `evolve[0](id)`, and it
is the evolver of nothing — which is why it lives in the same list rather than in
a field beside it. `S` is fixed by it before the cases are checked, and each
pair is checked against *its own* descriptor rather than a union, so a wrong
`payload` access is reported at that pair.

**The initial state is handed the id.** Being the evolver of nothing is not the same as
being the knower of nothing: no event has been folded yet, so the identity is the
one thing a zeroth state can honestly know, and a fold that carries its own key
no longer has to wait for an event to tell it what it already is. The `id` is the
same inferred record `tags` takes. An initial state that does not care *declines* the
argument by writing none — `() => ({ … })` stays assignable to `(id) => S` by
TypeScript's arity rule, which is why most folds never mention one.

A state that snapshots is the state wrapped — `snapshot(Course, "course-v1",
afterEvents(50))`. `key` is a string *you* wrote: it is where entries are filed,
and changing it is how you throw them away. `when` is a plain predicate over what
the load cost. Where the snapshot lands is a site fact: the entry's `eventStore`,
which must have been wrapped in its family's `…SnapshottingEventStore`. Both
halves have to be present, and a cached state loaded through a log that cannot
serve one throws on the first load, naming the wrapper. See
[Snapshotting](#snapshotting-a-cache-over-the-fold).

You never write the query. It is derived, **per event type**, from tags × evolve:
for each folded type, the state's tag record is intersected with the tag keys
that type declares; the distinct intersections become the query's items (items
are ORed, tags within an item are ANDed); and a type joins every item whose tag
set it declares in full.

For the state above that derivation produces, verbatim:

```json
[
  { "tags": { "courseId": "cs-101" },
    "types": ["university.CourseCreated", "university.StudentSubscribed"] },
  { "tags": { "studentId": "stu-1" },
    "types": ["university.StudentRegistered", "university.StudentSubscribed"] }
]
```

That is the multi-stream DCB scope — an OR across two streams — from one plain
tag record, with no OR written by hand. **One record is the answer, including
for multi-stream states.** The array form of `tags` is an *override* that
replaces per-type derivation with a blunt OR (every record paired with every
folded type, intersection not consulted); reach for it only when you genuinely
need a scope the intersection cannot express.

Notice that `StudentSubscribed` rides the `courseId` item as well as its own.
That is the step that makes a capacity check correct: the state sees *other*
students' subscriptions to the same course. Pinning it to `courseId AND
studentId` would silently drop them — an under-sourced fold, and an append
condition too narrow to catch the very conflict it exists to catch.

One failure is a boot error rather than a silent no-op: a folded event sharing
*no* tag key with the state, because that fold can never fire — it is a
modelling mistake.

**A case matches by name and version**, the rule `is()` applies. A state whose
only case is the current `SaleRecorded` (2.0) passes a stored `SaleRecorded`
1.0 by; it never sees a payload shaped for another version. A state that reads
both names both, one case each, and when both versions hold the fields it reads
the two cases can share one function typed on those fields:

```ts
const added = (s: Totals, { payload }: EventMessage<{ amount: number }>) => ({ total: s.total + payload.amount })

const AllSales = state({
  id: { registerId: z.string() },
  tags: (id) => ({ registerId: id.registerId }),
  evolve: [(): Totals => ({ total: 0 }), [SaleRecordedV1, added], [SaleRecorded, added]],
})
```

The query asks for a type by name, so it asks for `fiscal.SaleRecorded` once and
the log hands back every version; the fold drops the versions it names no case
for. Where the new shape can be derived from the old one, an upcast is the
other way: `upcastingEventStore` lifts the stored 1.0 to 2.0 before the fold, so
the 2.0 case receives it and a 1.0 case would never fire.

**Nothing names a state.** There is no `name` field: a state that caches its fold
says *where* under `snapshot.key`, and diagnostics name a state by its process
identity and the events it folds.

## The raw layer: `ctx.source`

`state()` writes the query for you. `ctx.source(query)` is the layer underneath:
**you write the query, you run the fold** — and the append condition still holds.

```ts
const events = await ctx.source({
  tags: { courseId: "cs-101" },
  types: [CourseCreated, StudentSubscribed],
})
```

The query is the same plain data a state derives for itself: within an item
`types` is an any-of (descriptors, qualified names or strings) and `tags` an
all-of, and an array of items is an OR.

```ts
await ctx.source([{ tags: { courseId } }, { tags: { studentId } }])   // OR
```

What comes back is the matching events, in stream order, ready to be the input
of a fold. `is()` makes that fold a typed switch — this is the idiom:

```ts
const subscribe = commandHandler(SubscribeStudent, async ({ payload }, ctx) => {
  const events = await ctx.source({
    tags: { courseId: payload.courseId },
    types: [CourseCreated, StudentSubscribed],
  })

  const course = events.reduce(
    (s, e) => {
      if (is(e, CourseCreated))     return { ...s, capacity: e.payload.capacity }
      if (is(e, StudentSubscribed)) return { ...s, taken: s.taken + 1 }
      return s
    },
    { capacity: 0, taken: 0 },
  )

  if (course.taken >= course.capacity) throw new Error("course is full")
  ctx.append(StudentSubscribed, payload)          // conditioned on that very read
})
```

**The last line is the point.** `ctx.source` records what it read onto the task —
the query, and the position it read up to — exactly the way `ctx.load` does, and
the PREPARE_COMMIT flush turns those entries into the append condition. So the
hand-rolled fold above has the *identical* DCB optimistic-concurrency guarantee
the `state()` fold has: if another task appends a matching event between this
read and this write, this write fails. A raw fold is a first-class decision, not
an escape hatch that gives one up.

**Several reads, each protected from its own point.** A decision that loads two
states records two entries, and a later read does not refresh an earlier one:
an event matching the first read can land before the second read happens. The
condition therefore carries the union of the queries under the *earliest*
marker, which every store checks, and each read under its own marker in
`reads`, which a store that can check them one by one uses instead. In-memory
and Postgres do, so they refuse exactly the events a read did not see; KronosDB
and Axon Server take one marker on the wire, so an event a *later* read already
saw can still cost a retry there, never a wrong decision.

**Declaring `types` narrows the conflict window.** Omitting it is legal and means
"every event carrying these tags" — a wider window, and more spurious conflicts.
That narrowing is one of the things the state derivation was doing on your
behalf.

It reads the entry's store, so a store composed with `upcastingEventStore` hands
this layer upcasted events too, and it is on all three contexts — on a query
context there is no `append` to condition, but the read is the same read.

**It has one signature, everywhere.** Snapshotting is invisible at this layer:
`ctx.source(query)` takes exactly one argument whether or not the entry's log
caches folds. The fused read lives entirely behind `ctx.load` — `state({
snapshot })` declares the policy, and the repository asks the wrapped log for
it without a hand-rolled fold ever naming a key; see below.

## Snapshotting: a cache over the fold

A fold over ten thousand events gives the same answer every time. Snapshotting
keeps that answer so the next reader does not have to compute it again — and
every rule of the mechanism falls out of that one word, **cache**.

- **Latest only.** A cache has a current entry, not a history. `store` replaces;
  `load` answers with the one entry or with nothing.
- **Never migrated.** An entry you cannot use is *discarded*, not converted.
  Upcasting exists because events are kept forever; a cache entry that has
  stopped meaning something is thrown away and recomputed.
- **Never load-bearing.** Every read path falls back to full sourcing on a miss,
  an unusable entry, or an outright failure to reach the cache.

### The raw idiom

Start here, because this *is* the capability — seen at the layer that actually
runs it, the **store**, not the context. Two primitives — a source that takes a
key, and a write that takes the same key — **and both come off the one object a
wrapped log is.** `snapshot(state, key, when)` is sugar over exactly this; there is no
handler-facing equivalent, because `ctx.source` has one signature and never
carries a key (see above).

```ts
const key = `course-v1:${courseId}`
const { snapshot, events, marker } = await eventStore.source(sourcingCondition(query, undefined, { key }))
const state = events.reduce(fold, (snapshot?.state as CourseState) ?? initial)
if (events.length > 100) await eventStore.storeSnapshot(key, { state, position: marker.position })
```

Four lines, and every decision in them belongs to the repository behind
`ctx.load`, not to a handler. **It** composes the key from the state's declared
`snapshot.key` and the id. **It** runs the fold. **It** judges whether the
cached value was worth starting from — the store hands it over without an
opinion, because it does not know what the fold folds into. **It** decides a
snapshot was due, from the `when` policy `snapshot()` put on the state; the `if` is
the policy, and there is no other kind. And `marker.position` is the consistency
marker the read reached, which is exactly what the new entry records as its own.

A bare `eventStore.source(sourcingCondition(query))` is untouched: no key, no
fusion, and the result's `snapshot` field is simply absent.

The write primitive is **a member of the log** — the same object the read came
off, so writing is a one-line call at the moment the repository decides a fold
was expensive enough to keep. There is no `ctx` capability for either primitive,
and there does not need to be one: nothing outside `state()`'s own machinery
ever calls them.

### The key is yours

A snapshot is filed under **a string you wrote**. Nothing is derived from your
code, nothing is hashed, and nothing about the framework's opinion of your fold
enters into it.

Which makes invalidation one sentence: **changed the fold's meaning? change the
key.** Rename `"course-v1"` to `"course-v2"` and every old entry becomes
unreachable in the same instant — no migration, no backfill, no version column.

```ts
snapshot(Course, "course-v1", afterEvents(100))   // ← one character in a diff
```

It is user-space, greppable and reviewable; it happens exactly when you decide it
should rather than when a heuristic guesses; and **there is no automatic
rotation, which is the point.** Deciding when two folds are the same fold is a
judgement about meaning, and meaning is not derivable. A refactor that preserves
meaning does not need a new key, and nothing will invent one behind your back for
a refactor that does not.

The framework's job is to hold the key you gave it and hand back what is filed
under it.

### The strategy is said on the condition

This is what lets one address serve four very different storage families. The
repository behind `ctx.load` does not fetch a snapshot — it **asks** for one, on
the sourcing condition:

```ts
type SourcingCondition = { query; start?; snapshot?: SnapshotKey }
type SnapshotKey       = { key: string }        // ONE user-composed string
type SourcingResult    = { events; marker; snapshot?: Snapshot }
type Snapshot          = { state: unknown; position: bigint }
```

Whoever serves the read decides what to do with it, and every answer is correct:

- a log that was never **wrapped** ignores the key and sources in full — a slower
  load, never a wrong one;
- a log wrapped in the in-memory, KronosDB or Axon Server wrapper resolves the
  key client-side: a lookup, then a narrowed source — **two calls, inside one
  function**;
- a log wrapped in the postgres wrapper fuses both into **one round trip**,
  because it holds the connection.

```ts
// one line per family, and the base store in each has never heard of snapshots
const eventStore = inMemorySnapshottingEventStore(inMemoryEventStore())
const eventStore = kronosDbSnapshottingEventStore(kronosDbEventStore(kdb, ctx), kdb, ctx)
const eventStore = axonServerSnapshottingEventStore(axonServerEventStore(axon, ctx), axon, ctx)
const eventStore = postgresSnapshottingEventStore(
  postgresEventStore(pool), pool, serializer,
)
```

**"Fused in one round trip" is not a feature; it is just owning the query.** A
wrapper that has to talk over a wire cannot beat two calls. The postgres wrapper
holds the connection, so it can say the whole thing once — a CTE over
`kronos_snapshots`: the lookup, the start position derived from it, the event
query and the head. When KronosDB or Axon Server grow a fused RPC, it lands
inside their wrapper and **no host changes a line**, because the capability was
never a promise about round trips.

### The check is at `load`, at runtime

This is the part that changed the feel of the feature, but not the way a first
guess would expect. A snapshot policy used to be a wish: declare one, forget the
store, and you got a silent full replay plus a cache nobody read. It is not a
wish now — but it is also not a compile-time demand on a handler's context, the
way the scheduling tier below is. A handler has nothing new to *call* for
snapshotting, so there is nothing for a context type to gate:

```ts
const Course = snapshot(state({ /* … */ }), "course-v1", afterEvents(100))

// this typechecks against a BARE EventStore — ctx.load's signature never
// mentions snapshotting
commandHandler(OpenCourse, async (m, ctx: CommandHandlerContext) => {
  await ctx.load(Course, { courseId })   // throws HERE, at runtime, if eventStore can't serve it
})
```

The check lives once, where both halves are known: inside the repository
`ctx.load` builds, right before it sources. A state with a snapshot policy
loaded through a log that was never wrapped in `<family>SnapshottingEventStore`
throws, naming the wrapper, on the first load in any test that runs the handler
(`capableOrThrow`, in `event-sourcing/repository.ts`).

**Fusing does not narrow the append condition.** It narrows which *events* come
back; it does not narrow what was *read*. Both reads record the same query and
the same marker on the task, so a fold seeded from a snapshot has exactly the DCB
guarantee a fold that replayed everything has.

### The capability

**One member is added, and it is the write:**

```ts
type SnapshotStoreCapability = {
  storeSnapshot(key: string, snapshot: Snapshot, uow?: UnitOfWork): Promise<void>
}
type SnapshotCapableEventStore = EventStore & SnapshotStoreCapability
```

There is no `loadSnapshot`, because reading is not a second call — a capable log
honours `condition.snapshot` inside `source()` and leads its result with the
cached fold, which is exactly what lets a store that owns its query serve the
whole thing at once. No list, no history, no delete: a cache has a *current*
entry, and replacing it **is** how you invalidate it.

The wrappers are **additive** — `<E extends EventStore>(next: E, …) => E & SnapshotStoreCapability`
— so wrapping an upcasting store still gives an upcasting store, and stacking in
either order keeps everything. A wrapper typed `(EventStore) => SnapshotCapableEventStore`
would have *laundered* whatever it was not itself adding, and a demand built on
laundered types rejects configurations that work.

The key is one opaque string, and every implementation stores it as one column.
Nothing parses it, which is exactly why an operator can read it: a
`kronos_snapshots` row says `course-v1:{"courseId":"cs-101"}` and that is the
whole story of which fold it belongs to.

### The leading snapshot is not an event

When something serves the strategy, the result carries the cached fold as its own
field — never as a synthetic first element of `events`. An event is a fact with a
name, a version, tags and a payload, and every reader of `events` is entitled to
treat it as one; a snapshot is a folded *state*.

```ts
// before — fetch from a separate seam, then decide where to start
const snap  = await snapshotStore.load(key)
let   state = snap ? snap.state as S : initial(id)
const { events, marker } = await store.source(sourcingCondition(query, snap && snap.position + 1n))

// after — ask the LOG, and start from whatever came back leading the result
const { events, marker, snapshot } = await store.source(sourcingCondition(query, undefined, { key }))
let   state = snapshot ? snapshot.state as S : initial(id)
```

### `snapshot()` is sugar over exactly those primitives

Everything above is four lines a handler can write. `snapshot(state, key, when)`
is those four lines with the key composition and the policy written for you:

```ts
const Course = snapshot(
  state({
    id: { courseId: z.string() },
    tags: (id) => ({ courseId: id.courseId }),
    evolve: [ /* … */ ],
  }),
  "course-v1",
  (r) => afterEvents(100)(r) || whenSourcingTimeExceeds(50)(r),   // a policy is a predicate
)
```

`key` is **required**. A state that snapshots must say where, because "where" is
a decision about meaning that only you can make. A state is cached once:
wrapping a cached state again does not compile.

The load stamps the key on the condition, seeds from a fitting snapshot, and
writes through the site's store when the policy fires. **The composed key is
`` `${key}:${canonical id}` ``** — the declared string, a colon, and the id
record flattened canonically: object keys **sorted** (so `{ courseId, studentId }`
and `{ studentId, courseId }` name the same entry), a bigint keeping its `n`
suffix (so `1n` and `"1"` stay distinct), and a plain string id left as itself,
unquoted. One declared key therefore serves every instance of the state without
them colliding, and renaming it moves every id at once.

The **capability** is a site fact, and it rides on the log:

```ts
const eventStore = postgresSnapshottingEventStore(
  postgresEventStore(pg), pg, serializer,
)
kronos({ commandHandlers: handlers.map((h) => ({ ...h, eventStore })) })
```

One store object per entry — there is no `snapshotStore` field and nothing a host
can wire half of. With no policy on the state nothing happens; with a policy and
an unwrapped log, the build fails.

### The read is the mechanism's; the write is the fold's

The repository writes the entry, and that is not core knowing an optimization.
The **read fusion** belongs to the store because fusing a lookup with a query
is a property of the store you are reading from. The **write** belongs to the
fold because the thing being cached is the fold's own output at the fold's own
position, and nobody else in the system is holding both — a decorator on the read
path sees events go past, not the state they add up to.

It is fire-and-forget and its failure is swallowed, because a cache write that
could fail a load would make the cache load-bearing.

### Structural fitness is a safety net, not a second key

The key is the gate that handles **meaning**, and nothing here second-guesses it.
This is the layer underneath, for the ways a cached value can come back wrong
without anybody having changed a key:

- **storage corruption** — a truncated BYTEA, a half-written row;
- **serializer drift** — bytes written by one encoder and read by another;
- **shape drift you did not notice** — you added a field to the initial state and
  did not think of it as a change of meaning, so the key stayed, and every old
  entry now lacks a field the fold reads.

The specimen is free and always current. `evolve[0]` is the initial state, a live
example of the shape the fold works in, and it cannot drift from the fold because
it *is* the fold's first line. **No code is inspected** — this reads a *value*,
the same way the fold does. The cached value is checked against `initial(id)`
structurally: every key the specimen has must exist, with a recursively matching
`typeof`; extra keys are fine; objects recurse; arrays check each element against
the specimen's first; an empty array or a `null`/`undefined` leaf teaches nothing
and is skipped.

What it cannot catch, said plainly: a change that keeps the structure and changes
the meaning. Cents becoming dollars is `number` before and `number` after. **That
is what the key is for.**

Unfit means **discard silently, replay in full**, and the policy writes a fresh
entry of the current shape on the way out.

At the raw layer there is no such check, because there is nothing to check
against: fitness is your fold's judgement, and an `if` is how you spell it.

### A cache is never load-bearing

A miss, an unfit entry, or an outright throw from the cache all fall
back to full sourcing, silently. A snapshot service that is down makes loads
slower, and that is the only thing it is allowed to do.

### Composing with upcasting

Both wrap the log. The documented order is **upcasting outermost**:

```ts
upcastingEventStore(
  postgresSnapshottingEventStore(postgresEventStore(pg), pg, serializer),
  upcast,
)
```

Read it inside out: the snapshot layer decides *which* events are read, the
upcast layer decides what each of them *means*. The reverse order gives the same
answers today — the snapshot layer only ever narrows the range, and a folded
state was never going to be `(event) => event`'s business — so the preference is
for the spelling that stays true if that ever changes.

**Both orders typecheck with every capability intact**, because both wrappers
preserve what flows through them: `upcastingEventStore` is a generic identity
(`<E extends EventStore>(next: E, upcast) => E`) and the snapshotting wrappers
are additive (`… => E & SnapshotStoreCapability`). A wrapper that collapsed to the
base seam would *launder* — the runtime object still delegates everything, but
the type threw the capability away, so `ctx.load` would reject a state the
configuration serves perfectly. The order here is a semantic preference, never a
typing constraint.

What an upcaster does not reach, in either order, is the cached state itself.
That is the discard rule, not an oversight: a fold whose events changed meaning is
a fold whose cache no longer fits, and the answer is a new key — not a second
upcasting surface for states.

## Scheduling: the second tier on the log

An event that has not happened yet is still an event, and where it lands when its
time comes is **the log**. That sentence is the whole design.

There used to be an `EventScheduler` seam and an `eventScheduler` field on every
entry, and the three implementations gave the game away: the in-memory one had to
be handed an `eventSink`, the postgres one an `eventStore` in its config, and the
KronosDB one only existed because the server appends the event itself. Three
different spellings of *"and this is the log I fire into"* is the shape of a
capability that belongs **on** the log.

So scheduling became a capability tier, added by wrapping — exactly like
snapshotting, demanded through exactly the same construction:

```ts
type ScheduleStoreCapability = {
  schedule(event: EventMessage, at: Date, uow?: UnitOfWork): Promise<ScheduleToken>
  cancelSchedule(token: ScheduleToken, uow?: UnitOfWork): Promise<CancelResult>
}
type ScheduleCapableEventStore = EventStore & ScheduleStoreCapability
```

Three wrappers, one per family that has one, each **additive**:

```ts
const eventStore = inMemorySchedulingEventStore(inMemoryEventStore())
const eventStore = postgresSchedulingEventStore(
  postgresEventStore(pool), pool, uow,
)
const eventStore = kronosDbSchedulingEventStore(kronosDbEventStore(kdb, ctx), kdb)
```

Axon Server gets none, and the absence is deliberate: its generated protobuf
carries a `DcbEventScheduler` service, but this package never built a client for
it. There was nothing to absorb, and writing one here would be new functionality
wearing a refactor's clothes.

**KronosDB is the odd family out, and the tier makes that visible.** Its schedules
already ride the KronosDB log server-side, so its wrapper holds no table, no timer
and no poller — and it does *not* join the caller's transaction, because the
server owns the schedule the instant it is told. A handling that arms one and then
throws has armed it. That was already true of the standalone scheduler; it is now
written on the same object as the log, where a reader comparing the three families
can see it.

### The compiler makes you wire it

Unlike snapshotting, scheduling gives a handler something new to call, so it is
a context capability. Against a bare log the three verbs are not on the context
at all:

```ts
// ✗ — "Property 'schedule' does not exist on type 'CommandHandlerContext'."
eventHandler(OrderPlaced, async (m, ctx: EventHandlerContext) => {
  await ctx.scheduleAfter(PaymentTimedOut, { orderId: m.payload.orderId }, 900_000)
})

// ✓ — say what you need, and the ENTRY must supply it
eventHandler(OrderPlaced, async (m, ctx: EventHandlerContext & ScheduleCapability) => {
  await ctx.scheduleAfter(PaymentTimedOut, { orderId: m.payload.orderId }, 900_000)
})
```

One alias says it — `IfScheduleCapable`, in `event-scheduling/schedule.ts` — and
one face derives from it, `SuppliedScheduleCapability<E>`, which the contexts
intersect.

What this replaces is a `throw new Error("No event scheduler configured")` — a
missing field, discovered by the first deadline anybody armed in production.
**Nothing runs**: the demand is erased, and the only trace is one defensive assert
for callers who had no compiler.

### Cancelling is news, not an exception

```ts
type CancelResult =
  | { kind: "cancelled" }         // it was pending; it will not fire
  | { kind: "already-appended" }  // it fired first — compensate if you must
  | { kind: "not-found" }         // already cancelled, never existed, wrong deployment
```

Three outcomes a caller branches on, and every family answers in the same three
words — so the compensating branch is written once rather than per backend. Keep
the `ScheduleToken` if you mean to cancel: append an event that carries it. That
is the deadline / process-manager pattern, and it is why the token is a value you
hold rather than something the framework remembers for you.

### Both tiers, any order

The store-tier category has two members now, and they compose:

```ts
const eventStore = upcastingEventStore(
  postgresSchedulingEventStore(
    postgresSnapshottingEventStore(postgresEventStore(pool), pool, serializer),
    pool, uow,
  ),
  upcast,
)
```

Every order keeps every capability, because every wrapper obeys the same two
rules: same-seam wrappers are generic identity, capability adders are additive.
With one capability that was easy to satisfy by accident; with two it is not — a
wrapper that collapsed to *its own* capability would keep the one it adds and
silently drop the other. The type probes pin every order.

## Event processors

A processor is a **value** — a record you can hold, compare, and hand to as many
event handlers as belong to it.

```ts
const projection = eventProcessor("course-views", eventStore, tokenStore, unitOfWork)
```

`name` is the durable identity: the tracking token is stored under it, so the
name survives restarts. `tokenStore` and `unitOfWork` are constitutive and never
defaulted — a missing token store boots fine and then replays the whole log on
every restart, and a non-transactional unit of work commits the projection write
and the token update as two unrelated effects. Both surface much later as a read
model nobody can explain.

What the processor does with its batch is said by wrapping the value, and the
wrappers compose through whatever `pipe` the host uses:

```ts
const balances = pipe(
  eventProcessor("balances", eventStore, tokenStore, postgresUnitOfWork(unitOfWork, pg)),
  (p) => batched(p, 1000),
  (p) => concurrent(p, byAccount),
  (p) => deadLettering(p, postgresDeadLetterQueue(pg), byAccount),
  (p) => retrying(p, exponentialBackoff(30_000, 3_600_000)),
)
```

An event handler takes the events its descriptor names, by name and version,
as a state's case does: a handler for `SaleRecorded` 2.0 is not handed a stored
1.0. A processor reading both versions has a handler for each, and an upcast in
the log hands the 2.0 handler the lifted events.

### Batches

Unwrapped, a processor takes one event per unit of work at the head and up to
1000 while it is behind. `batched(p, n)` makes it up to `n` at the head and
behind alike. A batch only ever takes the events that are ready, so at the head
it is the one or two that just arrived. A failed batch is retried one event at a
time until the token is past it, so a poison event ends up alone.

`polling(p, ms)` sets how long an idle processor waits before it looks again
(default 500ms), and the base of the delay before a failed batch is retried. New
events wake it sooner either way. Both functions take anything with the field
they set, so the Postgres scheduling store's worker is tuned the same way:
`polling(batched(postgresSchedulingEventStore(next, pg, uow), 200), 250)`.

### Write a handler synchronously when you can

The processor awaits a handler only when it returns a promise. A handler that
returns nothing costs no microtask turn, so a batch of synchronous handlers runs
straight through. An `async` handler always returns a promise, even when it never
awaits, so mark a handler `async` only when it awaits something. In a replay of
an in-memory projection, `async` on a handler that never awaited cost about 10%
of throughput. Order and failure are the same either way: the next handler waits
for the promise, and a synchronous throw fails the batch just as a rejection does.

```ts
// Synchronous: the processor does not wait on it.
eventHandler(Deposited, ({ payload }) => {
  balances.set(payload.account, (balances.get(payload.account) ?? 0) + payload.amount)
})
```

### Sequences are a function

```ts
type Sequence = (event: EventMessage) => string
```

Total: every event has a sequence. Events sharing a sequence are processed in order.

- **`(e) => e.tags.find((t) => t.key === "accountId")?.value ?? e.identifier`** —
  one sequence per account. Written out, so where an event without the tag goes is
  visible: here, a sequence of its own.
- **`(e) => e.identifier`** — every event in a sequence of its own, i.e. no
  ordering constraint at all. "No constraint" is not a missing answer; it is a
  function you can write down.

Without `concurrent`, a processor hands over one event at a time in log order,
whatever the sequences say. `concurrent(p, sequenceOf)` runs a batch's sequences
side by side, each in log order. The batch is still one unit of work: without a
queue, a failure fails it once every sequence has settled.

### Dead-letter queues park sequences

A queue parks the failed event **and everything behind it in the same sequence** —
that is what preserves per-entity order across a poison pill. So
`deadLettering(p, queue, sequenceOf)` takes the sequences as an argument; there is
no queue without them. With `concurrent`, both must be given the same function,
or the second wrapper throws: a sequence that runs beside another cannot be parked
behind it. The honest global-order answer for a projection is *no queue at
all*: propagate and retry.

A lane can be finer than its sequence: `deadLettering(p, queue, sequenceOf, laneOf)`.
The sequence still decides what runs one event at a time and which segment an
event is in; a failure parks only its lane, named by the sequence and the lane
together (`["register-1","receipt-7"]`), and the rest of the sequence goes on in
log order. One register's receipts then run one at a time while a receipt that
fails parks only itself.

### A parked lane is retried by its processor

A lane stays parked until something replays it. `retrying(p, delay)` makes the
processor do that itself:

```ts
type RetryDelay = (attempts: number, cause: Error, event: EventMessage) => number // ms

retrying(
  deadLettering(eventProcessor("verification-mailer", eventStore, tokenStore, unitOfWork), queue, byAccount),
  exponentialBackoff(30_000, 3_600_000), // first delay, cap
)
```

`delay` is asked each time an event fails: how many times it has failed now,
the error the handler just threw, and the event, which it narrows with
`is(event, Descriptor)` as a sequence function does. Its answer is how long the
event waits before its next attempt. `exponentialBackoff(initialMs, maxMs)`
doubles from the first delay up to the cap and spreads each delay by ±25%, so
lanes that failed together do not come due together.

- **There is no interval to set.** The running processor wakes when the
  earliest parked event is due, replays the lanes that are due and sleeps
  again. It starts and stops with the processor. Whatever the delays, it
  retries no more often than the polling interval, and it looks at its lanes
  at least once a minute, for a lane another replayer held and for a letter
  something else parked.
- **A retry is a replay of the lane**, as described below: head to tail, each
  event in a unit of work of its own, stopping at the first that fails again.
  That event waits for `delay`'s next answer. The events behind it were never
  attempted, so they are due as soon as they are the head.
- **Only a processor that parks can be retried.** `retrying` takes what
  `deadLettering` returns, so `retrying(eventProcessor(…), delay)` does not
  compile. The other wrappers go inside or outside either one.
- **It delays, and nothing else.** No event is evicted or given up on, however
  often it fails; that is an operator's decision. There is also no delay that
  stops a lane, and one that is not a finite number of milliseconds, zero or
  more, throws and fails the batch. A lane that cannot succeed is retried at
  whatever `delay` caps at, and a fix that deploys clears it without an
  operator. A failure that can never succeed is better decided by the handler
  than thrown.
- **A lane that never succeeds still fills.** The events that arrive for it
  park behind its head, and at the queue's `maxSequenceSize` the next one
  throws `DeadLetterQueueOverflowError` out of its batch, which retries
  without advancing its token: the processor stalls, as it does without a
  queue.
- **With several nodes, the node holding a lane's segment retries it.** A node
  that holds none of the processor's segments retries nothing. A lane whose
  segment nobody holds waits, as its events do.
- **Letters parked before the processor was retried are due at once**, so the
  first start after adding `retrying` replays them.

The state is one key on the letter's diagnostics, `backoff: { attempts,
retryAt }`, so it is stored wherever the queue stores diagnostics and needs no
schema. A cause read back from Postgres is a plain `Error` with the original
name. `delay` is always given the error just thrown, so `instanceof` holds
there; code that reads a parked letter's cause tests `cause.name`.

### Segments: several nodes, one processor

A processor's work is split into **segments**, each with its own token row and its
own claim. An event's segment is decided by its sequence: the sequence id is
hashed, and a segment takes the sequences whose hash, masked, equals its id. A
sequence therefore stays in one segment and keeps its order; different segments
are handled independently, each committing its own batches.

```ts
pipe(
  eventProcessor("balances", eventStore, tokenStore, unitOfWork),
  (p) => batched(p, 1000),
  (p) => concurrent(p, byAccount),
  (p) => segmented(p, 16, byAccount),   // the same function as concurrent's
)
```

Unwrapped, a processor is one segment. Either way:

- **PostgreSQL balances segmented processors automatically.** Each node
  registers under the processor name, renews membership and claims every half
  timeout (5 seconds by default), and drains surplus segments before releasing
  them. Eight segments on three healthy nodes converge to 3, 3 and 2. A single
  segment stays with its owner until release or expiry. Long batches renew
  while in flight, including during shutdown. PostgreSQL supplies the lease clock.
- **Give unequal replicas relative weights** with
  `postgresTokenStore(pg, { capacity: 2 })`. Capacity defaults to 1 and must be
  a positive integer. With 16 segments, weights 1, 2 and 5 receive 2, 4 and 10
  segments. Whole segments go to each replica first. The largest fractional
  remainders get the extras, with current holders preferred on ties. A replica
  can receive zero segments. A single segment remains sequential.
  Capacity applies to every processor using that store. It expresses a share,
  not a concurrency limit. Choose weights from sustainable handler throughput.
  The processor does not infer CPU limits or move individual hot sequences.
- **Upgrade the schema before rolling out balancing.** Bootstrap creates
  `<tokens table>_members`. For managed migrations use `buildProcessorMembersDDL`.
  Use the same timeout and balancing policy across replicas. For a mixed-version
  rollout, set `postgresTokenStore(pg, { balancing: false })` until every node
  supports coordination. This also keeps manual placement available. Stores
  without coordination claim every available segment as before.
- **Every token write is fenced on the claim.** A node that paused long enough to
  lose a claim fails its next batch — its handlers' writes roll back with it —
  rather than writing over the node that took over.
- **The segments a node holds share one read of the log.** The furthest-behind
  segment sets where it reads from, and the slowest sets the pace.

`segmented(p, count, sequenceOf)` says what the processor *starts* with; from
then on the token rows are the truth. Balancing moves existing segments. Operators still choose
when to split or merge them. For explicit placement use manual mode:

```ts
const balances = app.processors.get("balances")!
balances.segments()                 // what this node holds, and how each is doing
await balances.releaseSegment(3)    // let another node claim it
await balances.splitSegment(0)      // 0 becomes 0 and 1 (or 0 and 16, deeper down)
await balances.mergeSegment(1)      // back together with its other half
```

A merge of two halves that had got to different places reads from the one
behind, and passes over what the other half had already handled.

**Never mix persistence families within one processor — and the stores enforce
that themselves.** A token store or dead-letter queue handed a unit of work that
carries no transaction of its own throws, naming the factory to build the
processor's `unitOfWork` with. It does not fall back to its plain handle, which
is what used to make this the worst-shaped failure there is: the token committed
**outside** the batch, every test passed, and a later crash between the
projection write and the token write left a read model permanently wrong with
nothing to read as the cause.

A handler's accessor still falls back, and the asymmetry is the point: whether
the seam a handler runs in is transactional is a deployment decision, so
`ctx.sql()` works either way. A token store has no such freedom — being in the
projection's transaction is the entire reason it exists — so absence is an error
rather than a default.

Absent a queue, a handler failure propagates and the batch retries.

A parked lane is replayed when its processor retries it (`retrying`, above) or
when something calls `reprocessDeadLetters`. The lane is walked head to tail
with a unit of work per letter: a letter that replays is evicted in the same
transaction as its handlers' writes, and the first that fails has its unit of
work rolled back, is requeued and stops the walk. A letter parked because a
handler failed records that handler as `diagnostics.handlerIndex`, and its
replay calls that handler and the ones after it, not the handlers that had
already succeeded. A letter parked behind another was delivered to no handler,
so its replay calls all of them. A letter parked while the processor was
replaying its log records `diagnostics.replay`, and `ctx.isReplay()` is true
when it is replayed, so a handler that skips its side effects for history skips
them then too.

```ts
const mailer = app.processors.get("verification-mailer")!
await mailer.reprocessDeadLetters((lane) => lane === "account-42") // replay this lane now
```

`reprocessDeadLetters` does not wait for a retried processor's delays: it
replays the lane at once, and a letter that fails again counts as an attempt
and waits for its next delay. Without `retrying` it is the only thing that
replays a lane.

## Transactions: one owner, and your query builder rides it

Only one thing owns a task's transaction, and it is the postgres family:
`postgresUnitOfWork` opens it, the token store and dead-letter queue write in
it, the event store appends in it, and `postgresHandler` hands it to an event
handler as `ctx.sql()`. A command handler's `ctx.sql()` is the pool instead:
its writes commit as they run, before the append, so they are written
idempotently, and the command holds no connection while it loads state and
decides. A query builder is a CLIENT over that transaction,
never the owner of one: construct it over `ctx.sql().unwrap()`, the live
driver connection. Kronos ships no builder integration, so nothing in it pins
a builder version; the builder's types are the ones your app installed.

```ts
// inline, in a handler that names PostgresCapability
const db = drizzle(ctx.sql().unwrap<Sql>())

// or once, as the app's own wrapper INSIDE postgresHandler, supplying ctx.db
wrap = (h) => postgresHandler(drizzleHandler(h), pg)
```

The wrapper is a dozen lines of the app's code; `@kronos-ts/postgres`'s README
has it, under "On `ctx.db`, as a handler wrapper". A
repository is the same wrapper returning your own functions over `ctx.sql()`;
nothing in Kronos needs to know. Because everything passes through
the adapter Kronos owns, a traced handling — `otlpHandler` outside
`postgresHandler` — gets every statement it issues, `ctx.sql()`'s and the
builder's, as a span under the handler that issued it, with nothing to switch on
and no ORM internals touched. The former ORM-owned families (`@kronos-ts/drizzle`, kysely, knex,
typeorm, prisma) are deprecated on npm and removed from this repository: they
existed to let an ORM own the transaction, which is no longer something Kronos
offers.

There is no drizzle event store, deliberately: the log's SQL is engine code —
append conditions, advisory locks, watermark queries — not application data. So
the sharing runs in one direction only: the framework exposes its transaction
(`unwrap()` returns the live driver connection) and your ORM binds to it. The
mechanics — per adapter, per ORM, including the pool-owning ones — are in
`@kronos-ts/postgres`'s README under "Handing the transaction to an ORM".

## Assembly

`kronos` takes three lists. There is no module, container, registry or enhancer.

```ts
const app = kronos({
  commandHandlers: [{ ...subscribe, eventStore, commandBus, queryBus }],
  queryHandlers: [{ ...getCourseView, queryBus }],
  eventHandlers: [
    { ...projectSubscribed, commandBus, queryBus, processor: projection },
    { ...closeWhenFull,     commandBus, queryBus, processor: automation },
  ],
})
```

`Subscription` is in no list. `ctx.load(Subscription, id)` is handed the value at
the call site and the log off the entry's site, so the fold is complete without
anybody having declared it: `kronos` registers **behaviour**, and a state is
data.

An entry **points at** shared objects; a record **contains** its own parts.
`kronos` follows those references and never counts. There is no `stores: { … }`
bag, because nothing was behind the bag — it was unrelated objects, so each rides
under its own name: `eventStore`, `tagResolver`, plus
`commandBus`/`queryBus`/`processor` where they apply, and an optional `name` used
only in boot errors. **There is no `snapshotStore` beside `eventStore`**: a site
that caches folds is a site whose log was wrapped, so it is still one object
under one name.

Two grouping rules, and they are different on purpose:

- **Stores group by object identity — lazily, in a cache nobody registers with.**
  Two entries naming the *same* `eventStore` object share the folds built over
  it, because `ctx.load` builds a state's repository on first use and remembers
  it against the store it came from. Losing that cache would cost a rebuild and
  nothing else, which is what makes it a cache and not a registry. The tag
  resolver rides per entry — an entry that wants its own says so.
- **Processors group by NAME.** A token persists under a processor's name, so two
  entries naming `"balances"` *are* one delivery even when separate modules built
  their own equal values. Equal configs merge. Conflicting ones are a boot error
  naming both entries and listing the fields that disagree — the alternative is
  two processors fighting over one cursor row. Objects and functions in that
  comparison are compared by identity, because that is what they mean here: two
  `sequence` functions lane identically only if they are the same function.

Boot errors name the offending entry (by its `name`, else its descriptor):
a state or command handler with no `eventStore`; an event handler with no
`processor`; a state given a snapshot policy but no `name`; conflicting processor
configuration. A query handler with no event store is fine — a read model served
from a projection table needs no log to answer.

Start is two-phase: every handler is subscribed before *any* processor runs, so
an automation replaying from a cold store can never dispatch to a command whose
handler is not yet subscribed.

```ts
type App<S extends EventStore, C extends CommandBus, Q extends QueryBus> = {
  readonly processors: ReadonlyMap<string, RunningProcessor>
  readonly eventStores: ReadonlySet<S>
  readonly commandBuses: ReadonlySet<C>
  readonly queryBuses: ReadonlySet<Q>
  stop(): Promise<void>
}
```

The app also reports what its handlers were wired with: every distinct event
store (each entry's and each processor's), command bus and query bus, by object
identity, in the order first met. The object reported is the one the entry
carried, so a wrapped bus is reported as its outermost wrapper. Several of each
is legal. The types are kept, so `app.eventStores` holds the stores with every
capability their wrappers added; that is what lets code that is handed only the
app (a test fixture, say) demand a store that records.

`app.processors` is keyed by that same durable name. A `RunningProcessor` carries
`running` / `position` / `replaying`, `status()`, `start()` / `stop()`,
`resetTokens(from?, reset?)`, `reprocessDeadLetters(filter?)`, `segments()`,
`releaseSegment(id)`, `splitSegment(id)` and `mergeSegment(id)` — what a control plane
drives and what a test awaits.

A reset replays up to where the processor had got to, not to the head of the log:
an event it was never handed is new, and `ctx.isReplay()` says so, even in the
middle of the replay. The processor has to be stopped first and started after.
`reset` runs in the same unit of work that stores the new token, so what it
clears and the token that refolds it commit together:

```ts
const balances = app.processors.get("billing-balances")!
balances.stop()
await balances.resetTokens(0n, async (uow) => {
  const tx = await postgresTransaction(uow)
  await tx.unwrap<Sql>()`TRUNCATE billing_balances`
})
await balances.start()
```

---

Next: [building an application](building-an-application.md) for the composition
root and the slice convention, or [testing](testing.md).
