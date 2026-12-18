/**
 * Postgres event-store schema DDL builders + idempotent bootstrap.
 *
 * Plan 12-02 deliverable. Locks the table shape used by:
 *   - the append SP (Plan 04) — INSERT … RETURNING sequence_position, transaction_id
 *   - the streaming query (Plan 05) — WHERE (transaction_id, sequence_position) > $bookmark
 *                                       AND transaction_id < pg_snapshot_xmin(pg_current_snapshot())
 *   - the sourcing query (Plan 04) — WHERE tags @> $required AND type IN (...)
 *   - the snapshot store — INSERT … ON CONFLICT (key) DO UPDATE
 *   - the token store — INSERT … ON CONFLICT (processor_name, segment) DO UPDATE
 *   - the dead-letter queue — per-(group, sequence) FIFO reads by sequence_index
 *
 * Minimum Postgres version: 14 (xid8 + pg_snapshot_xmin require PG14, per D-12.13).
 * Tag storage: `text[]` with GIN(fastupdate=off) — `@>` contains-all semantics in SQL.
 * Payload storage: events use JSONB (queryable metadata, compressed); snapshots use BYTEA
 *   (Serializer returns Uint8Array; no JSONB roundtrip cost).
 */

import { IsolationLevel, type PostgresAdapter } from "./adapter.js"

export type TableNames = {
  readonly events: string
  readonly snapshots: string
  readonly scheduled: string
  readonly tokens: string
  readonly deadLetters: string
}

export const DEFAULT_TABLE_NAMES: TableNames = {
  events: "kronos_events",
  snapshots: "kronos_snapshots",
  scheduled: "kronos_scheduled_events",
  // The token + dead-letter tables are the SAME shape every other persistence
  // former ORM-family writes, down to the
  // column types, so a deployment can move between families without a
  // migration. Only the client differs; the rows do not.
  tokens: "kronos_token_entries",
  deadLetters: "kronos_dead_letters",
}

/**
 * Advisory lock key for the schema bootstrap.
 *
 * Value `-89001n` matches kraken-tech's `ensureInstalled()` key, so an
 * operator running both libraries against the same database experiences
 * serialised bootstraps instead of duplicate-key races. Taken with
 * `pg_advisory_xact_lock` in the transaction of each DDL statement, so it is
 * held on the connection that runs the statement and released when that
 * transaction ends.
 */
export const KRONOS_SCHEMA_LOCK_KEY: bigint = -89001n

export function buildEventsTableDDL(tables: TableNames): string {
  // event_id is sourced from EventMessage.identifier (UUID v7 per quick 260511-mks).
  // UNIQUE auto-creates a btree; v7's time-ordered prefix keeps it compact under
  // append load (a v4 random UUID would fragment the leaf pages over time).
  //
  // version + timestamp persist the EventMessage's own `version` and authored `timestamp`
  // (epoch ms) so source()/open() reconstruct the full EventMessage contract, matching the
  // in-memory, axon-server, and kronosdb engines. `timestamp` is a BIGINT (epoch ms), fully
  // btree/BRIN-indexable; `timestamp` is a non-reserved keyword in Postgres and works
  // unquoted in every position we use (the only conflict is the `TIMESTAMP 'literal'` cast,
  // which we never write).
  //
  // MIGRATION: this is CREATE-only. `CREATE TABLE IF NOT EXISTS` does NOT add columns to a
  // pre-existing table, and the columns are NOT NULL, so an events table created before
  // these columns existed must be hand-migrated (ALTER TABLE ... ADD COLUMN) or reset
  // before upgrading — there is no automatic in-place migration.
  return `CREATE TABLE IF NOT EXISTS ${tables.events} (
  sequence_position  BIGSERIAL PRIMARY KEY,
  event_id           UUID NOT NULL UNIQUE,
  transaction_id     xid8 NOT NULL DEFAULT pg_current_xact_id(),
  type               TEXT COLLATE "C" NOT NULL,
  tags               TEXT[] NOT NULL DEFAULT '{}',
  payload            JSONB NOT NULL,
  metadata           JSONB NOT NULL DEFAULT '{}',
  version            TEXT NOT NULL,
  timestamp          BIGINT NOT NULL
) WITH (
  autovacuum_freeze_min_age   = 10000000,
  autovacuum_freeze_table_age = 100000000,
  FILLFACTOR = 100
);`
}

export function buildEventsIndexesDDL(tables: TableNames): string {
  return `CREATE UNIQUE INDEX IF NOT EXISTS ${tables.events}_type_pos_idx
  ON ${tables.events} (type COLLATE "C", sequence_position DESC);

CREATE INDEX IF NOT EXISTS ${tables.events}_tags_gin
  ON ${tables.events} USING GIN(tags) WITH (fastupdate = off);

-- Serves the processor tail-poll's row-value comparison
-- (transaction_id, sequence_position) > ($1, $2) as a range scan. This poll
-- runs continuously for every processor; without this index it seq-scans and
-- has melted a production instance (33.6ms -> 20us per poll with it). The
-- name must stay exactly <events>_txid_pos_idx so IF NOT EXISTS no-ops over
-- hand-created production indexes.
CREATE INDEX IF NOT EXISTS ${tables.events}_txid_pos_idx
  ON ${tables.events} (transaction_id, sequence_position);`
}

export function buildSnapshotsTableDDL(tables: TableNames): string {
  return `CREATE TABLE IF NOT EXISTS ${tables.snapshots} (
  key          TEXT COLLATE "C" PRIMARY KEY,
  position     BIGINT NOT NULL,
  payload      BYTEA NOT NULL,
  metadata     JSONB NOT NULL DEFAULT '{}',
  recorded_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);`
}

/**
 * Scheduled-events table — holds events parked for future append.
 *
 * # Row lifecycle (tombstone model)
 *
 *   INSERT (status='pending')   ← schedule() inside a UoW
 *      ├── UPDATE → 'appended'  ← worker fires the schedule; row stays as tombstone
 *      └── UPDATE → 'cancelled' ← cancel(token) succeeds; row stays as tombstone
 *
 * Tombstones (rather than DELETE-on-fire) give cancel() three distinct
 * outcomes — `cancelled` / `already-appended` / `not-found` — by inspecting
 * the row's terminal status. The events table already grows unboundedly,
 * so a parallel tombstone table is no worse from a retention perspective.
 *
 * # Schedule id = event id
 *
 * `schedule_id` is the same UUID as the eventual `event_id` written to the
 * events table at fire-time. One UUID identifies the schedule pre-fire and
 * the event post-fire, so callers tracking the materialised event can
 * correlate back to the original schedule without an extra column.
 *
 * # Payload columns
 *
 * The whole EventMessage shape is captured inline (event_id, type, tags,
 * payload, metadata, version, timestamp) so the fire-time worker can
 * reconstruct it from a single row read. `timestamp` is the EventMessage's
 * authored timestamp (epoch ms) — distinct from `created_at` (when the row
 * was inserted) and `fire_at` (when it should fire). At append-time, the
 * worker MAY overwrite `timestamp` with `now()` so consumers see the actual
 * append time; that is an implementation decision left to the scheduler.
 *
 * Column names mirror the events table (`version`, `timestamp`) so a schedule
 * row and the event it materialises into share the same vocabulary.
 */
export function buildScheduledEventsTableDDL(tables: TableNames): string {
  return `CREATE TABLE IF NOT EXISTS ${tables.scheduled} (
  schedule_id        UUID PRIMARY KEY,
  fire_at            TIMESTAMPTZ NOT NULL,
  status             TEXT NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'appended', 'cancelled')),
  type               TEXT COLLATE "C" NOT NULL,
  tags               TEXT[] NOT NULL DEFAULT '{}',
  payload            JSONB NOT NULL,
  metadata           JSONB NOT NULL DEFAULT '{}',
  version            TEXT NOT NULL,
  timestamp          BIGINT NOT NULL,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);`
}

/**
 * Indexes for the scheduled-events table.
 *
 * The single critical index is the partial btree on `fire_at WHERE status =
 * 'pending'`. The worker's hot query — `SELECT … WHERE status = 'pending'
 * AND fire_at <= now() ORDER BY fire_at LIMIT n FOR UPDATE SKIP LOCKED` —
 * scans only pending rows, so a partial index keeps the hot path B-tree
 * tiny regardless of how many appended/cancelled tombstones accumulate.
 *
 * No index on `status` alone — every status query also filters by either
 * schedule_id (PK lookup) or fire_at (the partial index above).
 */
export function buildScheduledEventsIndexesDDL(tables: TableNames): string {
  return `CREATE INDEX IF NOT EXISTS ${tables.scheduled}_pending_fire_at_idx
  ON ${tables.scheduled} (fire_at)
  WHERE status = 'pending';`
}

/**
 * Token-entry table — one row per (processor, segment).
 *
 * The column set is fixed by the framework's `TokenStore` contract and is
 * IDENTICAL to the one the ORM families declare (see
 * the former drizzle family's documented table and the
 * shared DDL the ORM integration tests run). Types are matched exactly —
 * `VARCHAR(255)` / `VARCHAR(10000)` / `INTEGER` — so a deployment can swap
 * `postgresTokenStore` for the former `drizzleTokenStore` over the same rows.
 *
 * `timestamp` is an ISO-8601 STRING, not a timestamptz: the claim comparison is
 * a lexicographic `<` against `new Date(...).toISOString()`, which is exactly
 * chronological for that format, and keeping it textual is what makes the row
 * portable across the six families and their differing date handling.
 */
export function buildTokensTableDDL(tables: TableNames): string {
  return `CREATE TABLE IF NOT EXISTS ${tables.tokens} (
  processor_name  VARCHAR(255) NOT NULL,
  segment         INTEGER NOT NULL,
  mask            INTEGER NOT NULL DEFAULT 0,
  token_type      VARCHAR(255),
  token           VARCHAR(10000),
  timestamp       VARCHAR(255),
  owner           VARCHAR(255),
  PRIMARY KEY (processor_name, segment)
);`
}

/** Membership includes idle nodes that own no tokens yet. */
export function buildProcessorMembersDDL(tables: TableNames): string {
  return `CREATE TABLE IF NOT EXISTS ${tables.tokens}_members (
  processor_name VARCHAR(255) NOT NULL,
  member_id VARCHAR(255) NOT NULL,
  heartbeat TIMESTAMPTZ NOT NULL,
  capacity INTEGER NOT NULL DEFAULT 1 CHECK (capacity > 0),
  PRIMARY KEY (processor_name, member_id)
);`
}

/**
 * Dead-letter table — shared across processors, partitioned by
 * `processing_group`.
 *
 * Same column set as the former drizzle family's `kronosDeadLetters`. Per-sequence
 * FIFO order is held by the monotonic `sequence_index`; `processing_started` is
 * the lease column that makes `process()` safe across nodes.
 */
export function buildDeadLettersTableDDL(tables: TableNames): string {
  return `CREATE TABLE IF NOT EXISTS ${tables.deadLetters} (
  dead_letter_id      VARCHAR(255) PRIMARY KEY,
  processing_group    VARCHAR(255) NOT NULL,
  sequence_identifier VARCHAR(255) NOT NULL,
  sequence_index      INTEGER NOT NULL,
  message             TEXT NOT NULL,
  cause_type          VARCHAR(255),
  cause_message       TEXT,
  diagnostics         TEXT NOT NULL,
  enqueued_at         VARCHAR(32) NOT NULL,
  last_touched        VARCHAR(32) NOT NULL,
  processing_started  VARCHAR(32)
);`
}

/**
 * Index for the dead-letter table.
 *
 * Every read the queue issues is either "this group + this sequence, in index
 * order" or "the distinct sequences in this group", so one btree on
 * (processing_group, sequence_identifier, sequence_index) serves both — the
 * same `kronos_dl_seq` index the former drizzle family declared.
 */
export function buildDeadLettersIndexesDDL(tables: TableNames): string {
  return `CREATE INDEX IF NOT EXISTS ${tables.deadLetters}_seq_idx
  ON ${tables.deadLetters} (processing_group, sequence_identifier, sequence_index);`
}

/**
 * What `bootstrapSchema` needs of an adapter: its `transaction`. A
 * `PostgresAdapter` and a `postgresPool` both satisfy it.
 */
export type SchemaBootstrapAdapter = Pick<PostgresAdapter, "transaction">

export type BootstrapSchemaOptions = {
  /** Override the default table names. */
  readonly tableNames?: TableNames
}

/**
 * Idempotently create the event-store schema.
 *
 * Each DDL statement runs in its own transaction, which first takes the
 * transaction-scoped advisory lock {@link KRONOS_SCHEMA_LOCK_KEY}. Concurrent
 * bootstraps (two app instances starting at once) therefore run their
 * statements one at a time instead of racing on CREATE TABLE.
 *
 * The lock and its statement share one connection, and the lock is released
 * when the transaction commits or rolls back, so nothing is left held when a
 * statement fails or the connection is lost. No session-level lock is taken.
 * A table lock a statement takes is released with its transaction, before the
 * next statement starts.
 */
export async function bootstrapSchema(
  adapter: SchemaBootstrapAdapter,
  options: BootstrapSchemaOptions = {},
): Promise<void> {
  const tables = options.tableNames ?? DEFAULT_TABLE_NAMES

  const statements = [
    buildEventsTableDDL(tables),
    buildEventsIndexesDDL(tables),
    buildSnapshotsTableDDL(tables),
    buildScheduledEventsTableDDL(tables),
    buildScheduledEventsIndexesDDL(tables),
    buildTokensTableDDL(tables),
    buildProcessorMembersDDL(tables),
    buildDeadLettersTableDDL(tables),
    buildDeadLettersIndexesDDL(tables),
  ]

  for (const ddl of statements) {
    await adapter.transaction(IsolationLevel.READ_COMMITTED, async (tx) => {
      await tx.query(`SELECT pg_advisory_xact_lock($1)`, [KRONOS_SCHEMA_LOCK_KEY])
      await tx.query(ddl)
    })
  }
}
