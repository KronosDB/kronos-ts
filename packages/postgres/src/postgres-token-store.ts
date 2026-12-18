/**
 * postgresTokenStore — a {@link TokenStore} over raw SQL. No ORM required.
 *
 * The rows are the SAME rows every other persistence family writes
 * (`kronos_token_entries`, see `./schema.js`), so a deployment can move between
 * families without a migration. What differs is only the client — and the
 * client is the point:
 *
 * PRINCIPLE: every write goes through {@link sharedPostgresTransaction}, so a
 * token update lands in the SAME postgres transaction as the handler's own
 * `ctx.sql()` writes and the event store's appends. A crash cannot advance a
 * processor's token while losing the work that token accounts for. Passing no
 * unit of work — lifecycle and admin paths — writes on the pool, outside any
 * transaction, which is what those paths want.
 */

import type { TokenStore, TrackingToken, UnitOfWork } from "@kronos-ts/core"
import {
  UnableToClaimTokenError,
  deserializeToken as deserializeTokenData,
  serializeToken as serializeTokenData,
} from "@kronos-ts/core"
import type { QueryRow } from "./adapter.js"
import type { PostgresResource } from "./postgres-pool.js"
import { sharedPostgresTransaction } from "./postgres-transaction.js"

/** Tuning only — everything required is the positional pool. */
export type PostgresTokenStoreOptions = {
  /**
   * How long a claim survives without being extended, ms. Default 10000 —
   * the same figure the other families use, so a mixed fleet does not
   * disagree about when a dead node's segment becomes available. Processors
   * renew their claims every half of it.
   */
  readonly claimTimeoutMs?: number
  /** Disable cooperative redistribution for manually managed fleets. */
  readonly balancing?: boolean
  /** Relative share of segments for this replica. Defaults to 1. */
  readonly capacity?: number
}

/** The two operations both a pool and a transaction answer. */
type SqlHandle = {
  query<R extends QueryRow = QueryRow>(sql: string, params?: unknown[]): Promise<R[]>
}

type TokenRow = QueryRow & {
  token_type: string | null
  token: string | null
  timestamp: string | null
  owner: string | null
}

// Keep the existing sortable ISO text format, using one clock across hosts.
const iso = (time: string) => `to_char((${time}) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')`
const now = iso("clock_timestamp()")
const cutoff = (parameter: string) => iso(`clock_timestamp() - ${parameter}::double precision * interval '1 millisecond'`)

// Largest remainders allocate every segment. Prefer a replica already
// holding the extra segment on a tie, then use a stable identifier.
export function segmentQuota(
  members: ReadonlyArray<{ member_id: string; capacity: number; held: number }>,
  member: string,
  count: number,
): number {
  const total = members.reduce((sum, m) => sum + m.capacity, 0)
  let extras = count
  const shares = members.map(({ member_id, capacity, held }) => {
    const numerator = count * capacity
    const base = Math.floor(numerator / total)
    extras -= base
    return { id: member_id, base, remainder: numerator % total, keep: Number(held > base) }
  })
  shares.sort((a, b) => b.remainder - a.remainder || b.keep - a.keep || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
  const index = shares.findIndex(m => m.id === member)
  return index < 0 ? 0 : shares[index]!.base + Number(index < extras)
}

export function postgresTokenStore(
  pg: PostgresResource,
  options: PostgresTokenStoreOptions = {},
): TokenStore<UnitOfWork> {
  const table = pg.tables.tokens
  const claimTimeoutMs = options.claimTimeoutMs ?? 10000
  const capacity = options.capacity ?? 1
  if (!Number.isInteger(capacity) || capacity < 1 || capacity > 2147483647) {
    throw new RangeError("capacity must be a positive PostgreSQL integer")
  }

  /**
   * The writer for one call: the unit of work's transaction when it has one,
   * else the pool. This is the whole reason the store takes `uow` on every
   * method rather than looking one up.
   */
  async function sql(uow?: UnitOfWork): Promise<SqlHandle> {
    // OPENS the transaction if the unit of work is a postgres one that nobody
    // has written through yet. The postgres transaction is LAZY — begun by the
    // first writer — and in a batch whose handler only read, or wrote through
    // another client, this store IS the first writer. Observing instead of
    // opening threw on every such batch.
    const tx = await sharedPostgresTransaction(uow)
    if (tx !== undefined) return tx
    // NO SILENT FALLBACK. A token write that lands outside the batch's
    // transaction is the failure this store exists to avoid: it commits on its
    // own, a crash lands between it and the projection it accounts for, and the
    // read model is permanently wrong with nothing to read as the cause. A
    // handler's accessor may fall back — whether a seam is transactional is a
    // deployment decision — but this one may not.
    if (uow !== undefined) {
      throw new Error(
        "@kronos-ts/postgres: this unit of work carries no postgres transaction, so the " +
          "token write would commit outside the batch it accounts for. Build the " +
          "processor's unitOfWork with `postgresUnitOfWork(next, pg)`.",
      )
    }
    // No unit of work at all — lifecycle and admin paths, which are honestly
    // outside any transaction.
    return pg
  }

  function readToken(row: TokenRow | undefined): TrackingToken | undefined {
    if (row === undefined) return undefined
    return deserializeTokenData(row.token_type, row.token)
  }

  async function rowFor(
    handle: SqlHandle,
    processorName: string,
    segment: number,
  ): Promise<TokenRow | undefined> {
    const rows = await handle.query<TokenRow>(
      `SELECT token_type, token, timestamp, owner FROM ${table}
        WHERE processor_name = $1 AND segment = $2`,
      [processorName, segment],
    )
    return rows[0]
  }

  const members = `${table}_members`
  const coordination = {
    async quota(name: string, member: string, count: number) {
      // A data-modifying CTE sees the pre-write snapshot. Include our own
      // RETURNING row explicitly. Clean up expired peers only when observed.
      const rows = await pg.query<{ member_id: string; capacity: number; held: number; expired: boolean }>(
        `WITH self AS (
           INSERT INTO ${members} (processor_name, member_id, heartbeat, capacity)
           VALUES ($1, $2, clock_timestamp(), $3)
           ON CONFLICT (processor_name, member_id) DO UPDATE
             SET heartbeat = clock_timestamp(), capacity = EXCLUDED.capacity
           RETURNING member_id, capacity
         ), live AS (
           SELECT member_id, capacity, false AS expired FROM self
           UNION ALL
           SELECT member_id, capacity, heartbeat < statement_timestamp() - $4::double precision * interval '1 millisecond'
           FROM ${members} WHERE processor_name = $1 AND member_id <> $2
         )
         SELECT l.member_id, l.capacity, l.expired, count(t.segment)::integer AS held
         FROM live l LEFT JOIN ${table} t ON t.processor_name = $1 AND t.owner = l.member_id
         GROUP BY l.member_id, l.capacity, l.expired`,
        [name, member, capacity, claimTimeoutMs],
      )
      const live = rows.filter(row => !row.expired)
      if (live.length !== rows.length) {
        await pg.query(
          `DELETE FROM ${members} WHERE processor_name = $1 AND member_id <> $2
           AND heartbeat < statement_timestamp() - $3::double precision * interval '1 millisecond'`,
          [name, member, claimTimeoutMs],
        )
      }
      return segmentQuota(live, member, count)
    },
    async leave(name: string, member: string) {
      await pg.query(`DELETE FROM ${members} WHERE processor_name = $1 AND member_id = $2`, [name, member])
    },
  }

  return {
    ...(options.balancing === false ? {} : { coordination }),
    claimTimeoutMs,
    async store(processorName, segment, token, uow, owner) {
      const { type, data } = serializeTokenData(token)
      if (owner !== undefined) {
        // FENCED: only while this owner holds the claim. The row lock this
        // UPDATE takes serialises it against a claim by another node.
        const written = await (await sql(uow)).query(
          `UPDATE ${table} SET token_type = $3, token = $4, timestamp = ${now}
            WHERE processor_name = $1 AND segment = $2 AND owner = $5
            RETURNING segment`,
          [processorName, segment, type, data, owner],
        )
        if (written.length === 0) {
          throw new UnableToClaimTokenError(processorName, segment, "the claim is no longer held")
        }
        return
      }
      await (await sql(uow)).query(
        `INSERT INTO ${table} (processor_name, segment, mask, token_type, token, timestamp, owner)
         VALUES ($1, $2, 0, $3, $4, ${now}, NULL)
         ON CONFLICT (processor_name, segment) DO UPDATE
           SET token_type = EXCLUDED.token_type,
               token      = EXCLUDED.token,
               timestamp  = EXCLUDED.timestamp`,
        [processorName, segment, type, data],
      )
    },

    async get(processorName, segment, uow) {
      return readToken(await rowFor(await sql(uow), processorName, segment))
    },

    async initializeSegments(processorName, segmentCount, uow) {
      const handle = await sql(uow)
      // Only the transaction that creates the root can choose the layout.
      // A late starter may have seen an empty table before a peer initialized
      // or merged it. Adding just the missing ids would change live masks.
      await handle.query(
        `WITH root AS (
           INSERT INTO ${table} (processor_name, segment)
           SELECT $1::varchar, 0 WHERE $2::integer > 0
           ON CONFLICT (processor_name, segment) DO NOTHING
           RETURNING processor_name
         )
         INSERT INTO ${table} (processor_name, segment)
         SELECT processor_name, id FROM root CROSS JOIN generate_series(1, $2::integer - 1) AS id`,
        [processorName, segmentCount],
      )
    },

    async claimToken(processorName, segment, ownerId, uow) {
      // ONE STATEMENT: the row is created claimed, or taken when it is free,
      // stale or already this owner's, or left alone. Postgres decides it under
      // the row lock, so of several owners claiming at once exactly one gets a
      // row back. A read followed by a write let every one of them through.
      // Free and stale mean what `fetchAvailableSegments` says they mean.
      const rows = await (await sql(uow)).query<TokenRow>(
        `INSERT INTO ${table} AS t (processor_name, segment, mask, token_type, token, timestamp, owner)
         VALUES ($1, $2, 0, NULL, NULL, ${now}, $3)
         ON CONFLICT (processor_name, segment) DO UPDATE
           SET owner = EXCLUDED.owner, timestamp = EXCLUDED.timestamp
           WHERE t.owner IS NULL OR t.owner = EXCLUDED.owner OR t.timestamp IS NULL OR t.timestamp < ${cutoff("$4")}
         RETURNING t.token_type, t.token, t.timestamp, t.owner`,
        [processorName, segment, ownerId, claimTimeoutMs],
      )
      if (rows.length === 0) throw new UnableToClaimTokenError(processorName, segment)
      return readToken(rows[0])
    },

    async claimExisting(name, segment, owner) {
      const rows = await pg.query<TokenRow>(
        `UPDATE ${table} SET owner = $3, timestamp = ${now}
         WHERE processor_name = $1 AND segment = $2
           AND (owner IS NULL OR timestamp < ${cutoff("$4")})
         RETURNING token_type, token, timestamp, owner`, [name, segment, owner, claimTimeoutMs])
      if (!rows.length) throw new UnableToClaimTokenError(name, segment)
      return readToken(rows[0])
    },

    async extendClaim(processorName, segment, ownerId, uow) {
      await (await sql(uow)).query(
        `UPDATE ${table} SET timestamp = ${now}
          WHERE processor_name = $1 AND segment = $2 AND owner = $3`,
        [processorName, segment, ownerId],
      )
    },

    async releaseClaim(processorName, segment, ownerId, uow) {
      await (await sql(uow)).query(
        `UPDATE ${table} SET owner = NULL, timestamp = NULL
          WHERE processor_name = $1 AND segment = $2 AND owner = $3`,
        [processorName, segment, ownerId],
      )
    },

    async fetchSegments(processorName, uow) {
      const rows = await (await sql(uow)).query<{ segment: number | string }>(
        `SELECT segment FROM ${table} WHERE processor_name = $1 ORDER BY segment`,
        [processorName],
      )
      return rows.map((r) => Number(r.segment))
    },

    async fetchAvailableSegments(processorName, uow) {
      // Same cutoff rule as claimToken: unowned, or owned by a claim whose
      // heartbeat has gone stale. The ISO-8601 `timestamp` column compares
      // lexicographically in exactly chronological order.
      const rows = await (await sql(uow)).query<{ segment: number | string }>(
        `SELECT segment FROM ${table}
          WHERE processor_name = $1 AND (owner IS NULL OR timestamp < ${cutoff("$2")})
          ORDER BY segment`,
        [processorName, claimTimeoutMs],
      )
      return rows.map((r) => Number(r.segment))
    },

    async deleteToken(processorName, segment, uow, owner) {
      const deleted = await (await sql(uow)).query(
        `DELETE FROM ${table} WHERE processor_name = $1 AND segment = $2
         AND ($3::text IS NULL OR owner = $3) RETURNING segment`, [processorName, segment, owner ?? null])
      if (owner !== undefined && !deleted.length) throw new UnableToClaimTokenError(processorName, segment)
    },
  }
}
