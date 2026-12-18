// bun packages/postgres/src/__tests__/coordination.bench.ts
// A synchronized idle fleet. Use an isolated database, never an application pool.
import { globalSequenceToken } from "@kronos-ts/core"
import { postgresPool } from "../postgres-pool.js"
import { postgresTokenStore } from "../postgres-token-store.js"
import { startPostgresContainer } from "./testcontainers-setup.js"

const db = await startPostgresContainer()
const pg = postgresPool(db.connectionString)
try {
  await pg.start()
  const token = globalSequenceToken(100n)
  const members = 4
  const segments = 16
  const rounds = 7
  const store = postgresTokenStore(pg, { claimTimeoutMs: 60_000 })
  const weights = [1, 2, 2, 3]
  const weighted = weights.map(capacity => postgresTokenStore(pg, { capacity, claimTimeoutMs: 60_000 }))
  const owners = weights.flatMap((weight, i) => Array<string>(weight * 2).fill(String(i)))
  for (const processors of [10, 100, 250]) {
    const jobs = Array.from({ length: processors * members }, (_, i) => ({
      name: "bench-" + Math.floor(i / members),
      owner: String(i % members),
    }))
    await pg.query(`TRUNCATE ${pg.tables.tokens}, ${pg.tables.tokens}_members`)
    await pg.query(`INSERT INTO ${pg.tables.tokens} (processor_name, segment, owner)
      SELECT 'bench-' || p, s, (s % 4)::text FROM generate_series(0,$1::integer-1) p
      CROSS JOIN generate_series(0,15) s`, [processors])
    for (const mode of ["membership", "manual", "automatic", "weighted"]) {
      const assignment = mode === "weighted" ? owners : Array.from({length: segments}, (_, i) => String(i % members))
      if (mode === "weighted") {
        for (let id = 0; id < segments; id++) {
          await pg.query(`UPDATE ${pg.tables.tokens} SET owner = $1 WHERE segment = $2`, [owners[id], id])
        }
      }
      const elapsed: number[] = []
      const latency: number[] = []
      let before = ""
      for (let round = -1; round < rounds; round++) {
        if (round === 0) before = (await pg.query<{wal:string}>("SELECT pg_current_wal_insert_lsn()::text AS wal"))[0]!.wal
        const start = performance.now()
        let next = 0
        await Promise.all(Array.from({ length: 10 }, async () => {
          while (next < jobs.length) {
            const { name, owner } = jobs[next++]!
            const local = mode === "weighted" ? weighted[Number(owner)]! : store
            const ids = assignment.flatMap((id, i) => id === owner ? [i] : [])
            const t = performance.now()
            if (mode !== "membership") {
              await Promise.all(ids.map(id => local.store(name, id, token, undefined, owner)))
              await store.fetchSegments(name)
            }
            if (mode !== "manual") {
              const quota = await local.coordination!.quota(name, owner, segments)
              if (round >= 0 && quota !== ids.length) throw new Error("Unstable assignment")
            } else {
              await store.fetchAvailableSegments(name)
            }
            if (round >= 0) latency.push(performance.now() - t)
          }
        }))
        if (round >= 0) elapsed.push(performance.now() - start)
      }
      const [wal] = await pg.query<{bytes:string}>("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::text AS bytes",[before])
      latency.sort((a,b) => a-b)
      elapsed.sort((a,b) => a-b)
      console.log(JSON.stringify({ processors, mode, medianMs: Math.round(elapsed[3]!),
        p95Ms: Number(latency[Math.floor(latency.length * .95)]!.toFixed(2)),
        walKiBPerRound: Math.round(Number(wal!.bytes)/1024/rounds) }))
    }
  }
} finally {
  await pg.close()
  await db.stop()
}
