import { expect, it } from "bun:test"
import { postgresTokenStore, segmentQuota } from "../postgres-token-store.js"
import { postgresPool } from "../postgres-pool.js"

it("rejects invalid capacity before opening a pool", () => {
  const pg = postgresPool("postgres://localhost/unused")
  for (const capacity of [0, -1, 0.1, NaN, Infinity, 2 ** 31]) {
    expect(() => postgresTokenStore(pg, { capacity })).toThrow(RangeError)
  }
})

it("preserves extra segments on equal remainders and handles idle replicas", () => {
  const members = [0, 1, 1].map((held, i) => ({ member_id: String(i), held, capacity: 1 }))
  expect(members.map(m => segmentQuota(members, m.member_id, 2))).toEqual([0, 1, 1])
})

it("assigns every segment within one of each proportional share, independently of row order", () => {
  for (const capacities of [[1], [1, 1, 1], [1, 2, 5], [1, 100, 10, 2], [2147483647, 2147483646]]) {
    const total = capacities.reduce((a, b) => a + b)
    const members = capacities.map((capacity, i) => ({ member_id: String(i), capacity, held: i }))
    for (const count of [1, 2, 3, 5, 8, 16, 255, 65536]) {
      const shares = members.map(m => segmentQuota(members, m.member_id, count))
      expect(shares.reduce((a, b) => a + b)).toBe(count)
      members.forEach((m, i) => {
        expect(shares[i]).toBe(segmentQuota([...members].reverse(), m.member_id, count))
        expect(Math.abs(shares[i]! - count * m.capacity / total)).toBeLessThan(1)
      })
    }
  }
})
