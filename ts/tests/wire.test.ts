/**
 * Commits in transit, against a fixture Python writes and checks too
 * (`python/tests/test_wire.py`): each writes the same stream for the
 * same history, and reads the other's.
 */

import { readFileSync } from 'node:fs'
import { describe, expect, it } from 'vitest'
import { Memory } from '../src/backends/memory'
import { ExpiredCommitError, Repo, applyWire, walkDelta } from '../src/index'
import { type PyFloat, pyDumps, pyLoads } from '../src/pyjson'
import type { WireCommit } from '../src/types'

interface Written {
  hash: string
  parents: string[]
  parent_gens: number[] | null
  time: string
  info: string | null
  updates: Record<string, string>
  removals: string[]
  base: string | null
  expired_root: string | null
}

const golden = JSON.parse(
  readFileSync(new URL('../../corpus/wire/expired.json', import.meta.url), 'utf8'),
) as { head: string; expired: string[]; commits: Written[] }
const enc = new TextEncoder()
const b64 = (bytes: Uint8Array): string => Buffer.from(bytes).toString('base64')

/** The history `build` in the Python test makes. */
async function build(): Promise<{ store: Memory; made: string[] }> {
  let clock = 1_700_006_000.25
  const store = new Memory()
  const repo = await Repo.open(store, { now: () => clock })
  const wt = await repo.worktree('main', { create: true })
  wt.set('héllo/ünïcode', enc.encode('ü'))
  wt.set('bin', Uint8Array.from([0, 255, 1, 254]))
  const made: string[] = []
  for (let i = 1; i < 6; i++) {
    wt.set('n', enc.encode(`n${i}`))
    wt.set(`own/${i}`, enc.encode(`only from ${i}`))
    if (i === 4) await wt.delete('own/1')
    await wt.commit({ info: { i, t: 1.5, nested: { list: [1, 'x', null] } } })
    made.push(wt.head)
    clock += 100
  }
  const keep = [made[1] as string, made[3] as string]
  expect(await repo.expire({ olderThan: 0, keep, minAge: 0 })).toBe(2)
  return { store, made }
}

async function written(store: Memory, want: string): Promise<Written[]> {
  const out: Written[] = []
  for await (const wc of walkDelta(store, { want })) {
    out.push({
      hash: wc.hash,
      parents: [...wc.parents],
      parent_gens: wc.parentGens === null ? null : [...wc.parentGens],
      time: pyDumps(wc.time),
      info: wc.info === null ? null : pyDumps(wc.info, { sortKeys: true }),
      updates: Object.fromEntries([...wc.updates].map(([k, v]) => [k, b64(v)])),
      removals: [...wc.removals].sort(),
      base: wc.base ?? null,
      expired_root: wc.expiredRoot ?? null,
    })
  }
  return out
}

const read = (c: Written): WireCommit => ({
  hash: c.hash,
  parents: c.parents,
  parentGens: c.parent_gens,
  time: pyLoads(c.time) as PyFloat,
  info: c.info === null ? null : pyLoads(c.info),
  updates: new Map(
    Object.entries(c.updates).map(([k, v]) => [k, new Uint8Array(Buffer.from(v, 'base64'))]),
  ),
  removals: new Set(c.removals),
  ...(c.base !== null && { base: c.base }),
  ...(c.expired_root !== null && { expiredRoot: c.expired_root }),
})

async function stateOf(repo: Repo, commit: string): Promise<Record<string, string>> {
  const at = await repo.snapshot({ commit })
  const out: Record<string, string> = {}
  for (const key of await at.keys()) out[key] = b64((await at.get(key)) as Uint8Array)
  return out
}

describe('commits in transit, golden', () => {
  it('the same history is sent as the fixture', async () => {
    const { store, made } = await build()
    expect(made.at(-1)).toBe(golden.head)
    expect(await written(store, golden.head)).toEqual(golden.commits)
  })

  it('the fixture is received, and sent on as it came', async () => {
    const store = new Memory()
    const applied = await applyWire(store, golden.commits.map(read), { createBranch: 'main' })
    expect(applied.head).toBe(golden.head)
    expect(await written(store, golden.head)).toEqual(golden.commits)
    const here = await Repo.open(store)
    const there = await Repo.open((await build()).store)
    for (const { hash } of golden.commits) {
      if (golden.expired.includes(hash)) {
        expect((await here.getCommit(hash)).expired).toBe(true)
        await expect(here.snapshot({ commit: hash })).rejects.toThrow(ExpiredCommitError)
      } else expect(await stateOf(here, hash)).toEqual(await stateOf(there, hash))
    }
    expect(await here.gc({ minAge: 0, deep: true })).toBe(0)
  })
})
