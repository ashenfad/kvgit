import { beforeEach, describe, expect, it } from 'vitest'
import { Memory } from '../src/backends/memory'
import { MergeChoice, MissingContentError, Repo, walkDelta } from '../src/index'
import { blobKey } from '../src/versioned/layout'

const enc = new TextEncoder()
const dec = new TextDecoder()
const bytes = (s: string): Uint8Array => enc.encode(s)
const key = (i: number): string => `k${String(i).padStart(2, '0')}`

/** The store keys of everything a commit holds. */
async function contents(store: Memory, commit: string): Promise<Set<string>> {
  const held = new Set<string>()
  const root = await store.get(`__commit_root__${commit}`)
  const queue = [`kvgit:keyset:${JSON.parse(dec.decode(root as Uint8Array))}`]
  for (let at = queue.pop(); at !== undefined; at = queue.pop()) {
    held.add(at)
    const node = JSON.parse(dec.decode((await store.get(at)) as Uint8Array))
    for (const h of Object.values(node.children ?? {})) queue.push(`kvgit:keyset:${h}`)
    for (const e of Object.values(node.items ?? {})) held.add(JSON.parse(atob(e as string))[0])
  }
  return held
}

/** The store without what `commit` holds and none of `kept` does: a
 *  copy, since the first one's cache still holds what was written. */
async function lose(store: Memory, commit: string, ...kept: string[]): Promise<Memory> {
  const lost = await contents(store, commit)
  for (const k of kept) for (const held of await contents(store, k)) lost.delete(held)
  expect(lost.size).toBeGreaterThan(0)
  return copy(store, lost)
}

async function copy(store: Memory, without: Set<string>): Promise<Memory> {
  const out = new Memory()
  for await (const [k, v] of store.items()) if (!without.has(k)) await out.set(k, v)
  return out
}

async function dump(store: Memory): Promise<Map<string, string>> {
  const all = new Map<string, string>()
  for await (const [k, v] of store.items()) all.set(k, dec.decode(v))
  return all
}

describe('a commit whose contents are gone', () => {
  let store: Memory
  let old: string
  let head: string

  beforeEach(async () => {
    store = new Memory()
    const wt = await (await Repo.open(store)).worktree('main', { create: true })
    for (let i = 0; i < 40; i++) wt.set(key(i), bytes(`old ${i}`))
    old = (await wt.commit()).commit as string
    for (let i = 0; i < 20; i++) wt.set(key(i), bytes(`new ${i}`))
    head = (await wt.commit()).commit as string
    store = await lose(store, old, head)
  })

  it('fails reads and listings, and leaves the head alone', async () => {
    const repo = await Repo.open(store)
    const snap = await repo.snapshot({ commit: old })
    await expect(snap.get('k00')).rejects.toThrow(MissingContentError)
    await expect(snap.getMany(['k00', 'k30'])).rejects.toThrow(MissingContentError)
    await expect(snap.has('k00')).rejects.toThrow(MissingContentError)
    await expect(snap.keys()).rejects.toThrow(MissingContentError)
    await expect(snap.keysWithPrefix('k')).rejects.toThrow(MissingContentError)
    await expect(snap.raw.get('k00')).rejects.toThrow(MissingContentError)

    const now = await repo.worktree('main')
    expect([...(await now.keys())]).toHaveLength(40)
    expect(await now.get('k00')).toEqual(bytes('new 0'))
    expect(await now.get('k30')).toEqual(bytes('old 30'))
    expect((await repo.getCommit(old)).hash).toBe(old)
  })

  it('fails diffs, and refuses a branch, a tag, a reset or an apply', async () => {
    const repo = await Repo.open(store)
    const wt = await repo.worktree('main')
    const before = await dump(store)
    await expect(repo.diff(old, head)).rejects.toThrow(MissingContentError)
    await expect(repo.diff(head, old)).rejects.toThrow(MissingContentError)
    await expect(repo.branches.create('again', old)).rejects.toThrow(MissingContentError)
    await expect(repo.tags.create('again', old)).rejects.toThrow(MissingContentError)
    await expect(wt.reset(old)).rejects.toThrow(MissingContentError)
    await expect(wt.apply(old, head)).rejects.toThrow(MissingContentError)
    await expect(wt.apply(head, old)).rejects.toThrow(MissingContentError)
    expect(await dump(store)).toEqual(before)
    expect(wt.head).toBe(head)
    expect(await wt.get('k00')).toEqual(bytes('new 0'))
  })

  it('fails a transfer that needs it', async () => {
    const all = async () => {
      for await (const _ of walkDelta(store, { want: head })) void _
    }
    await expect(all()).rejects.toThrow(MissingContentError)
  })
})

it('fails a value that is gone, and never tells a merge function it was absent', async () => {
  const store = new Memory()
  const repo = await Repo.open(store)
  const main = await repo.worktree('main', { create: true })
  main.set('a', bytes('base a'))
  main.set('b', bytes('b'))
  const base = (await main.commit()).commit as string
  await repo.branches.create('dev', base)
  const dev = await repo.worktree('dev')
  main.set('a', bytes('ours'))
  dev.set('a', bytes('theirs'))
  const head = (await main.commit()).commit as string
  await dev.commit()
  const lost = await blobKey(bytes('base a'))
  expect((await contents(store, base)).has(lost)).toBe(true)

  const fresh = await Repo.open(await copy(store, new Set([lost])))
  const snap = await fresh.snapshot({ commit: base })
  expect(await snap.get('b')).toEqual(bytes('b'))
  await expect(snap.get('a')).rejects.toThrow("the value of 'a' is missing")
  let asked = 0
  const wt = await fresh.worktree('main')
  const merging = wt.merge(
    { branch: 'dev' },
    {
      defaultMerge: () => {
        asked++
        return MergeChoice.OURS
      },
    },
  )
  await expect(merging).rejects.toThrow(MissingContentError)
  expect(asked).toBe(0)
  expect(await fresh.branches.get('main')).toBe(head)
})
