/**
 * PackRemote where devices let go of old contents: pushes go on, the
 * repo keeps what it was sent, and a history that has expired commits
 * can be sent to a repo that has none of it.
 */

import { Encoder } from 'cbor-x'
import { describe, expect, it } from 'vitest'
import { Memory } from '../src/backends/memory'
import { FakeGithub } from '../src/github/fake'
import {
  MANIFEST_PATH,
  type PackManifest,
  PackRemote,
  type PackRemoteOptions,
} from '../src/github/index'
import { gunzip } from '../src/github/pack'
import { MergeChoice, Repo, type Worktree, pullBranch, pushBranch, syncBranch } from '../src/index'

const DAY = 86_400
const BRANCH = 'chat'
const bytes = (s: string): Uint8Array => new TextEncoder().encode(s)

/** A device over `gh`, its clock shared by those given the same one. */
async function device(gh: FakeGithub, clock: { now: number }, opts: PackRemoteOptions = {}) {
  const store = new Memory()
  const repo = await Repo.open(store, { now: () => clock.now })
  const remote = new PackRemote(gh.client(), store, opts)
  const commit = async (wt: Worktree, key: string, value: Uint8Array): Promise<string> => {
    wt.set(key, value)
    wt.set('last', bytes(key))
    await wt.commit()
    return wt.head
  }
  return {
    store,
    repo,
    remote,
    commit,
    push: () => pushBranch(store, remote, BRANCH),
    pull: () => pullBranch(store, remote, BRANCH),
    expire: (keep: string[] = []) => repo.expire({ olderThan: 7 * DAY, keep, minAge: 0 }),
    expired: async (): Promise<string[]> => {
      const out: string[] = []
      for await (const c of repo.log({ branch: BRANCH })) if (c.expired) out.push(c.hash)
      return out
    },
  }
}

type Device = Awaited<ReturnType<typeof device>>

const files = (gh: FakeGithub): Map<string, Uint8Array> =>
  gh.commits.get(gh.refs.get(`refs/heads/${BRANCH}`) as string)?.files as Map<string, Uint8Array>
const manifest = (gh: FakeGithub): PackManifest =>
  JSON.parse(new TextDecoder().decode(files(gh).get(MANIFEST_PATH)))

/** The format of each pack at the head, oldest first. */
async function formats(gh: FakeGithub): Promise<unknown[]> {
  const cbor = new Encoder({ useRecords: false, mapsAsObjects: true })
  const packs = manifest(gh).packs.map((p) => files(gh).get(p.path) as Uint8Array)
  return Promise.all(packs.map(async (p) => cbor.decode(await gunzip(p)).format))
}

async function same(a: Device, b: Device, commit: string): Promise<void> {
  const [x, y] = [await a.repo.snapshot({ commit }), await b.repo.snapshot({ commit })]
  const keys = (await x.keys()).sort()
  expect((await y.keys()).sort()).toEqual(keys)
  for (const key of keys) expect(await y.get(key)).toEqual(await x.get(key))
}

/** `days` commits a day apart, the last at the head. */
async function daily(d: Device, clock: { now: number }, days: number, each?: () => Promise<void>) {
  const wt = await d.repo.worktree(BRANCH, { create: true })
  const made: string[] = []
  for (let i = 0; i < days; i++) {
    made.push(await d.commit(wt, `day/${i}`, bytes(`what day ${i} held`)))
    await each?.()
    clock.now += DAY
  }
  return { wt, made }
}

describe('a repo synced from devices that expire', () => {
  it('takes a push a day for a month, folding, and keeps every day whole', async () => {
    const gh = new FakeGithub()
    const clock = { now: 1_700_000_000 }
    const a = await device(gh, clock)
    const { made } = await daily(a, clock, 32, async () => {
      expect((await a.push()).status).toMatch(/created|pushed/)
      await a.expire()
    })
    expect((await a.expired()).length).toBeGreaterThan(20)
    expect(manifest(gh).packs.length).toBeLessThanOrEqual(16)

    // Folded from the packs, so in the format older readers know.
    expect(new Set(await formats(gh))).toEqual(new Set([2]))
    const b = await device(gh, clock)
    expect((await b.pull()).localHead).toBe(made.at(-1))
    expect(await b.expired()).toEqual([])
    for (const [i, hash] of made.entries()) {
      const at = await b.repo.snapshot({ commit: hash })
      expect(await at.get(`day/${i}`)).toEqual(bytes(`what day ${i} held`))
    }
    expect(await b.store.get('__kvgit_version__')).toEqual(bytes('4'))
  })

  it('repacks to one pack that keeps what the device let go of', async () => {
    const gh = new FakeGithub()
    const clock = { now: 1_700_000_000 }
    const a = await device(gh, clock)
    const { made } = await daily(a, clock, 12, async () => void (await a.push()))
    expect(await a.expire()).toBeGreaterThan(0)
    expect(await a.remote.repack(BRANCH)).toBe(true)
    expect(manifest(gh).packs).toHaveLength(1)
    const b = await device(gh, clock)
    await b.pull()
    expect(await b.expired()).toEqual([])
    await same(a, b, made.at(-1) as string)
  })

  it('folds and repacks without reading the large values kept outside packs', async () => {
    const gh = new FakeGithub()
    const clock = { now: 1_700_000_000 }
    const a = await device(gh, clock, { valueBlobBytes: 4096, inlineBytes: 8192, maxPacks: 4 })
    const wt = await a.repo.worktree(BRANCH, { create: true })
    const photos: Uint8Array[] = []
    const made: string[] = []
    for (let i = 0; i < 12; i++) {
      const photo = crypto.getRandomValues(new Uint8Array(20_000))
      photos.push(photo)
      made.push(await a.commit(wt, 'photo', photo))
      gh.calls.length = 0
      await a.push()
      // Nothing the size of a photo came back.
      for (const c of gh.calls.filter((c) => c.kind === 'raw')) {
        expect(gh.blobs.get(c.detail)?.length).toBeLessThan(20_000)
      }
      await a.expire()
      clock.now += DAY
    }
    expect((await a.expired()).length).toBeGreaterThan(2)
    await a.remote.repack(BRANCH)
    const b = await device(gh, clock)
    await b.pull()
    for (const [i, hash] of made.entries()) {
      const at = await b.repo.snapshot({ commit: hash })
      expect(await at.get('photo')).toEqual(photos[i])
    }
  })
})

describe('a history with expired commits, pushed to a repo that has none of it', () => {
  it.each([undefined, 40])('arrives as it is (maxPackBytes %s)', async (maxPackBytes) => {
    const gh = new FakeGithub()
    const clock = { now: 1_700_000_000 }
    const a = await device(gh, clock, maxPackBytes === undefined ? {} : { maxPackBytes })
    const { wt, made } = await daily(a, clock, 14)
    const kept = made[2] as string
    await a.expire([kept])
    const gone = await a.expired()
    expect(gone).toContain(made[3])
    expect((await a.push()).status).toBe('created')

    // A pack's tip is what a fork builds on: never one that expired.
    const { packs } = manifest(gh)
    for (const p of packs) expect(gone).not.toContain(p.tip)
    if (maxPackBytes !== undefined) expect(packs.length).toBeGreaterThan(3)

    const b = await device(gh, clock)
    await b.pull()
    expect(await b.expired()).toEqual(gone)
    await same(a, b, kept)
    await same(a, b, made.at(-1) as string)

    // And goes on, either way, and folds to the same.
    clock.now += 1
    const more = await b.commit(await b.repo.worktree(BRANCH), 'more', bytes('from b'))
    expect((await b.push()).status).toBe('pushed')
    expect((await a.pull()).localHead).toBe(more)
    await b.remote.repack(BRANCH)
    await wt.refresh()
    const c = await device(gh, clock)
    await c.pull()
    expect(await c.expired()).toEqual(gone)
    await same(a, c, more)
    await same(a, c, kept)
  })

  it('is in format 3 packs, which older readers refuse, under a format 2 manifest', async () => {
    const gh = new FakeGithub()
    const clock = { now: 1_700_000_000 }
    const a = await device(gh, clock)
    await daily(a, clock, 12)
    await a.expire()
    await a.push()
    expect(manifest(gh).format).toBe(2)
    expect(await formats(gh)).toEqual([3])
  })
})

describe('a device offline for longer than the others keep', () => {
  it('syncs its work, made on what they let go of', async () => {
    const gh = new FakeGithub()
    const clock = { now: 1_700_000_000 }
    const [a, b] = [await device(gh, clock), await device(gh, clock)]
    const { wt } = await daily(a, clock, 2)
    await a.push()
    await b.pull()
    const mine = await b.repo.worktree(BRANCH)
    const work = await b.commit(mine, 'offline', bytes('work'))
    const day = async (i: number): Promise<void> => {
      await a.commit(wt, `later/${i}`, bytes(`later ${i}`))
      await a.push()
      clock.now += DAY
    }
    for (let i = 0; i < 9; i++) await day(i)
    await a.expire()
    const gone = await a.expired()
    expect(gone.length).toBeGreaterThan(2)

    const met = await syncBranch(b.store, b.remote, BRANCH)
    expect(met.status).toBe('diverged')
    const merged = await mine.merge(
      { commit: met.pull.remoteHead as string },
      { defaultMerge: MergeChoice.OURS },
    )
    expect((await b.push()).status).toBe('pushed')
    const pulled = await a.pull()
    expect(pulled).toMatchObject({ status: 'fast-forwarded', transferred: 2 })
    expect((await a.expired()).sort()).toEqual([...gone].sort())
    await same(b, a, merged.commit as string)
    await same(b, a, work)

    const c = await device(gh, clock)
    await c.pull()
    expect(await c.expired()).toEqual([])
    await same(b, c, work)
  })
})
