import { describe, expect, it } from 'vitest'
import { Memory } from '../src/backends/memory'
import { ExpiredCommitError, MissingContentError, Repo, StorageVersionError } from '../src/index'

const enc = new TextEncoder()
const dec = new TextDecoder()

/** Six commits on main ten seconds apart, over enough keys for a tree
 *  of several levels. */
async function history() {
  const store = new Memory()
  const clock = { now: 1_700_000_000 }
  const now = () => clock.now
  const repo = await Repo.open(store, { codec: 'json', now })
  const wt = await repo.worktree('main', { create: true })
  for (let i = 0; i < 40; i++) wt.set(`k${i}`, `base ${i}`)
  const commits: string[] = []
  for (let i = 0; i < 6; i++) {
    wt.set('n', i)
    wt.set(`own${i}`, `only from ${i}`)
    await wt.commit({ info: { i } })
    commits.push(wt.head)
    clock.now += 10
  }
  return { store, clock, now, repo, commits }
}

describe('repo.expire', () => {
  it('takes what old commits held and keeps their records', async () => {
    const { store, repo, commits: c } = await history()
    expect(await repo.expire({ olderThan: 25, keep: [c[0] as string] })).toBe(2)
    const log = []
    for await (const commit of repo.log({ branch: 'main' })) log.push(commit)
    expect(log.map((x) => x.expired)).toEqual([false, false, false, true, true, false, false])
    expect(log.map((x) => x.info?.i)).toEqual([5, 4, 3, 2, 1, 0, undefined])
    expect(await (await repo.snapshot({ commit: c[0] as string })).get('n')).toBe(0)
    expect(await (await repo.snapshot({ commit: c[3] as string })).get('own2')).toBe('only from 2')

    const gone = await repo.snapshot({ commit: c[1] as string }).catch((e) => e)
    expect(gone).toBeInstanceOf(ExpiredCommitError)
    expect(gone).toBeInstanceOf(MissingContentError)
    expect(gone.commit).toBe(c[1])
    expect(dec.decode((await store.get('__kvgit_version__')) as Uint8Array)).toBe('5')
    expect(await repo.gc({ minAge: 0, deep: true })).toBe(0)
  })

  it('leaves a store that opens again and goes on', async () => {
    const { store, now, repo } = await history()
    await repo.expire({ olderThan: 0 })
    const again = await Repo.open(store, { codec: 'json', now })
    const wt = await again.worktree('main')
    wt.set('more', 1)
    await wt.commit()
    expect(await again.gc({ minAge: 0, deep: true })).toBe(0)
    expect(await (await again.snapshot({ branch: 'main' })).get('k7')).toBe('base 7')
    await store.set('__kvgit_version__', enc.encode('6'))
    await expect(Repo.open(store)).rejects.toThrow(StorageVersionError)
  })

  it('tells a worktree left at an expired commit, which can refresh', async () => {
    const { store, clock, now, repo } = await history()
    const behind = await repo.worktree('main')
    const other = await (await Repo.open(store, { codec: 'json', now })).worktree('main')
    for (let i = 0; i < 3; i++) {
      other.set('n', 100 + i)
      await other.commit()
      clock.now += 10
    }
    await (await Repo.open(store, { codec: 'json', now })).expire({ olderThan: 0 })
    behind.set('mine', 1)
    await expect(behind.commit()).rejects.toThrow(ExpiredCommitError)
    behind.discard()
    await behind.refresh()
    behind.set('mine', 1)
    await behind.commit()
    expect(await (await repo.snapshot({ branch: 'main' })).get('n')).toBe(102)
  })
})
