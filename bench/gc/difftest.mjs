// Run: (cd ts && pnpm build) && KVGIT_OLD=<dist> node bench/gc/difftest.mjs [runs]
// MUTATE=1 truncates every list instead, to check the test catches it.
// PIECES=n has the new GC remove n keys a piece.
//
// Differential test: random histories written by the new kvgit (with
// added lists), swept by today's GC (kvgit 0.5.0) and by the new GC on
// identical copies. The two must leave the same keys (lists aside), and
// every branch and tag must stay readable after the new sweep. Then half
// the branches go and both sweep again, so the new sweep leans on the
// lists its first sweep gave commits that had none.
// The kvgit under test (this checkout's build) and a released one to
// compare with: KVGIT_OLD names that one's dist directory.
const W = process.env.KVGIT_NEW ?? new URL('../../ts/dist', import.meta.url).pathname
const OLDP = process.env.KVGIT_OLD
if (!OLDP) throw new Error('set KVGIT_OLD to the dist directory of a released @agex-ts/kvgit')
const NEW = await import(`${W}/index.js`)
const { Memory: NewMem } = await import(`${W}/backends/memory.js`)
const OLD = await import(`${OLDP}/index.js`)
const { Memory: OldMem } = await import(`${OLDP}/backends/memory.js`)

function rng(seed) {
  let x = seed >>> 0 || 1
  return () => { x ^= x << 13; x >>>= 0; x ^= x >>> 17; x ^= x << 5; x >>>= 0; return x / 4294967296 }
}

async function scenario(seed, ops, dropShare) {
  const r = rng(seed)
  const pick = (a) => a[Math.floor(r() * a.length)]
  let clock = 1_000_000
  const now = () => clock
  const kv = new NewMem()
  const repo = await NEW.Repo.open(kv, { codec: 'bytes', now })
  const values = Array.from({ length: 12 }, (_, i) => new Uint8Array(200 + i * 37).fill(i + 1))
  const keys = Array.from({ length: 25 }, (_, i) => `d${i % 4}/k${i}`)
  const commits = [] // every commit made
  const wts = new Map()
  const wt = async (b) => { if (!wts.has(b)) wts.set(b, await repo.worktree(b)); return wts.get(b) }
  await repo.worktree('main', { create: true })
  let n = 0
  const stats = {}
  const tally = (k) => { stats[k] = (stats[k] ?? 0) + 1 }
  for (let i = 0; i < ops; i++) {
    clock += 1 + Math.floor(r() * 40)
    if (r() < 0.05) clock += 2000
    const branches = (await repo.branches.list()).filter((b) => !b.startsWith('refs/'))
    const b = pick(branches)
    const op = r()
    try {
      if (op < 0.45) {
        const w = await wt(b)
        await w.refresh().catch(() => {})
        if (r() < 0.25 && commits.includes(w.head)) {
          // undo the branch's last commit: a tree its grandparent had,
          // and so nodes an older commit wrote, written again
          await w.revert(w.head, { onConflict: 'abandon' })
          commits.push(w.head); tally('undo')
        } else {
          for (let k = 0, m = 1 + Math.floor(r() * 3); k < m; k++) w.set(pick(keys), pick(values))
          if (r() < 0.2) await w.delete(pick(keys))
          await w.commit()
          commits.push(w.head); tally('commit')
        }
      } else if (op < 0.52) {
        // a stale second worktree on the branch: its commit merges three ways
        const stale = await repo.worktree(b)
        const w = await wt(b)
        await w.refresh().catch(() => {}); w.set(pick(keys), pick(values)); await w.commit(); commits.push(w.head)
        stale.set(pick(keys), pick(values)); await stale.commit(); commits.push(stale.head); tally('three-way')
        await w.refresh()
      } else if (op < 0.62) {
        const at = r() < 0.5 && commits.length ? pick(commits) : await repo.branches.get(b)
        await repo.branches.create(`b${n++}`, at); tally('fork')
      } else if (op < 0.70) {
        const other = pick(branches)
        if (other !== b) { const w = await wt(b); await w.refresh(); await w.merge({ branch: other }, { onConflict: 'abandon', fastForward: r() < 0.5 }); commits.push(w.head); tally('merge') }
      } else if (op < 0.76 && commits.length) {
        const w = await wt(b); await w.refresh(); await w.cherryPick(pick(commits), { onConflict: 'abandon' }); commits.push(w.head); tally('cherry-pick')
      } else if (op < 0.80 && commits.length) {
        const w = await wt(b); await w.refresh(); await w.revert(pick(commits), { onConflict: 'abandon' }); commits.push(w.head); tally('revert')
      } else if (op < 0.87 && commits.length) {
        const w = await wt(b); await w.refresh(); await w.reset(pick(commits)); tally('reset')
      } else if (op < 0.94 && branches.length > 2) {
        await repo.branches.delete(b); wts.delete(b); tally('delete')
      } else if (op < 0.97 && commits.length) {
        await repo.tags.create(`t${n++}`, pick(commits)); tally('tag')
      } else {
        const tags = await repo.tags.list()
        if (tags.length) { await repo.tags.delete(pick(tags)); tally('untag') }
      }
    } catch (e) {
      if (!/conflict|Conflict|no common|moved|Unknown/i.test(String(e))) throw e
      tally('refused')
    }
  }
  // older writers: drop a share of the lists, or ('older') those of the
  // first half of the commits written, as a store older kvgit began
  const lists = []
  for await (const k of kv.keys('__added__')) lists.push(k)
  let cutoff = -Infinity
  const timeOf = async (k) => JSON.parse(new TextDecoder().decode(await kv.get('__commit_time__' + k.slice(9))))
  if (dropShare === 'older') {
    const times = []
    for (const k of lists) times.push(await timeOf(k))
    cutoff = times.sort((a, b) => a - b)[Math.floor(times.length / 2)]
  }
  let dropped = 0
  for (const k of lists) {
    if (dropShare === 'older') {
      if ((await timeOf(k)) < cutoff) { await kv.remove(k); dropped++ }
    } else if (dropShare === 'truncate') {
      const cut = dropLastNode(await kv.get(k))
      if (cut) { await kv.set(k, cut); dropped++ }
    } else if (r() < dropShare) { await kv.remove(k); dropped++ }
  }
  return { kv, now, stats, lists: lists.length, dropped }
}

// A list (see crates/core/src/added.rs) without its last node: the
// version byte, then the node section's count and items.
function dropLastNode(raw) {
  let at = 1
  const leb = () => {
    let n = 0
    for (let shift = 0; ; shift += 7) {
      const b = raw[at++]
      n += (b & 0x7f) * 2 ** shift
      if (!(b & 0x80)) return n
    }
  }
  const count = leb()
  if (count === 0 || count > 127) return null
  const items = at
  let last = at
  for (let i = 0; i < count; i++) {
    last = at
    if (raw[at++] === 0) at += 32
    else at += leb()
  }
  return Uint8Array.from([raw[0], count - 1, ...raw.subarray(items, last), ...raw.subarray(at)])
}

// Whether the new sweep's store `b` matches the old one's `a`: the same
// keys, lists aside, the same count removed, every kept commit whole,
// and no list left for a commit gone. `before` is the store as both
// sweeps found it, where every kept commit must already be whole.
async function compare(before, a, b, removedA, removedB) {
  const ka = await keyset(a, true)
  const kb = await keyset(b, true)
  const onlyA = [...ka].filter((k) => !kb.has(k))
  const onlyB = [...kb].filter((k) => !ka.has(k))
  const kept = new Set()
  for await (const k of a.keys('__commit_root__')) kept.add(k.slice('__commit_root__'.length))
  const lostBefore = await missing(before, kept)
  if (lostBefore.length) throw new Error(`the checker is wrong: ${lostBefore.length} missing before the sweep`)
  const lost = await missing(b, kept)
  if (lost.length) onlyB.push(`${lost.length} missing from kept commits' trees, e.g. ${lost[0]}`)
  const strays = []
  for await (const k of b.keys('__added__')) if (!(await b.has('__commit_root__' + k.slice(9)))) strays.push(k)
  if (onlyA.length || onlyB.length || removedA !== removedB || strays.length) {
    return {
      problem: `removed ${removedA} vs ${removedB}; only old kept ${onlyA.length}, only new kept ${onlyB.length}, stray lists ${strays.length} ${JSON.stringify(onlyA.slice(0, 3))} ${JSON.stringify(onlyB.slice(0, 3))}`,
    }
  }
  return { problem: null, refs: kept.size }
}

async function copy(from, Mem) {
  const to = new Mem()
  for await (const [k, v] of from.items()) await to.set(k, v)
  return to
}
async function keyset(kv, skipLists) {
  const out = new Set()
  for await (const k of kv.keys()) if (!(skipLists && k.startsWith('__added__')) && k !== '__gc_lease__') out.add(k)
  return out
}
// Whether every surviving commit's tree is whole in the store, read
// from raw node bytes (kvgit reads a missing node as empty, and its
// decoded-node memo outlives any one store, so its API can't tell).
const dec = new TextDecoder()
async function missing(kv, kept) {
  const empty = Buffer.from(await crypto.subtle.digest('SHA-256', new TextEncoder().encode('{"items":{},"kind":"leaf"}'))).toString('hex')
  const seen = new Set()
  const lost = []
  const walk = async (hash) => {
    if (hash === empty || seen.has(hash)) return
    seen.add(hash)
    const raw = await kv.get('kvgit:keyset:' + hash)
    if (raw === null) { lost.push('node ' + hash); return }
    const node = JSON.parse(dec.decode(raw))
    if (node.children) for (const child of Object.values(node.children)) await walk(child)
    if (node.items) for (const item of Object.values(node.items)) {
      const entry = typeof item === 'string' ? JSON.parse(item.startsWith('[') ? item : Buffer.from(item, 'base64').toString('utf8')) : item
      if (!(await kv.has(entry[0]))) lost.push('blob ' + entry[0])
      for (const chunk of entry[1]?.chunks ?? []) if (!(await kv.has('kvgit:chunk:' + chunk))) lost.push('chunk ' + chunk)
    }
  }
  for (const c of kept) {
    const raw = await kv.get('__commit_root__' + c)
    if (raw !== null) await walk(JSON.parse(dec.decode(raw)))
  }
  return lost
}

let failures = 0
const runs = Number(process.argv[2] ?? 30)
for (let seed = 1; seed <= runs; seed++) {
  for (const drop of (process.env.MUTATE ? ['truncate'] : [0, 0.3, 1, 'older'])) {
    const { kv, now, stats, lists, dropped } = await scenario(seed * 7919, 160, drop)
    for (const deep of [false, true]) {
      for (const minAge of [300, 0]) {
        const a = await copy(kv, OldMem)
        const b = await copy(kv, NewMem)
        const ra = await OLD.Repo.open(a, { codec: 'bytes', now })
        const rb = await NEW.Repo.open(b, { codec: 'bytes', now })
        const pieceKeys = process.env.PIECES ? Number(process.env.PIECES) : undefined
        const listed = async () => { const out = new Set(); for await (const k of b.keys('__added__')) out.add(k); return out }
        const before = await listed()
        let removedA = await ra.gc({ minAge, deep })
        let removedB = await rb.gc({ minAge, deep, pieceKeys })
        const backfilled = [...(await listed())].filter((k) => !before.has(k)).length
        let found = await compare(kv, a, b, removedA, removedB)
        let round = 1
        if (!found.problem) {
          round = 2
          const branches = (await ra.branches.list()).sort()
          for (const name of branches.filter((_, i) => i % 2 === 1)) {
            await ra.branches.delete(name)
            await rb.branches.delete(name)
          }
          removedA = await ra.gc({ minAge: 0, deep })
          removedB = await rb.gc({ minAge: 0, deep, pieceKeys })
          found = await compare(a, a, b, removedA, removedB)
        }
        if (found.problem) {
          failures++
          console.log(`FAIL seed ${seed} drop ${drop} deep ${deep} minAge ${minAge} round ${round}: ${found.problem}`)
        } else if (seed === 1 && !deep && minAge === 300) {
          console.log(`ok seed 1 drop ${drop}: ${JSON.stringify(stats)}, ${lists} lists (${dropped} dropped, ${backfilled} backfilled), ${found.refs} commits kept whole after two sweeps`)
        }
      }
    }
  }
}
console.log(failures ? `${failures} FAILURES` : `all ${runs * 4 * 4} pairs of sweeps agree, twice each`)
