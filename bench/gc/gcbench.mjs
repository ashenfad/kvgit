// GC benchmark on a studio-shaped kvgit store: N sessions, one deep
// one, one big app and delegate forks. Shared by the runners: build(kv, shape) makes the store, then the runner
// deletes one session's branch and times repo.gc over a counting store.
import { Repo } from '../../ts/dist/index.js'

export const DEFAULT_SHAPE = {
  sessions: 30, // ordinary sessions
  turns: 60, // turns per ordinary session
  commitsPerTurn: 6, // autocommits per turn (tool calls + run record)
  deepTurns: 500, // one long-lived session: deepTurns * commitsPerTurn commits
  appFiles: 3000, // one app session with a big file tree
  appTurns: 80,
  delegates: 40, // forks of sessions, a few turns each
  delegateTurns: 3,
}

const enc = new TextEncoder()
function bytes(n, seed) {
  // incompressible-ish filler so blobs differ
  const b = new Uint8Array(n)
  let x = seed | 0 || 1
  for (let i = 0; i < n; i++) {
    x ^= x << 13; x ^= x >>> 17; x ^= x << 5
    b[i] = x & 0xff
  }
  return b
}

/** Prefix class of a kvgit key, for the read log. */
export function klass(key) {
  const m = /^(__[a-z_]+__|kvgit:[a-z]+:|refs\/tags\/)/.exec(key)
  return m ? m[1] : 'user'
}

/** A KVStore wrapper that logs every call: method, key count, class, ms. */
export class Counting {
  constructor(inner, now = () => performance.now()) {
    this.inner = inner
    this.log = []
    this.on = false
    this.now = now
  }
  async #t(method, keys, cls, fn) {
    if (!this.on) return fn()
    const t0 = this.now()
    const out = await fn()
    let n = keys
    if (method === 'scan') n = out.length
    let bytesIn = 0
    if (out instanceof Map) for (const v of out.values()) bytesIn += v.length
    this.log.push({ method, n, cls, ms: this.now() - t0, bytes: bytesIn })
    return out
  }
  get(k) { return this.#t('get', 1, klass(k), () => this.inner.get(k)) }
  set(k, v) { return this.#t('set', 1, klass(k), () => this.inner.set(k, v)) }
  remove(k) { return this.#t('remove', 1, klass(k), () => this.inner.remove(k)) }
  has(k) { return this.#t('has', 1, klass(k), () => this.inner.has(k)) }
  getMany(keys) {
    const arr = [...keys]
    return this.#t('getMany', arr.length, arr.length ? klass(arr[0]) : '-', () => this.inner.getMany(arr))
  }
  setMany(items) {
    const arr = [...items]
    return this.#t('setMany', arr.length, arr.length ? klass(arr[0][0]) : '-', () => this.inner.setMany(arr))
  }
  removeMany(keys) {
    const arr = [...keys]
    return this.#t('removeMany', arr.length, arr.length ? klass(arr[0]) : '-', () => this.inner.removeMany(arr))
  }
  cas(k, v, e) { return this.#t('cas', 1, klass(k), () => this.inner.cas(k, v, e)) }
  casMany(exp, w, r) {
    const rs = r ? [...r] : []
    return this.#t('casMany', exp.size + w.size + rs.length, rs.length ? 'removes' : klass([...exp.keys()][0] ?? '-'), () => this.inner.casMany(exp, w, rs))
  }
  async *keys(prefix) {
    const t0 = this.now()
    const out = []
    for await (const k of this.inner.keys(prefix)) out.push(k)
    if (this.on) this.log.push({ method: 'scan', n: out.length, cls: prefix ?? '*', ms: this.now() - t0, bytes: 0 })
    yield* out
  }
  async *items(prefix) {
    const t0 = this.now()
    const out = []
    let bytes = 0
    for await (const kv of this.inner.items(prefix)) { out.push(kv); bytes += kv[1].length }
    if (this.on) this.log.push({ method: 'items', n: out.length, cls: prefix ?? '*', ms: this.now() - t0, bytes })
    yield* out
  }
  clear() { return this.inner.clear() }
}

/**
 * Build the store. Commits are stamped two days back (so a sweep at
 * wall time can take them), one second apart.
 */
export async function build(kv, shape = DEFAULT_SHAPE, progress = () => {}) {
  let clock = Date.now() / 1000 - 2 * 86400
  const now = () => clock
  const repo = await Repo.open(kv, { codec: 'bytes', now })
  let commits = 0
  const turn = async (wt, sess, t, extra = 0) => {
    for (let c = 0; c < shape.commitsPerTurn; c++) {
      clock += 1
      // a tool call: a file written or two, the conversation grown
      wt.set(`ws/${sess}/files/f${(t * 7 + c) % 40}.txt`, bytes(2000 + ((t + c) % 5) * 500, t * 31 + c + extra))
      wt.set(`ws/${sess}/conv/${t}`, bytes(1500 * (c + 1), t * 17 + c + extra))
      if (c === shape.commitsPerTurn - 1) {
        // the run record, with a thumbnail or two
        wt.set(`ws/${sess}/runs/${t}`, bytes(12000, t * 13 + extra))
        wt.set(`studio/turns/${t}`, enc.encode(JSON.stringify({ head: wt.head, t })))
      }
      await wt.commit()
      commits++
    }
  }
  const names = []
  for (let s = 0; s < shape.sessions; s++) {
    const name = `s-${s.toString().padStart(3, '0')}`
    names.push(name)
    const wt = await repo.worktree(name, { create: true })
    for (let t = 0; t < shape.turns; t++) await turn(wt, name, t, s * 1000)
    progress(`session ${name}: ${commits} commits so far`)
  }
  {
    const wt = await repo.worktree('s-deep', { create: true })
    for (let t = 0; t < shape.deepTurns; t++) await turn(wt, 's-deep', t, 777)
    names.push('s-deep')
    progress(`deep: ${commits} commits so far`)
  }
  {
    const wt = await repo.worktree('s-app', { create: true })
    for (let f = 0; f < shape.appFiles; f++) wt.set(`ws/s-app/app/d${f % 60}/file${f}.js`, bytes(1200 + (f % 9) * 300, f + 99))
    clock += 1
    await wt.commit()
    commits++
    for (let t = 0; t < shape.appTurns; t++) {
      // edits to a few app files per turn
      for (let k = 0; k < 4; k++) {
        const f = (t * 37 + k * 101) % shape.appFiles
        wt.set(`ws/s-app/app/d${f % 60}/file${f}.js`, bytes(1300, t * 1000 + k))
      }
      await turn(wt, 's-app', t, 555)
    }
    names.push('s-app')
    progress(`app: ${commits} commits so far`)
  }
  for (let d = 0; d < shape.delegates; d++) {
    const parent = names[d % shape.sessions]
    const name = `${parent}.d${d}`
    await repo.branches.create(name, await repo.branches.get(parent))
    const wt = await repo.worktree(name)
    for (let t = 0; t < shape.delegateTurns; t++) await turn(wt, name, 1000 + t, d * 7)
  }
  progress(`delegates: ${commits} commits total`)
  return { repo, names, commits }
}

/** Summarize a Counting log into phases by key class. */
export function summarize(log) {
  const byKey = new Map()
  let ms = 0
  let rounds = 0
  for (const e of log) {
    const k = `${e.method} ${e.cls}`
    const s = byKey.get(k) ?? { calls: 0, keys: 0, ms: 0, bytes: 0 }
    s.calls++
    s.keys += e.n
    s.ms += e.ms
    s.bytes += e.bytes
    byKey.set(k, s)
    ms += e.ms
    rounds++
  }
  return { rounds, storeMs: ms, byKey: [...byKey.entries()].sort((a, b) => b[1].ms - a[1].ms) }
}
