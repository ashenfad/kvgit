/**
 * Run an operation of the core against a store.
 *
 * The core never touches a store: an operation hands back each thing it
 * needs as a request, and this performs it and hands back the answer. A
 * request that throws is answered as failed; the operation unwinds,
 * undoing what it wrote, and the error is thrown once it is done.
 *
 * @internal
 */

import type { ContentCache, Op, WorktreeState } from '../../wasm/kvgit_wasm.js'
import { core, coreIfLoaded } from '../core'
import {
  BranchExistsError,
  BranchMovedError,
  ConcurrencyError,
  CorruptHeadError,
  ExpiredCommitError,
  GcBusy,
  IntegrityError,
  MergeConflict,
  MissingContentError,
  StorageVersionError,
  TagExistsError,
  UnknownBranchError,
  UnknownCommitError,
  UnknownTagError,
} from '../errors'
import { CantMark } from '../merges'
import { pyDumps } from '../pyjson'
import { type BytesMergeFn, type KVStore, MergeChoice, type PostCheck } from '../types'
import { GC_LEASE_KEY, blobKey, loadsInfo } from './layout'
import { leaseEnv } from './lease'

/** What a landed (or abandoned) commit reports. */
export interface Committed {
  merged: boolean
  commit: string | null
  strategy: 'no_op' | 'fast_forward' | 'three_way'
  autoMerged: string[]
  carried: string[]
  /** Each changed key's stored entry, or null where it was removed. */
  changes: Array<[string, StoredEntry | null]>
  roots: Array<[string, string]>
  generations: Array<[string, number]>
  stamped: boolean
}

export type StoredEntry = [string, { size: number; created_at?: number; chunks?: string[] }]

interface Failure {
  kind: string
  message: string
  branch?: string
  base?: string
  head?: string
  tag?: string
  commit?: string
  keys?: string[]
  failures?: Array<[string, string]>
}

type Note =
  | {
      kind: 'from_backup' | 'from_recoverer' | 'recoverer_missed' | 'healed'
      branch: string
      answer: string | null
    }
  | { kind: 'lease_overrun'; overrun: number; ttl: number }

export interface DriveEnv {
  store: KVStore
  /** The bytes the operation writes by key without reading them;
   *  values merge functions make join it. */
  held?: Map<string, Uint8Array>
  /** The functions the operation names by number. */
  mergeFns?: readonly BytesMergeFn[]
  /** The check the operation runs over the values they make. */
  postCheck?: PostCheck | undefined
  recover?: ((store: KVStore, branch: string) => Promise<string | null>) | undefined
  /** The clock commit and tag times are read from, in seconds. */
  now: () => number
  /** The worktree state the operation reads from and moves. */
  tree?: WorktreeState
}

const encoder = new TextEncoder()

/** The content cache each store is read through, once a repository
 *  opened over it gave it one. Every operation on the store uses it. */
const caches = new WeakMap<KVStore, ContentCache>()

/** @internal Read `store` through `cache` from now on. */
export function cacheStore(store: KVStore, cache: ContentCache): void {
  caches.set(store, cache)
}

/** @internal The content cache `store` is read through, if any. */
export function cacheOf(store: KVStore): ContentCache | undefined {
  return caches.get(store)
}

/** Per store: who to tell when its operations wait out a sweep, and
 *  how many are waiting now. */
interface GcWaits {
  listeners: Set<(waiting: boolean) => void>
  waiting: number
}

const gcWaits = new WeakMap<KVStore, GcWaits>()

function gcWaitsOf(store: KVStore): GcWaits {
  let entry = gcWaits.get(store)
  if (entry === undefined) {
    entry = { listeners: new Set(), waiting: 0 }
    gcWaits.set(store, entry)
  }
  return entry
}

/**
 * Be told when writes to `store` are held up by a sweep: `listener`
 * gets `true` when the first operation on the store starts waiting out
 * another's GC lease, and `false` when none is waiting any more. Every
 * handle on the store counts, whichever repository opened it. Returns
 * the function that stops the listener.
 */
export function watchGcWaits(store: KVStore, listener: (waiting: boolean) => void): () => void {
  const entry = gcWaitsOf(store)
  entry.listeners.add(listener)
  return () => {
    entry.listeners.delete(listener)
  }
}

/** Mark `run` waiting on a sweep or not, telling the store's listeners
 *  when the first starts waiting and when the last stops. */
function setWaiting(store: KVStore, run: Run, waiting: boolean): void {
  if (run.waiting === waiting) return
  run.waiting = waiting
  const entry = gcWaitsOf(store)
  entry.waiting += waiting ? 1 : -1
  if (entry.waiting !== (waiting ? 1 : 0)) return
  for (const listener of entry.listeners) {
    try {
      listener(waiting)
    } catch (e) {
      console.warn('kvgit: a GC wait listener threw:', e)
    }
  }
}

/** Whether request `kind` keeps an operation that waits on a sweep
 *  waiting: another sleep, or the read of the lease between sleeps. */
function stillWaiting(op: Op, kind: string): boolean {
  if (kind === 'wait') return true
  if (kind !== 'get') return false
  const keys = JSON.parse(op.requestJson()) as string[]
  return keys.length === 1 && keys[0] === GC_LEASE_KEY
}

/** Byte strings laid end to end, and their lengths. */
export function pack(values: Iterable<Uint8Array>): [Uint8Array, Uint32Array] {
  const list = [...values]
  const lengths = new Uint32Array(list.length)
  let total = 0
  for (let i = 0; i < list.length; i++) {
    lengths[i] = (list[i] as Uint8Array).length
    total += lengths[i] as number
  }
  const data = new Uint8Array(total)
  let at = 0
  for (const v of list) {
    data.set(v, at)
    at += v.length
  }
  return [data, lengths]
}

/** The byte strings `pack` laid end to end. */
export function unpack(data: Uint8Array, lengths: Uint32Array): Uint8Array[] {
  const out: Uint8Array[] = []
  let at = 0
  for (const n of lengths) {
    out.push(data.slice(at, at + n))
    at += n
  }
  return out
}

/** Read and write through the store's cache, if it has one. */
function cached(op: Op, store: KVStore): Op {
  const cache = caches.get(store)
  if (cache !== undefined) op.useCache(cache)
  return op
}

/** An answer's JSON, integers past the safe range kept exact. The core
 *  writes JSON without spaces, so a number starts after `:`, `[` or
 *  `,`; plain `JSON.parse` serves any text without one 16 digits long. */
const parseValue = (text: string): unknown =>
  /[:,[]-?\d{16}/.test(text) ? loadsInfo(encoder.encode(text)) : JSON.parse(text)

/** Operation `name` on `args`. Arguments that carry a caller's info go
 *  through the Python-compatible encoder, which keeps its integers and
 *  floats as they are; the rest are plain strings, flags and counts. */
async function start(name: string, args: object): Promise<Op> {
  const c = coreIfLoaded() ?? (await core())
  return new c.Op(name, 'info' in args ? pyDumps(args) : JSON.stringify(args))
}

/** Run the core's operation `name` on `args` against `env.store`, and
 *  return what it answers. `settled`, if given, is called with the
 *  answer in the same turn the operation finishes, before anything
 *  else can run. */
export async function callCore(
  name: string,
  args: object,
  env: DriveEnv,
  settled?: (value: unknown) => void,
): Promise<unknown> {
  const op = cached(await start(name, args), env.store)
  if (env.tree !== undefined) op.useTree(env.tree)
  try {
    return await drive(op, env, parseValue, settled)
  } finally {
    op.free()
  }
}

/** Run the core's operation `name`, yielding each item of the parts it
 *  emits. */
export async function* streamCore(
  name: string,
  args: object,
  env: DriveEnv,
): AsyncGenerator<unknown, void, undefined> {
  const op = cached(await start(name, args), env.store)
  try {
    const run: Run = { causes: new Map(), raised: null, waiting: false }
    try {
      let kind = op.start(leaseEnv.clock())
      while (kind !== 'done') {
        if (kind === 'emit') {
          yield* parseValue(op.requestJson()) as unknown[]
          kind = op.replyNext(leaseEnv.clock())
        } else {
          kind = await advance(op, kind, env, run)
        }
      }
    } finally {
      setWaiting(env.store, run, false)
    }
    finish(op, parseValue, run)
  } finally {
    op.free()
  }
}

/** Perform a commit's requests until it is done, and return what it
 *  committed. `settled`, if given, is called with it in the same turn
 *  the commit finishes, before anything else can run. */
export async function driveCommit(
  op: Op,
  env: DriveEnv,
  settled?: (done: Committed) => void,
): Promise<Committed> {
  if (env.tree !== undefined) op.useTree(env.tree)
  return (await drive(
    cached(op, env.store),
    env,
    JSON.parse,
    settled as ((value: unknown) => void) | undefined,
  )) as Committed
}

/** What an operation's driver keeps while it runs: the exceptions
 *  merge functions raised, by key, the first request that threw, and
 *  whether it is waiting out a sweep. */
interface Run {
  causes: Map<string, unknown>
  raised: { error: unknown } | null
  waiting: boolean
}

/** Perform `op`'s requests until it is done, and return its outcome,
 *  decoded by `parse`. The outcome is read, and given to `settled`, in
 *  the turn the last reply finishes the operation: an operation that
 *  moves a worktree's state has moved it by then, and whatever the
 *  host keeps beside that state must move with it, before another
 *  task reads either. */
async function drive(
  op: Op,
  env: DriveEnv,
  parse: (text: string) => unknown,
  settled?: (value: unknown) => void,
): Promise<unknown> {
  const run: Run = { causes: new Map(), raised: null, waiting: false }
  const done = () => {
    const value = finish(op, parse, run)
    settled?.(value)
    return value
  }
  try {
    let kind = op.start(leaseEnv.clock())
    while (kind !== 'done') {
      const next = await request(op, kind, env, run)
      kind = next(leaseEnv.clock())
    }
  } finally {
    setWaiting(env.store, run, false)
  }
  return done()
}

/** Perform one request, answer it, and return the kind of the next. A
 *  request that throws is answered as failed. */
async function advance(op: Op, kind: string, env: DriveEnv, run: Run): Promise<string> {
  return (await request(op, kind, env, run))(leaseEnv.clock())
}

/** Perform one request; the reply, to send with the clock. A request
 *  that throws is answered as failed. */
async function request(
  op: Op,
  kind: string,
  env: DriveEnv,
  run: Run,
): Promise<(wall: number) => string> {
  setWaiting(env.store, run, kind === 'wait' || (run.waiting && stillWaiting(op, kind)))
  try {
    return await perform(op, kind, env, run.causes)
  } catch (e) {
    run.raised ??= { error: e }
    return (wall) => op.replyFailed(wall)
  }
}

/** A finished operation's answer, decoded by `parse`, or its error. */
function finish(op: Op, parse: (text: string) => unknown, run: Run): unknown {
  const outcome = parse(op.outcome()) as { ok?: unknown; error?: Failure; notes: Note[] }
  for (const note of outcome.notes) warn(note)
  if (outcome.error === undefined) return outcome.ok
  if (run.raised !== null) throw run.raised.error
  throw toError(outcome.error, run.causes)
}

/** Perform one request; the reply, to send with the clock. */
async function perform(
  op: Op,
  kind: string,
  env: DriveEnv,
  causes: Map<string, unknown>,
): Promise<(wall: number) => string> {
  const store = env.store
  const held = env.held ?? new Map<string, Uint8Array>()
  switch (kind) {
    case 'get': {
      const found = await store.getMany(JSON.parse(op.requestJson()) as string[])
      const [data, lengths] = pack(found.values())
      const keys = JSON.stringify([...found.keys()])
      return (wall) => op.replyValues(wall, keys, data, lengths)
    }
    case 'items': {
      const found = new Map<string, Uint8Array>()
      for await (const [k, v] of store.items(JSON.parse(op.requestJson()) as string))
        found.set(k, v)
      const [data, lengths] = pack(found.values())
      const keys = JSON.stringify([...found.keys()])
      return (wall) => op.replyValues(wall, keys, data, lengths)
    }
    case 'scan': {
      const keys: string[] = []
      for await (const key of store.keys(JSON.parse(op.requestJson()) as string)) keys.push(key)
      const text = JSON.stringify(keys)
      return (wall) => op.replyKeys(wall, text)
    }
    case 'cas': {
      const cas = JSON.parse(op.requestJson()) as {
        expect: Array<[string, number | null]>
        writes: Array<[string, number | null]>
        removes: string[]
      }
      const sized = [...cas.expect, ...cas.writes].flatMap(([, n]) => (n === null ? [] : [n]))
      const bytes = unpack(op.requestData(), Uint32Array.from(sized))
      let at = 0
      const take = (n: number | null) => (n === null ? null : (bytes[at++] as Uint8Array))
      const expect = new Map(cas.expect.map(([k, n]) => [k, take(n)] as const))
      const writes = new Map(
        cas.writes.map(([k, n]) => [k, take(n) ?? (held.get(k) as Uint8Array)] as const),
      )
      const landed = await store.casMany(expect, writes, cas.removes)
      return (wall) => op.replyLanded(wall, landed)
    }
    case 'wait': {
      await leaseEnv.sleep(JSON.parse(op.requestJson()) as number)
      return (wall) => op.replyWaited(wall)
    }
    case 'merge': {
      const answers = await merge(
        JSON.parse(op.requestJson()) as Array<[number, string, ...(string | null)[]]>,
        env,
        causes,
      )
      const text = JSON.stringify(answers)
      return (wall) => op.replyMerged(wall, text)
    }
    case 'check': {
      const values = JSON.parse(op.requestJson()) as Array<[string, string, number | null]>
      const made = unpack(op.requestData(), Uint32Array.from(values.flatMap(([, , n]) => n ?? [])))
      let at = 0
      const refused: string[] = []
      for (const [key, blob, n] of values) {
        const value = n === null ? (held.get(blob) as Uint8Array) : (made[at++] as Uint8Array)
        if (env.postCheck !== undefined && !env.postCheck(key, value)) refused.push(key)
      }
      const text = JSON.stringify(refused)
      return (wall) => op.replyRefused(wall, text)
    }
    case 'owner': {
      const owner = leaseEnv.owner()
      return (wall) => op.replyOwner(wall, owner)
    }
    case 'now': {
      const now = env.now()
      return (wall) => op.replyNow(wall, now)
    }
    case 'recover': {
      const branch = JSON.parse(op.requestJson()) as string
      const guess: unknown = env.recover === undefined ? null : await env.recover(store, branch)
      if (guess !== null && typeof guess !== 'string') {
        warn({ kind: 'recoverer_missed', branch, answer: String(guess) })
      }
      const commit = typeof guess === 'string' ? guess : undefined
      return (wall) => op.replyRecovered(wall, commit)
    }
    default:
      throw new Error(`the core asked for ${kind}`)
  }
}

/** The error for a key a commit holds whose value the store lacks. */
export function missingValue(key: string): MissingContentError {
  return new MissingContentError(`the value of '${key}' is missing from the store`)
}

/** Run each merge function asked for on its key's three sides. */
async function merge(
  asks: Array<[number, string, ...(string | null)[]]>,
  env: DriveEnv,
  causes: Map<string, unknown>,
): Promise<unknown[]> {
  const blobs = new Set(asks.flatMap(([, , ...sides]) => sides.filter((b) => b !== null)))
  const values = blobs.size > 0 ? await env.store.getMany([...blobs] as string[]) : new Map()
  const answers: unknown[] = []
  for (const [rule, key, ...sides] of asks) {
    const [old, ours, theirs] = sides.map((b) => {
      if (b === null) return null
      const value = values.get(b)
      if (value === undefined) throw missingValue(key)
      return value
    })
    let result: Uint8Array | MergeChoice
    try {
      const fn = env.mergeFns?.[rule] as BytesMergeFn
      result = fn(old ?? null, ours ?? null, theirs ?? null)
    } catch (e) {
      causes.set(key, e)
      answers.push(['failed', e instanceof Error ? e.message : String(e)])
      continue
    }
    if (result instanceof MergeChoice) {
      answers.push(result === MergeChoice.THEIRS ? 'theirs' : 'ours')
    } else {
      const blob = await blobKey(result)
      env.held?.set(blob, result)
      answers.push(['value', blob, result.length])
    }
  }
  return answers
}

function toError(f: Failure, causes: Map<string, unknown>): Error {
  switch (f.kind) {
    case 'branch_moved':
      return new BranchMovedError(f.branch as string, f.base as string, f.head as string, f.message)
    case 'unknown_branch':
      return new UnknownBranchError(f.branch as string)
    case 'corrupt_head':
      return new CorruptHeadError(f.branch as string)
    case 'unknown_tag':
      return new UnknownTagError(f.tag as string)
    case 'unknown_commit':
      return new UnknownCommitError(f.commit as string)
    case 'missing_content':
      return new MissingContentError(f.message)
    case 'expired':
      return new ExpiredCommitError(f.commit as string)
    case 'branch_exists':
      return new BranchExistsError(f.branch as string)
    case 'tag_exists':
      return new TagExistsError(f.tag as string)
    case 'invalid':
      return new RangeError(f.message)
    case 'gc_busy':
      return new GcBusy(f.message)
    case 'storage_version':
      return new StorageVersionError(f.message)
    case 'integrity':
      return new IntegrityError(f.message)
    case 'concurrency':
      return new ConcurrencyError(f.message)
    case 'merge_conflict': {
      const all = new Map<string, unknown>()
      for (const [key, why] of f.failures ?? []) all.set(key, causes.get(key) ?? new CantMark(why))
      return new MergeConflict(f.keys ?? [], all)
    }
    default:
      return new Error(f.message)
  }
}

function warn(note: Note): void {
  if (note.kind === 'lease_overrun') {
    console.warn(
      `kvgit: a sweep ran ${note.overrun.toFixed(1)}s past its ${note.ttl}s GC lease between renewals. Raise leaseTtl.`,
    )
    return
  }
  const at = `kvgit: branch '${note.branch}'`
  switch (note.kind) {
    case 'from_backup':
      console.warn(`${at} HEAD corrupt, recovered from prev HEAD`)
      break
    case 'from_recoverer':
      console.warn(`${at} HEAD corrupt, recovered via injected recoverer`)
      break
    case 'recoverer_missed':
      console.warn(
        `${at} recoverer returned ${JSON.stringify(note.answer)}, which is not a commit in this store; treating the branch as unrecoverable`,
      )
      break
    case 'healed':
      console.warn(`${at} corrupt HEAD replaced with recovered commit`)
      break
  }
}
