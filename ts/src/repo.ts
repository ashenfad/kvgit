/**
 * Repo: a kvgit repository over one `KVStore`, as Python kvgit 0.4
 * shapes it.
 *
 * The repository owns the store and the settings every worktree
 * shares (the codec, default merge rules, HEAD recovery, the clock);
 * none of them is written to the store. From it come worktrees (a
 * branch checked out for work), snapshots (a read-only view at one
 * commit), commit records, history, and the branch and tag
 * collections.
 */

import type { WorktreeState } from '../wasm/kvgit_wasm.js'
import { type Codec, type CodecName, bytesCodec, resolveCodec } from './codec'
import { core } from './core'
import { Engine } from './engine'
import { BranchExistsError, UnknownTagError } from './errors'
import type { CommitInfo, DiffResult, KVStore, RestoreRule } from './types'
import { DEFAULT_VALUE_CACHE_BYTES, ValueCache } from './valueCache'
import { cacheOf, cacheStore, callCore, missingValue, streamCore } from './versioned/drive'
import {
  type CorruptHeadRecoverer,
  type ExpireOptions,
  type GcOptions,
  checkStorageVersion,
  createBranchHead,
  deleteBranchHead,
  expireStore,
  gcStore,
  headOf,
  loweredRestores,
  repairHead,
} from './versioned/kv'
import { ROOT_COMMIT } from './versioned/layout'
import {
  type TagInfo,
  createTag,
  deleteTag,
  listBranches,
  listTags,
  rejectReservedBranch,
  resolveTag,
  tagInfo,
} from './versioned/refs'
import { type MergeRule, Worktree } from './worktree'

/** One commit: its parents, when it was made, what the caller said
 *  about it, and its keyset root (equal roots mean equal contents). */
export interface Commit {
  readonly hash: string
  readonly parents: readonly string[]
  /** Seconds; null if the record is missing. */
  readonly time: number | null
  readonly info: CommitInfo | null
  readonly root: string
  /** Whether its contents have expired (see `Repo.expire`). */
  readonly expired: boolean
}

/** Exactly one of a commit, a branch or a tag. */
export type Ref = { commit: string } | { branch: string } | { tag: string }

export interface RepoOptions<V> {
  /** How values become stored bytes: a codec, or the name of one
   *  (`'bytes'`, `'json'`, `'cbor'`). Default `'bytes'`: values are
   *  `Uint8Array`, stored as they are, so any reader can take them. */
  codec?: Codec<V> | CodecName
  /** Merge rules by key that every worktree inherits: a merge
   *  function over decoded values, or a `MergeChoice`. */
  mergeFns?: ReadonlyMap<string, MergeRule<V>>
  /** Merge rules by key prefix that every worktree inherits. */
  mergePrefixes?: ReadonlyMap<string, MergeRule<V>>
  /** The merge rule for keys no other rule covers. */
  defaultMerge?: MergeRule<V>
  /** Last-resort recovery for a damaged HEAD with no usable backup. */
  recoverFromCorruptHead?: CorruptHeadRecoverer
  /** The clock commits and tags are stamped with, in seconds. Default:
   *  wall time. */
  now?: () => number
  /** Memory for tree nodes and commit records read from the store, in
   *  bytes: what the store never rewrites, answered from memory (32 MB
   *  by default; 0 turns the cache off). A sweep by any writer empties
   *  it before the next commit builds. Repositories opened over one
   *  store share the first one's. */
  cacheBytes?: number
  /** Memory for the decoded values each worktree reads, held until its
   *  head moves (32 MB per worktree by default; 0 holds none). A value
   *  costing more than a quarter of it is never held; see
   *  {@link ValueCache}. */
  valueCacheBytes?: number
}

/** The default budget for a repository's content cache. */
export const DEFAULT_CACHE_BYTES = 32 * 1024 * 1024

const wallClock = (): number => Date.now() / 1000

/**
 * A kvgit repository: every branch, tag and commit in one `KVStore`.
 *
 * Open one with {@link Repo.open}, which checks the store's storage
 * version (and stamps a fresh store).
 */
export class Repo<V = Uint8Array> {
  readonly store: KVStore
  readonly codec: Codec<V>
  /** Every branch, as a live collection of name → tip commit. */
  readonly branches: Branches
  /** Every tag, as a live collection of name → commit. */
  readonly tags: Tags
  /** @internal */
  readonly mergeFns: ReadonlyMap<string, MergeRule<V>>
  /** @internal */
  readonly mergePrefixes: ReadonlyMap<string, MergeRule<V>>
  /** @internal */
  readonly defaultMerge: MergeRule<V> | undefined
  /** @internal */
  readonly recover: CorruptHeadRecoverer | undefined
  /** @internal */
  readonly now: () => number
  /** @internal */
  readonly valueCacheBytes: number

  private constructor(store: KVStore, opts: RepoOptions<V>) {
    this.store = store
    this.codec =
      opts.codec === undefined ? (bytesCodec as unknown as Codec<V>) : resolveCodec(opts.codec)
    this.mergeFns = new Map(opts.mergeFns ?? [])
    this.mergePrefixes = new Map(opts.mergePrefixes ?? [])
    this.defaultMerge = opts.defaultMerge
    this.recover = opts.recoverFromCorruptHead
    this.now = opts.now ?? wallClock
    this.valueCacheBytes = opts.valueCacheBytes ?? DEFAULT_VALUE_CACHE_BYTES
    this.branches = new Branches(this as Repo<unknown>)
    this.tags = new Tags(this as Repo<unknown>)
  }

  /**
   * Open the repository in `store`.
   *
   * @throws StorageVersionError if the store is stamped with a layout
   *   this code does not read.
   */
  static open(
    store: KVStore,
    opts?: RepoOptions<Uint8Array> & { codec?: 'bytes' | Codec<Uint8Array> },
  ): Promise<Repo<Uint8Array>>
  /** A named JSON or CBOR codec: values are `unknown` unless the caller
   *  names their type (`Repo.open<State>(store, { codec: 'cbor' })`). */
  static open<V = unknown>(
    store: KVStore,
    opts: RepoOptions<V> & { codec: 'json' | 'cbor' },
  ): Promise<Repo<V>>
  static open<V>(store: KVStore, opts: RepoOptions<V> & { codec: Codec<V> }): Promise<Repo<V>>
  static async open<V>(store: KVStore, opts: RepoOptions<V> = {}): Promise<Repo<V>> {
    const c = await core()
    await checkStorageVersion(store)
    const budget = opts.cacheBytes ?? DEFAULT_CACHE_BYTES
    if (budget < 0 || !Number.isInteger(budget)) {
      throw new RangeError(`cacheBytes must be a whole number, 0 or more; got ${budget}`)
    }
    const values = opts.valueCacheBytes ?? DEFAULT_VALUE_CACHE_BYTES
    if (values < 0 || !Number.isInteger(values)) {
      throw new RangeError(`valueCacheBytes must be a whole number, 0 or more; got ${values}`)
    }
    if (budget > 0 && cacheOf(store) === undefined) {
      cacheStore(store, new c.ContentCache(budget))
    }
    return new Repo(store, opts)
  }

  // --- Branches ---

  /**
   * Check out branch `name` for work. Opening reads the head's root
   * alone; reads walk the tree through the repository's content cache.
   * `lazy` is accepted and does nothing: every worktree reads this way.
   *
   * @throws UnknownBranchError if there is no such branch, unless
   *   `create` is set, which creates it at the empty root commit.
   * @throws CorruptHeadError if its HEAD is damaged beyond recovery.
   */
  async worktree(
    name: string,
    opts: { create?: boolean; lazy?: boolean } = {},
  ): Promise<Worktree<V>> {
    await rejectReservedBranch(name)
    if (opts.create === true && !(await this.branches.has(name))) {
      try {
        await createBranchHead(this.store, name, ROOT_COMMIT, this.now)
      } catch (e) {
        // Created by someone else in the meantime.
        if (!(e instanceof BranchExistsError)) throw e
      }
    }
    const engine = await Engine.open(this.store, name, { recover: this.recover, now: this.now })
    return new Worktree(this, engine)
  }

  /**
   * Persist a recovered HEAD for a damaged branch. Reads recover in
   * memory only; this is the call that makes a recovery durable.
   *
   * @returns The commit the branch now names, or null if nothing was
   *   recoverable.
   */
  async repairHead(name: string): Promise<string | null> {
    await rejectReservedBranch(name)
    return repairHead(this.store, name, {
      ...(this.recover !== undefined && { recoverFromCorruptHead: this.recover }),
    })
  }

  // --- Commits and history ---

  /**
   * One commit's record.
   *
   * @throws UnknownCommitError if it is not in the store.
   */
  async getCommit(commit: string): Promise<Commit> {
    return (await callCore(
      'get_commit',
      { commit },
      { store: this.store, now: this.now },
    )) as Commit
  }

  /**
   * Commits reachable from a commit, branch or tag, newest first.
   * `firstParent` follows only each commit's first parent: the line of
   * history made on the branch itself, skipping what merges brought in.
   */
  async *log(
    ref: Ref,
    opts: { limit?: number; firstParent?: boolean } = {},
  ): AsyncIterable<Commit> {
    const start = await this.resolveRef(ref)
    const args = { start, limit: opts.limit ?? null, first_parent: opts.firstParent === true }
    for await (const record of streamCore('log', args, { store: this.store, now: this.now })) {
      yield record as Commit
    }
  }

  /**
   * Keys added, removed and modified going from commit `a` to `b`, and
   * each one's stored size on both sides. A structural diff: the cost
   * follows the size of the change, not of the two keysets. A key whose
   * value is unchanged, whatever its metadata, isn't modified.
   *
   * @throws UnknownCommitError if either commit is not in the store.
   */
  async diff(a: string, b: string): Promise<DiffResult> {
    const found = (await callCore('diff', { a, b }, { store: this.store, now: this.now })) as {
      added: string[]
      removed: string[]
      modified: string[]
      sizes: Array<[string, number | null, number | null]>
    }
    return {
      added: new Set(found.added),
      removed: new Set(found.removed),
      modified: new Set(found.modified),
      sizes: new Map(found.sizes.map(([key, old, now]) => [key, [old, now] as const])),
    }
  }

  /**
   * The lowest common ancestor of two commits, or null if they share no
   * history: the base a merge of the two would use.
   *
   * With `restores`, a commit that restored an earlier one counts as
   * made on that one alone (see `RestoreRule`), so what it stepped off
   * is not shared. `Worktree.merge` takes the answer as `base`.
   *
   * @throws UnknownCommitError if either commit is not in the store.
   */
  async mergeBase(
    a: string,
    b: string,
    opts: { restores?: Iterable<RestoreRule> } = {},
  ): Promise<string | null> {
    const args = { a, b, check: true, restores: loweredRestores(opts.restores) }
    const found = await callCore('merge_base', args, { store: this.store, now: this.now })
    return (found as { base: string | null }).base
  }

  /**
   * A read-only view of the state at a commit, branch or tag, pinned to
   * the commit resolved now: a branch that moves later does not move
   * it.
   */
  async snapshot(ref: Ref): Promise<Snapshot<V>> {
    const { commit, root } = await this.resolve(ref)
    return new Snapshot(this, commit, new (await core()).WorktreeState(root))
  }

  // --- Maintenance ---

  /**
   * Reclaim what no branch, tag or in-flight commit reaches; return how
   * many commits were removed. Orphans younger than `minAge` seconds
   * (default an hour) are kept: how long abandoned work lingers, and any
   * value is safe beside writers. `deep` also scans for content no
   * commit references (crash leftovers). A sweep already running is
   * waited out, or with `wait: false` throws `GcBusy`; writers wait out
   * one piece of a sweep's removal at most.
   */
  async gc(opts: Omit<GcOptions, 'now'> = {}): Promise<number> {
    return gcStore(this.store, { ...opts, now: this.now })
  }

  /**
   * Remove what old commits held, and keep their records; return how
   * many commits expired. Sweeps orphans too, as `gc` does.
   *
   * A commit's contents stay until `olderThan` seconds after a later
   * commit replaced it, so every state a branch was in within that time
   * is there. Branch heads and the heads before them, tags, commits in
   * flight, the commits two branches or tags would merge from, what a
   * synced branch has yet to send, and the commits in `keep` stay whole
   * at any age. A caller that merges from the base `mergeBase` finds
   * with `restores` passes the same rules here, and those bases stay
   * whole too.
   *
   * An expired commit keeps its hash, parents, time, info and root, so
   * `log` and `mergeBase` read on through it, with `expired` true.
   * Opening, diffing or merging it throws `ExpiredCommitError`, as does
   * putting a branch or tag at it. A transfer sends it as its records.
   * This can't be undone, but a transfer that sends the commit again
   * whole fills it in.
   *
   * The first commit to expire stamps the store so that kvgit before 0.6
   * refuses to open it. Stop older kvgit using the store first: a process
   * that already has it open doesn't look again.
   */
  async expire(opts: Omit<ExpireOptions, 'now'>): Promise<number> {
    return expireStore(this.store, { ...opts, now: this.now })
  }

  // --- Internal ---

  /** @internal The commit a ref names. */
  async resolveRef(ref: Ref): Promise<string> {
    return (await this.resolve(ref)).commit
  }

  /** The commit a ref names, and its root. */
  private async resolve(ref: Ref): Promise<{ commit: string; root: string }> {
    const given = Object.keys(ref).filter((k) => (ref as Record<string, unknown>)[k] !== undefined)
    if (given.length !== 1) throw new TypeError('name exactly one of commit, branch or tag')
    const name = given[0] as string
    const args = {
      [name]: (ref as Record<string, unknown>)[name],
      recover: this.recover !== undefined,
    }
    const env = { store: this.store, recover: this.recover, now: this.now }
    return (await callCore('resolve_ref', args, env)) as { commit: string; root: string }
  }
}

/**
 * Every branch of a repository, mapped to the commit it points at. A
 * live view: each read goes to the store, so it sees branches other
 * writers create, move and delete. Tags are not branches.
 */
export class Branches {
  constructor(private readonly repo: Repo<unknown>) {}

  /**
   * The branch's tip commit.
   *
   * @throws UnknownBranchError if there is no such branch.
   * @throws CorruptHeadError if its HEAD is damaged beyond recovery.
   */
  async get(name: string): Promise<string> {
    return headOf(this.repo.store, name, this.repo.recover)
  }

  /** Whether the branch exists. Never writes; a damaged HEAD counts. */
  async has(name: string): Promise<boolean> {
    const args = { name }
    return (await callCore('branch_exists', args, {
      store: this.repo.store,
      now: this.repo.now,
    })) as boolean
  }

  /** Every branch name, sorted. */
  async list(): Promise<string[]> {
    return listBranches(this.repo.store)
  }

  /**
   * Create branch `name` at commit `at` (default: the empty root
   * commit); return the commit it points at.
   *
   * @throws BranchExistsError if the name is taken.
   * @throws UnknownCommitError if `at` is not in the store.
   */
  async create(name: string, at?: string): Promise<string> {
    const target = at ?? ROOT_COMMIT
    await createBranchHead(this.repo.store, name, target, this.repo.now)
    return target
  }

  /**
   * Delete a branch. Its commits become collectable at the next `gc`;
   * worktrees still holding it read from their heads and throw
   * `UnknownBranchError` on commit.
   *
   * With `expected`, the branch goes only while it is at that commit,
   * and otherwise nothing is removed and the call throws
   * `BranchMovedError`: a caller can remove a branch it made without
   * removing a commit someone else has put on it since.
   *
   * @throws UnknownBranchError if there is no such branch.
   * @throws BranchMovedError if `expected` is given and the branch is at
   *   another commit.
   * @throws ConcurrencyError if the branch changed while being deleted.
   */
  async delete(name: string, options: { expected?: string } = {}): Promise<void> {
    await deleteBranchHead(this.repo.store, name, options.expected)
  }
}

/**
 * Every tag of a repository, mapped to the commit it names. A live
 * view, like {@link Branches}. A tag never moves: creating one over a
 * taken name throws, and pointing a name elsewhere is `delete` then
 * `create`. A tag keeps its commit, and everything it descends from,
 * alive.
 */
export class Tags {
  constructor(private readonly repo: Repo<unknown>) {}

  /**
   * The commit a tag names, which may be dangling ({@link info} says).
   *
   * @throws UnknownTagError if there is no such tag.
   */
  async get(name: string): Promise<string> {
    const commit = await resolveTag(this.repo.store, name)
    if (commit === null) throw new UnknownTagError(name)
    return commit
  }

  async has(name: string): Promise<boolean> {
    return (await resolveTag(this.repo.store, name)) !== null
  }

  /** Every tag name, sorted. */
  async list(): Promise<string[]> {
    return [...(await listTags(this.repo.store)).keys()]
  }

  /** Every tag and its commit, sorted by name, read in one pass. */
  async entries(): Promise<Map<string, string>> {
    return listTags(this.repo.store)
  }

  /**
   * Name `commit` permanently.
   *
   * @throws TagExistsError if the name is taken.
   * @throws UnknownCommitError if `commit` is not in the store.
   */
  async create(name: string, commit: string, opts: { info?: CommitInfo } = {}): Promise<void> {
    await createTag(this.repo.store, name, commit, {
      ...(opts.info !== undefined && { info: opts.info }),
      now: this.repo.now,
    })
  }

  /**
   * Delete a tag. A commit it alone kept alive becomes collectable.
   *
   * @throws UnknownTagError if there is no such tag.
   */
  async delete(name: string): Promise<void> {
    await deleteTag(this.repo.store, name)
  }

  /**
   * A tag's commit, creation time, info, and whether its commit is
   * missing from the store.
   *
   * @throws UnknownTagError if there is no such tag.
   */
  async info(name: string): Promise<TagInfo> {
    const found = await tagInfo(this.repo.store, name)
    if (found === null) throw new UnknownTagError(name)
    return found
  }
}

/**
 * The state of the repository at one commit, read-only, as decoded
 * values. {@link raw} is the same state as stored bytes.
 *
 * Reads look keys up in the tree a batch at a time, so reading a few
 * keys stays cheap however many the commit holds; the first listing
 * builds a key index the later ones read.
 */
export class Snapshot<V = Uint8Array> {
  readonly commit: string
  readonly raw: RawSnapshot
  readonly #repo: Repo<V>
  /** The keyset's root and its key index, held by the core. */
  readonly #state: WorktreeState

  /** @internal Made by {@link Repo.snapshot}. */
  constructor(repo: Repo<V>, commit: string, state: WorktreeState) {
    this.#repo = repo
    this.commit = commit
    this.#state = state
    this.raw = new RawSnapshot(this)
  }

  /** Run the core's operation `name` on this snapshot's state. */
  #onTree(name: string, args: object): Promise<unknown> {
    return callCore(name, args, { store: this.#repo.store, now: this.#repo.now, tree: this.#state })
  }

  /** The value of `key`, or undefined if absent. */
  async get(key: string): Promise<V | undefined> {
    const raw = (await this.rawMany([key])).get(key)
    return raw === undefined ? undefined : this.#repo.codec.decode(raw)
  }

  /** The values of the given keys that exist here. */
  async getMany(keys: Iterable<string>): Promise<Map<string, V>> {
    const out = new Map<string, V>()
    for (const [k, raw] of await this.rawMany(keys)) out.set(k, this.#repo.codec.decode(raw))
    return out
  }

  async has(key: string): Promise<boolean> {
    return (await this.#onTree('wt_contains', { key })) as boolean
  }

  /** Every key, sorted. */
  async keys(): Promise<string[]> {
    return (await this.#onTree('wt_keys', {})) as string[]
  }

  /** Keys matching any prefix, in the same order as this snapshot's keys(). */
  async keysWithPrefix(...prefixes: string[]): Promise<string[]> {
    if (prefixes.length === 0) return []
    return (await this.#onTree('wt_keys_with_prefix', { prefixes })) as string[]
  }

  async size(): Promise<number> {
    return (await this.keys()).length
  }

  /** @internal */
  async rawMany(keys: Iterable<string>): Promise<Map<string, Uint8Array>> {
    // Keys holding equal bytes share one blob, which answers for every
    // key that points at it.
    const found = (await this.#onTree('wt_lookup', { keys: [...new Set(keys)] })) as Array<
      [string, [string, number, string[]]]
    >
    const wanted = new Map<string, string[]>()
    for (const [key, [blob]] of found) {
      const at = wanted.get(blob) ?? []
      at.push(key)
      wanted.set(blob, at)
    }
    const out = new Map<string, Uint8Array>()
    if (wanted.size === 0) return out
    const values = await this.#repo.store.getMany(wanted.keys())
    for (const [blob, at] of wanted) {
      const raw = values.get(blob)
      if (raw === undefined) throw missingValue(at[0] as string)
      for (const key of at) out.set(key, raw)
    }
    return out
  }
}

/** What a {@link RawSnapshot} reads through. */
interface RawSource {
  rawMany(keys: Iterable<string>): Promise<Map<string, Uint8Array>>
  has(key: string): Promise<boolean>
  keys(): Promise<string[]>
  keysWithPrefix(...prefixes: string[]): Promise<string[]>
}

/** A snapshot's stored bytes, undecoded. */
export class RawSnapshot {
  readonly #snapshot: RawSource

  /** @internal */
  constructor(snapshot: RawSource) {
    this.#snapshot = snapshot
  }

  async get(key: string): Promise<Uint8Array | undefined> {
    return (await this.#snapshot.rawMany([key])).get(key)
  }

  async getMany(keys: Iterable<string>): Promise<Map<string, Uint8Array>> {
    return this.#snapshot.rawMany(keys)
  }

  async has(key: string): Promise<boolean> {
    return this.#snapshot.has(key)
  }

  async keys(): Promise<string[]> {
    return this.#snapshot.keys()
  }

  async keysWithPrefix(...prefixes: string[]): Promise<string[]> {
    return this.#snapshot.keysWithPrefix(...prefixes)
  }
}
