# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.7.0] - 2026-12-29

### Added
- **History with expired commits can be sent to a store that has none of it.** A commit whose contents have expired travels as its records, and is expired where it lands; a store that has it whole keeps its contents. So every device can call `expire` on its own schedule and go on syncing. A `WireCommit` gains `expired_root` for such a commit, and `base` for one measured from another commit than its first parent (`expiredRoot` and `base` in TypeScript); without either, a transfer is what it was. The first such record to land stamps the receiving store v5 (#180).
- **GitHub sync: format 3 packs,** written only for a push that needs either field: one with expired history, or a merge of work that began before the last sync. kvgit before 0.7 refuses those by name ("unsupported format 3") and goes on reading every other pack. Update every device before one of them calls `expire`.

### Fixed
- **A push that folded packs failed once older commits had expired.** `PackRemote` re-encoded the packs from the local store. It now reads back what the store let go of, so folds and `repack` go on working and the repository keeps those contents.
- **A device offline for longer than the others keep could not sync its work.** It was sent as changes from a commit they had let go of. It is now measured from one they have; a pull from an older sender takes the history again from its start.

## [0.6.1] - 2026-12-28

### Added
- **Merging again after going back.** A caller that goes back by committing an earlier commit's state again, to keep the history a `reset` would leave, still has everything merged in between counted as merged, and later merges leave it out. `merge_base(a, b, restores=…)` reads each commit a `RestoreRule` fits as made on the commit it restored, as git reads a branch after a reset. `merge(…, base=…)` merges from a commit the caller names and always writes a commit on both parents. In TypeScript, `mergeBase(a, b, { restores })` and `merge(ref, { base })`. No storage change (#178).
- `expire` takes `restores` too, and then keeps the commits branches would merge from in that reading.

## [0.6.0] - 2026-12-28

### Added
- `MissingContentError` in Python and TypeScript, for a commit that is in the store when something it held is not (#175).
- **`repo.expire(older_than=…, keep=…)` in Python and `repo.expire({ olderThan, keep })` in TypeScript.** Removes what old commits held and keeps their records, so a long-lived branch need not keep every version of everything. A commit's contents stay until `older_than` seconds after a later commit replaced it; branch heads, tags, the commits branches would merge from and those in `keep` stay whole at any age, those in `keep` even if no branch or tag reaches them. Nothing expires unless this is called (#176).
- `ExpiredCommitError`, a `MissingContentError`, for a commit whose contents have expired, and `expired` on commit records.
- **Storage: v5, for a store with expired commits.** The first commit to expire stamps it. This version reads v4 and v5; earlier ones refuse v5 when they open a store or sweep it. Stop older kvgit using a store before the first `expire`. A store where nothing has expired stays v4.

### Changed
- **A commit whose contents are gone no longer reads as empty.** A tree node missing from the store read as a tree with nothing in it, so restoring or merging such a commit could remove every key. Reads, listings, diffs, merges and commits that need a missing node or value now raise `MissingContentError`, and so do `branches.create`, `tags.create` and `reset` at such a commit. Nothing is written. A snapshot of a commit that is swept while it is open raises it too, where it used to read as empty; code that catches `UnknownCommitError` for that needs to catch both. A sweep still goes on past missing nodes.

### Fixed
- **A sweep could lose what a commit inherited from an orphan.** When a sweep took an old orphan and left a younger one made on it, and a branch was then put at the younger one, the next sweep kept only what that commit had added itself. A sweep now walks the tree of a commit whose parent is gone.
- **A commit could land on content a sweep had just taken.** A worktree at a commit no branch reached any more could commit while a sweep removed that commit, and publish a tree with parts missing. The commit now fails with `UnknownCommitError`. So does one made on a commit that was already gone, whose tree was read as empty.

## [0.5.8] - 2026-12-20

### Changed
- Python worktrees and snapshots batch chunk reads across values in `get_many` when using the `AppendBytesCodec` decoder. Existing stores need no changes (#174).
- Document the existing `sink.current_key` guarantee for chunk-aware Python encoders during a worktree commit.

## [0.5.7] - 2026-12-20

### Fixed
- Python's Postgres store flushes large chunk lookups before waiting for results. A commit with many chunks could stall when the query exceeded the socket's send buffer (#173).

## [0.5.6] - 2026-12-20

### Added
- Python's opt-in `compose(AppendBytesCodec())` lets growing byte strings share completed chunks across commits. It can read existing pickles. Every reader of a chunked value needs the codec.

### Changed
- Python's `Postgres` store prefers LZ4 compression for new tables when the server supports it. Existing tables keep their settings. Pass `compression="default"` to follow the server default, or select `"lz4"` or `"pglz"` explicitly.
- Python's `Disk` and `Postgres` stores reuse immutable chunks already present when committing chunked values. PostgreSQL sends only missing chunk bodies to the server. Existing tables, codecs and custom backends need no changes.

## [0.5.5] - 2026-12-20

### Added
- Worktrees, snapshots and namespaced views support `keys_with_prefix(*prefixes)` in Python and `keysWithPrefix(...prefixes)` in TypeScript. Worktrees and snapshots reuse their in-memory key set for repeated queries without writing any new records. TypeScript's `Namespaced.keys()` and `descendantKeys()` use prefix ranges when available.

## [0.5.4] - 2026-12-19

### Changed
- **Python's Postgres store transfers values in binary on reads and batch writes.** This avoids hex encoding large values in transit. Existing stores need no migration.

## [0.5.3] - 2026-12-08

### Added
- **Storage: every commit stores an added list.** `__added__<commit>` names the tree nodes, blobs and chunks a commit added, transferred commits included; no version change, and commits without one are walked.
- **`gc` takes `piece_keys` (Python) and `pieceKeys` (TypeScript).** Fixes how many keys each piece of a sweep's removal takes; by default a piece takes about a tenth of a second.

### Changed
- **Sweeps mark from added lists.** A routine sweep reads history and lists in a few range reads and walks only the trees of commits without a list.
- **Sweeps give older commits lists.** Each sweep spends up to about half a second writing lists for live commits older kvgit wrote, so an existing store catches up over a few sweeps.
- **Sweeps mark without the GC lease.** Removal runs in pieces, each under the lease and given up between them, so writers wait out one piece at most; a sweep with nothing to remove never takes it.

## [0.5.2] - 2026-12-04

### Fixed
- **Closing a `Disk` no longer crashes a thread reading through it.** `Disk.close()` waits for any call another thread is running before it closes that thread's connection, where closing one mid-statement could kill the process with a segmentation fault (#162).

## [0.5.1] - 2026-11-30

### Added
- **A diff gives each changed key's stored sizes.** `DiffResult.sizes`, in both packages, maps every key a diff reports to its size in bytes at each commit, from the entries the diff already reads, so a caller can weigh a change before reading any value.
- **A branch delete can name the commit it expects.** `branches.delete(name, expected=commit)` (Python) and `branches.delete(name, { expected })` (TypeScript) remove the branch only while it is at that commit, and otherwise raise `BranchMovedError` with nothing removed.

## [0.5.0] - 2026-11-29

### Added
- **Both packages run on one Rust core.** Commits, merges, sweeps, history and sync run in `crates/core`, under a native extension in Python and WebAssembly in TypeScript; a store either package writes, the other reads, and their commits hash the same.
- **Python ships platform wheels.** `abi3` wheels for CPython 3.10 and later on Linux (glibc and musl), macOS and Windows; building the sdist needs a Rust toolchain.
- **The TypeScript package carries the core.** The wasm is inlined in the package and `Repo.open` loads it, under Node and in bundlers and workers alike.
- **TypeScript's worktree values are bounded in bytes.** `valueCacheBytes` (32 MB per worktree by default, `0` holds none) bounds the decoded values each worktree remembers, least recently used first out, as Python's `value_cache_bytes` does; `wt.cache` is the `ValueCache`.
- **Python resolves values it names.** `Repo.resolve(base, ours, theirs)` runs a branch merge's three-way resolve over caller-supplied values, and `Repo.merge_rule(key)` says which rule governs a key; `EMPTY_ROOT` is the root of an empty keyset.
- **Python's `Repo` takes `now`.** The clock commit and tag times are read from and a sweep's `min_age` is measured by, as TypeScript's `now` is.
- **TypeScript repositories cache what the store never rewrites.** Tree nodes and commit records are answered from a cache of `cacheBytes` (32 MB by default, 0 turns it off), as Python's are, and any writer's sweep empties it before the next commit builds.
- **TypeScript gains the commit-scan recoverer.** `recoverByCommitScan`, passed as `recoverFromCorruptHead`, guesses a damaged branch's head as Python's `recover_by_commit_scan` does, from the same code.
- **`IntegrityError`, in both packages.** A transferred commit whose hash or parent generations don't match what it carries, or whose parent never came, is refused with it before anything of it is written; TypeScript's `applyWire` threw a plain `Error`.
- **TypeScript's GitHub client names a request too large to send.** A 413, a 499, or a large GraphQL request that fails when GitHub stops waiting for its body (about 5 s; a browser sees a network error) throws `GithubError` of the new kind `too-large`, unretried.
- **TypeScript's GitHub push lands any size, as one commit.** A push past `inlineBytes` (1 MiB) uploads its packs as git blobs in parts of `partBytes` (4 MiB) and moves the branch with `updateRefs`; one GitHub drops inline goes that way too, and a push that stopped partway resumes without sending again what GitHub holds.
- **TypeScript's GitHub client waits out rate limits as GitHub asks.** It waits the whole `Retry-After`, else until the quota resets, else a minute for a secondary limit, where it capped waits at 60 s and retried a secondary limit after a second; a wait over a minute fails as `rate-limit` with the new `GithubError.retryAfterMs`.
- **TypeScript's GitHub client creates blobs, and knows REST's minute.** `createBlob` stores bytes as a git blob and checks the SHA GitHub gives it; a large REST write answered 401 or failing a minute in is `too-large`, since GitHub answers a body still arriving then as a bad token.
- **The fake GitHub takes git objects over REST.** `FakeGithub` answers `git/blobs`, `git/trees` and `git/commits` writes and `object(oid:)` lookups, and `uplinkBytesPerSecond` simulates a slow link, with GitHub's body deadlines on the fake's clock.
- **TypeScript's GitHub sync sends a large value once per repo.** In a push over REST, values of `valueBlobBytes` (1 MiB) or more go up as blobs of their own under `kvgit/values/<sha256>`, skipped when the repo already holds them from any session, and a pull reads one only when the local store lacks it.
- **A forked TypeScript GitHub session reuses its parent's packs.** Its first push lists the packs another session already holds for its history, builds its tree on that session's, and uploads only the commits after the fork point; a fork of a fork reuses whichever covers the most.
- **The GitHub sync format has a specification.** `docs/github-sync.md` defines format 2 for another implementation to follow, with a golden fixture (`ts/tests/fixtures/github-format-2.json`) of a manifest, its pack, a value kept outside it and the state they decode to.
- **TypeScript says when a sweep holds writes up.** `watchGcWaits(store, listener)` calls `listener(true)` when an operation on the store starts waiting out another's sweep and `listener(false)` when none is waiting any more, so an app can show why a write is slow.
- **Python syncs, internally.** `kvgit._sync` pushes, pulls and syncs branches with a remote as TypeScript does, from the same core, with a reference `MemoryRemote`; it isn't public API yet.

### Changed
- **A sweep renews its GC lease, and the lease lasts a minute.** `lease_ttl` defaults to 60 seconds where it was 600, so a sweep that dies holding the lease holds writers up for at most a minute; a running sweep renews it before it lapses, so a long sweep needs no longer TTL.
- **A sweep that stalls past its lease removes nothing.** A writer that finds a lease lapsed but never released releases it before writing, and the sweep's removals expect the record it last wrote, so a stalled sweep raises `GcBusy` where it removed content decided before writes it never saw.
- **The TypeScript package takes kvgit's version.** `@agex-ts/kvgit` releases with the Python package under one version number, from 0.2.1 to 0.5.0.
- **Breaking (TypeScript): the engine layer leaves the exports.** `VersionedKV`, `VersionedBase`, `Staged`, `jsonEncoder`/`jsonDecoder`, `Hamt`, `Keyset`, `NodeCache`, `encodeEntry`/`decodeEntry`, `resolveMerge`, `pickMergePolicy`, `diffKeysets` and `walkHistory` go with their types; so do `Repo.nodeCache` and `Worktree.nodeCache`, and `lazy` takes only a boolean.
- **Breaking (TypeScript): `Namespaced` wraps a worktree.** Its `delete`, `keys` and `descendantKeys` are async (`Promise<boolean>`, `Promise<string[]>`), as a `Worktree`'s are.
- **Breaking (Python): the disk backend is one SQLite table.** `Disk` keeps `kvgit.sqlite3` in its directory and needs only the standard library, so `kvgit[disk]` installs nothing more; a directory in the diskcache layout it kept before raises `StorageVersionError` until `Disk.import_diskcache` copies it, unpickling nothing.
- **Breaking (Python): `Disk` takes no `size_limit`.** A cap evicted whatever diskcache chose, live commits included.
- **Python's disk backend reads by key range.** `keys(prefix)` reads the index under the prefix where it read every key in the store, so a sweep of 100,000 files takes 0.6 s where it took 40, and commits take half the time.
- **Breaking (Python): the IndexedDB backend is gone.** `kvgit.kv.indexeddb`, `kvgit.open("indexeddb")` and its `db_name` go, with the Pyodide guide; browsers use the TypeScript package.
- **Breaking (Python): `kvgit.versioned` and `kvgit.hamt` are gone.** `VersionedKV`, `VersionedBase`, `Keyset`, `Hamt`, `resolve_merge` and `pick_merge_policy` leave with them; `Repo` and `Worktree` are the API, and `MergeChoice`, `MergeResult`, `DiffResult`, `TagInfo` and `MergePolicy` are imported from `kvgit`.
- **Breaking (Python): stores stamped v2 or v3 are refused.** Opening or sweeping one raises `StorageVersionError`, as TypeScript did; the objects an older kvgit wrote still read once a store's stamp is v4.
- **A worktree opens without loading its keyset.** Opening reads the head's root alone, reads walk the tree through the content cache, and the first listing builds a key index the later ones read. A snapshot reads the same way.
- **TypeScript's `lazy` option does nothing.** Every worktree reads on demand now, so `Worktree.lazy` is always true.
- **Breaking (TypeScript): an empty tag name throws `RangeError`.** It threw `TypeError`; every name the branch and tag calls refuse now throws `RangeError`.
- **A log reads a level of history at a time.** `log` reads every commit queued in one batch, where it read each commit's records on its own.
- **Python reads a damaged commit record without raising.** `get_commit` and `log` treat parents, a time or info that don't parse as absent, as TypeScript did.
- **Breaking (TypeScript): GitHub sync writes format 2.** Manifests list each pack's parts, and packs may reference values kept outside them; format 1 still reads, but an older client leaves a branch written in format 2 alone.
- **TypeScript's GitHub packs hold 8 MiB of values by default.** `PackRemote`'s `maxPackBytes` was 16 MiB; a push's packs land in one commit, where each was its own, and a fold rides a push only within what the push's packs leave of it.
- **A lost response doesn't fail a TypeScript GitHub push.** After an error that leaves it unclear, the branch's manifest decides: a push whose head is there landed. Archive, restore and delete re-read their refs the same way.
- **TypeScript's `diff` ignores a change of metadata alone.** A key whose blob is unchanged isn't reported as modified, as in Python.
- **The commit scan breaks ties by hash.** Of two unclaimed tips made at the same time, it recovers to the smaller hash, where Python picked either.
- **Breaking (TypeScript): the text merge needs the core loaded.** `text`, `textMergeResult` and the functions `makeTextMerge` builds run the core's merge, which `Repo.open` loads; code that merges text before opening any repository awaits the new `loadCore()` first.
- **Breaking (Python): commit info keys must be strings.** Other keys raise `TypeError`, since `json.dumps` writes them as strings and they wouldn't read back as the keys the commit hash covers.
- **Breaking (TypeScript): `ancestryDelta` throws `UnknownCommitError` for a commit it can't send.** It threw a plain `Error`; the search now runs in the core.
- **Breaking (TypeScript): `publishHead` refuses what a branch can't be.** A head that isn't in the store throws `UnknownCommitError`, and a name the branch calls refuse throws `RangeError`.
- **Breaking (TypeScript): pull and push decide in the core.** `pushBranch` on a branch that isn't there throws `UnknownBranchError`, and a pull whose fetch brings nothing throws `IntegrityError`; both threw a plain `Error`.

## [0.4.3] - 2026-10-16

### Added
- **`commit(on_moved="raise")` refuses to merge onto a moved branch.** A commit whose branch moved since the worktree's head raises the new `BranchMovedError` (a `ConcurrencyError` carrying the `head` it found), even with nothing to commit, writes nothing and keeps the pending changes; the default, `"merge"`, is unchanged.

### Changed
- **A commit costs what it changes.** A handle updates its in-memory keyset in place instead of copying it, so a one-key commit on 100,000 keys takes 0.1 ms rather than 16.

### Fixed
- **A worktree's read cache is bounded.** It holds the committed values it reads in a least-recently-used cache of `value_cache_bytes` (32 MB by default, values over a quarter of it never held), where it used to keep every one until the next commit (#78).
- **An empty branch name is refused.** It used to create a branch under the bare head key that took commits but never appeared in `repo.branches`; every branch method now raises `ValueError` for it, as for a reserved name.
- **A stale branch or tag delete no longer removes a newer head.** `branches.delete` and `tags.delete` remove only if the head (and a tag's info record) still holds the bytes they read, and otherwise raise `ConcurrencyError` with nothing removed (#72). A branch recreated at the same commit is indistinguishable from the one read and is still deleted, as with git's `update-ref -d`.
- **An apply that changes nothing checks the live branch first.** `apply`, `cherry_pick` and `revert` reported `no_op` from a stale handle even when another writer had since undone the change; like a merge no-op, they now raise `ConcurrencyError` (or abandon) if the branch moved (#73).
- **Engine merges refuse a commit that isn't in the store.** `VersionedKV.apply_change` and `merge_heads` raise `UnknownCommitError` up front, instead of reading the commit as an empty tree and publishing a commit that removes every key.
- **An abandoned commit leaves another writer's in-flight marker alone.** Each marker is withdrawn only if it still holds the bytes this handle wrote, so a writer that produced the identical commit keeps its protection from a sweep.
- **A commit that fails partway leaves the handle as it found it.** An error after a lost race, such as a failed landing write or store read, used to leave the handle on the unpublished commit.

## [0.4.2] - 2026-09-28

### Added
- **A repository caches what its store never rewrites.** Tree nodes and commit records (parents, generations, time and info) are written once and never changed, so `Repo` now keeps them in a bounded LRU cache that its worktrees and snapshots share: `Repo(backend, cache_bytes=...)`, 32 MB by default, `0` to turn it off. `kvgit.open(cache_bytes=)` passes it through.
  - On a warm repository, a commit makes 3 round trips instead of 6 (one read, two writes), and a snapshot read makes 2 instead of 5. nontainer's `ws-git commit` on a 200-file workspace drops from 25 to 13, and `ws-git status` from 12 to 6.
  - A sweep by any process empties the cache. Every sweep rewrites the GC lease record, and every commit reads that record with HEAD, so a commit never builds on something a sweep may have removed.
  - A commit's root is never cached, because it's the store's answer to whether a commit exists: `snapshot(commit=)` of a swept commit still raises. Blobs, chunks, heads, tags and absent keys aren't cached either.
  - `repo.cache` exposes `hits`, `misses`, `clears`, `size_bytes` and `clear()`. `repo.store` is still the backend as handed in; reads and removals through it bypass the cache.

### Changed
- **A commit makes 6 round trips to the backend instead of 9.**
  - It reads the branch head, the GC lease and the base commit's root in one `get_many`. Before, the lease was a read of its own just before the landing write.
  - The check that HEAD names a commit whose root is present rides in that same read: the commit is almost always the one the handle is based on, known before HEAD is read. A HEAD that moved, or whose root is gone, is resolved the full way, recovery tiers and all.
  - The parent's root, which the new commit's tree is built from, comes from memory instead of the store. A commit's root never changes.
  - A lease record that changes between the head read and the landing (a sweep came and went) makes the landing write fail. The commit then reads the lease again and lands, as it would have before.
- **`repo.snapshot()` reads a commit's root once instead of twice.** Resolving the ref already reads the root to check that the commit exists. The snapshot now keeps it instead of fetching it again when first read. A missing commit still raises `UnknownCommitError` from `snapshot()` itself.

## [0.4.1] - 2026-09-27

### Changed

- **A snapshot reads just the keys it is asked for.** `snap[key]`,
  `snap.get()`, `snap.get_many()`, `key in snap` and the same reads on
  `snap.raw` used to load the commit's whole keyset on first use, so
  reading one key from each of many branches downloaded every one of
  their keysets. They now look the keys up in the tree, one batched read
  per tree level however many keys are asked for, and remember what they
  found; the keyset is loaded whole only when something iterates the
  snapshot or takes its `len()`. Reading one record from each of 31
  branches of 5,000 keys went from 31 MB read to 0.12 MB.

### Added

- **`Hamt.get_many(keys)` and `Keyset.get_many(keys)`**: look up many keys
  in one batched read per tree level.

## [0.4.0] - 2026-09-27

### Changed — a new public API (breaking)

kvgit's embedding API is rebuilt around three objects, named after git
where the semantics match (#41). There are no deprecated aliases; the
table below maps every removed name. Stores are unaffected: the storage
layout, the `KVStore` protocol and every backend are unchanged, and a
store written by 0.3.x opens as it is.

- **`Repo(backend, *, codec=, merge_fns=, merge_prefixes=,
  default_merge=, recover_from_corrupt_head=)`** owns the backend and
  everything store-wide: `worktree(name, create=)`, `branches`, `tags`,
  `get_commit`, `log`, `diff`, `merge_base`, `snapshot`, `gc`,
  `repair_head`. Merge rules and HEAD recovery set here apply to every
  worktree it opens.
- **`repo.branches` and `repo.tags` are collections**, shaped like
  pygit2's `repo.branches`: live `Mapping`s of name to commit
  (`list(repo.branches)`, `"x" in repo.branches`, `repo.branches["x"]`,
  `repo.branches.get("x")`), with `create(name, at=None)` /
  `delete(name)`, and `repo.tags.create(name, commit, info=)`,
  `repo.tags.delete(name)` and `repo.tags.info(name)`. A missing name
  raises `UnknownBranchError` / `UnknownTagError`, which are now also
  `KeyError`s.
- **`Worktree`** replaces `Staged`: a `MutableMapping` bound to one
  branch for its whole life, with `head`, `status()`, `commit`,
  `merge(commit=|branch=|tag=)`, `cherry_pick`, `revert`, `apply`,
  `discard`, `reset(commit)` and `refresh`.
- **`Snapshot`**: a read-only `Mapping` pinned to one commit, from
  `repo.snapshot(commit=|branch=|tag=)`. `snapshot.raw` reads the stored
  bytes, whatever the codec.
- **`Commit`** records (`hash`, `parents`, `time`, `info`, `root`) from
  `get_commit` and `log`.
- **Codecs are named**: `codec="pickle"` (default), `"scientific"`,
  `"bytes"` (values are bytes, never decoded), or an `(encoder, decoder)`
  pair. The docs now spell out that unpickling a store others can write
  runs their code, and recommend `"bytes"` for such stores.
- **`cherry_pick`, `revert` and `apply(base, target)`** replay one change
  as an ordinary single-parent commit (`MergeResult.strategy == "apply"`).
- **Typed errors under `KvgitError`**: `UnknownCommitError`,
  `UnknownTagError`, `BranchExistsError`, `TagExistsError`,
  `CorruptHeadError` and `StorageVersionError` join `ConcurrencyError`,
  `MergeConflict`, `UnknownBranchError` and `GcBusy`. None subclasses
  `ValueError` any more; `ValueError` is left for invalid arguments.
- **`MergeResult.auto_merged_keys` and `carried_keys` mean what they say.**
  `auto_merged_keys` is the keys a merge rule decided — contested keys a
  merge function resolved, and keys under a registered `MergeChoice` —
  where it used to include every key only our side changed.
  `carried_keys` is the keys the other side changed that the merge took
  as they were, where it used to list nearly every key in the store.
  Both are empty for a plain commit.
- **Deleting a branch or tag no longer sweeps.** Collection is
  `repo.gc()`, run when it suits the deployment. Any branch can be
  deleted, the last one included.
- **A merged value is encoded with the repo's codec** (a merge function
  under `codec="bytes"` returns bytes, stored as they are); chunked codecs
  still store merge results as plain pickle.
- **`kvgit.store()` is now `kvgit.open()`**: `kvgit.open(kind="memory",
  *, path=, db_name=, branch="main", codec="pickle")` returns a
  `Worktree`, and always opens or creates its branch, as `shelve.open`
  creates a missing shelf. The old name returned a worktree while
  `Repo.store` is the backend, and the function shadowed its own module.
- `recover_by_commit_scan`, `CorruptHeadRecoverer` and `ROOT_COMMIT` are
  exported from `kvgit`.

| 0.3 | 0.4 |
|---|---|
| `Staged` | `Worktree` |
| `Staged.reset()` | `Worktree.discard()` |
| `reset_to(c)` | `Worktree.reset(c)` |
| `has_changes`, `is_staged(k)` | `status()` |
| `current_commit` / `base_commit` | `head` |
| `current_branch` | `branch` |
| `initial_commit` | removed (always `ROOT_COMMIT`) |
| `last_merge_result` | removed (returned by the call) |
| `create_branch`, `delete_branch`, `list_branches`, `branch_exists` on a handle | `repo.branches.create` / `.delete`, `list(repo.branches)`, `name in repo.branches` |
| `switch_branch`, `checkout(commit)`, `checkout(branch=)` | `repo.worktree(name)` or `repo.snapshot(...)` |
| `checkout(tag=)`, `peek(key, branch=, tag=)` | `repo.snapshot(tag=...)[key]` |
| `tag(name, at=, info=)` | `repo.tags.create(name, commit, info=)` |
| `tags`, `tag_info`, `delete_tag` on a handle | `dict(repo.tags)`, `repo.tags.info`, `repo.tags.delete` |
| `history(c, all_parents=)` | `Repo.log(commit=..., first_parent=)`, yielding `Commit` |
| `commit_info(c)`, `parents(c)` | `Repo.get_commit(c).info` / `.parents` |
| `diff`, `merge_base` on `.versioned` | on `Repo` |
| `merge(their_head)`, `merge_heads` | `Worktree.merge(commit=...)` / `branch=` / `tag=` |
| `clean_orphans(min_age)`, `deep_clean(...)` | `Repo.gc(min_age=, deep=)` |
| `repair_head` (method and module function) | `Repo.repair_head(name)` |
| `kvgit.delete_branches(...)`, `kvgit.delete_tags(...)` | `Repo(backend).branches.delete` / `.tags.delete`, then `gc()` |
| `kvgit.store(..., create=, encoder=, decoder=, codecs=)` | `kvgit.open(..., codec=)` |
| `Versioned` protocol, `VersionedKV`, `.versioned` | removed from the public API |

### Added

- **`merge()` fast-forwards**, as git does, when the worktree's branch has
  not moved since the fork: HEAD moves to theirs and no commit is written.
  `fast_forward=False` writes the merge commit anyway. Merging something
  the branch already contains is a `no_op` instead of an empty merge
  commit.
- **The common-ancestor search costs a few reads, not the history.**
  Each new commit stores its parents' generations
  (`__parent_gens__<commit>`), and the search visits commits highest
  generation first, one batched read per generation, stopping once the
  ancestor is found. A lost commit race over a 3,000-commit history went
  from 3,099 reads (86 ms on local Postgres) to 2 for the search; history
  written before generations falls back to the full walk.
- **A commit costs the same few round trips however many keys it writes
  or deletes.** Building a commit's keyset walked from the root to each
  written key reading one HAMT node per `get`, so a commit's reads grew
  with its keys; deleting also read every sibling of each branch it
  passed, to check for a collapse. The paths for all of a commit's keys
  are now read up front, one batched `get_many` per tree level, with the
  siblings a removal needs in the same batches. On a 5,000-file
  workspace (monkeyfs over a worktree, a key and a metadata row per
  file), a commit writing 50 files went from 205 round trips to 12, and
  one deleting 50 files from 678 to 13.
- **A merge costs what changed, not the size of the keyset.** Each side's
  changes since the common ancestor are read as a structural diff of the
  two keysets: subtrees they share are skipped by hash, and the rest is
  read one batched `get_many` per tree level. The resolver works from
  those changes and returns only what to change on our side, and entry
  metadata comes with the diffs rather than from reloading both parents.
  A lost race over 50,000 keys (one key changed on each side, local
  Postgres) went from 774 ms and 20 MB read to 16 ms and 0.03 MB.
  `Repo.diff` is the same structural diff.
- **PostgreSQL backend** (`kvgit.kv.postgres.Postgres`, `pip install
  kvgit[postgres]`). One table with a `text COLLATE "C"` key, so
  `keys(prefix)` is an index range scan. `cas_many` is one transaction
  that row-locks every expected key (`FOR UPDATE`, or a placeholder row
  for a key expected absent), so no write by any method lands between
  its check and its batch; it is pipelined into two round trips. Every
  other method is one statement on an autocommit connection, batch
  writes go in key order, and a deadlock victim is retried. CI runs the backend tests and the whole suite against
  a Postgres service.

### Changed

- **`KVStore` requires `cas_many` and `keys(prefix)`.** `cas_many(expected,
  writes, removes=())` applies a batch atomically if and only if every
  expected key holds its value (`None` = absent); `keys(prefix="")` lists
  the keys under a prefix, which an ordered backend answers without a
  full scan. `cas` is now provided by the base class on top of
  `cas_many`. `Memory`, `Disk`, `IndexedDB` and `Composite` implement
  both; a custom backend must add them. (#42)

- **Every sweep runs under the GC lease, and commits cannot land beside
  one.** Each commit batch is a `cas_many` expecting the lease record
  its writer read, and carries an `__inflight__<commit>` marker that the
  publishing write removes; sweeps mark from in-flight markers as well
  as branch heads. So:
  - **`clean_orphans` reclaims content again** — blobs, HAMT nodes and
    chunks only the orphans held, chunks included for the first time —
    and `delete_branch` gives space back without a `deep_clean`.
  - **`clean_orphans` is safe beside concurrent writers at any
    `min_age`**, including 0. `min_age=0` could previously delete a
    commit between its write batch and its HEAD advance, leaving a
    branch head over a missing commit root.
  - **`deep_clean` no longer sleeps.** Its `grace` parameter is gone,
    along with the assumption that every writer finishes within it.
    `deep_clean` now does only what `clean_orphans` cannot: scan for
    content no commit references.
  - `clean_orphans` waits for another sweep's lease rather than
    running beside it; `deep_clean` still raises `GcBusy`.
  - Writers wait while a sweep runs, mark phase included.

- **HEAD and its backup move in one write.** `__branch_head_prev__` is
  written in the same `cas_many` that moves HEAD, so it is always HEAD's
  immediate predecessor, and a crash can no longer leave one moved
  without the other. The publish also expects the lease record and the
  commits' in-flight markers, so it cannot land mid-sweep, and a writer
  whose marker lapsed errors instead of publishing a dangling head. Tag creation writes its head and `__tag_info__`
  record together; deleting a branch or tag removes its keys in one
  call.

- A commit makes fewer backend calls: 7 rather than 9 on an uncached
  store, two of them the batch and the publish.

- **Storage v4: everything below a commit is keyed by content.** A
  blob's key is the SHA-256 of its bytes (`kvgit:blob:<sha256>`), a
  keyset entry holds only what follows from those bytes (no
  `created_at`), and the commit hash is computed last, over the
  parents, keyset root, time and info. Equal bytes are stored once
  across keys, commits and branches; merge sides agree about a key
  exactly when they point at the same blob; and one commit hash names
  one root, so every `__commit_*__<hash>` key is written once and never
  rewritten. (#40)
  - **Existing stores read in place.** Nothing already stored is
    rewritten: every commit hash, branch head and tag stays valid, and
    one keyset may hold blobs of both kinds. Opening a store never
    changes its stamp; the first commit this code writes stamps v4.
  - **Older kvgit is locked out of a v4 store**, deliberately — its
    sweep deletes by rules that are wrong for content it did not write.
    kvgit 0.3.9 refuses every open and sweep of a v4 store and leaves it
    byte-identical.
  - The initial empty commit keeps its old fixed hash (`ROOT_COMMIT`),
    so branches minted before and after v4 still share an ancestor.
  - `MetaEntry.created_at` is `None` on entries written by v4.
  - `content_hash` is replaced by `commit_hash(parents, root, time,
    info)` and `blob_key(value)`.

## [0.3.9] - 2026-09-16

### Added

- **Public `merge_base(a, b)`.** Lowest common ancestor of two commits,
  or `None` if unrelated — exactly the base a merge of the two would
  use, so callers can preview a merge's base without merging. (#44)

- **Strict text merges and a conflict flag.** `make_text_merge(...,
  strict=True)` raises `CantMark` instead of writing conflict markers,
  for branches where a true conflict must abort the commit rather than
  land hunks; `text_merge_result()` returns `(merged_bytes, conflicted)`
  for callers that want the flag without catching. (#38)

- **Commits retry a lost fast-forward race through the merge path.** A
  HEAD move inside the fast-forward CAS window re-reads HEAD and merges
  instead of raising `ConcurrencyError`, in both `raise` and `abandon`
  modes — a lost race is never mistaken for a conflict, and the caller
  never has to refresh (and drop staged work) to replay a mergeable
  commit. A true conflict still raises/abandons, and a second lost race
  still raises. (#39)

- **Open branches without minting.** `VersionedKV(store, branch=name,
  create=False)` raises `UnknownBranchError` (a `ValueError`) instead of
  creating the branch, and lists nothing — reads after a delete no
  longer resurrect the branch and block a later create. (#43)

### Fixed

- **True lowest common ancestor.** `_find_lca` was an alternating
  bidirectional BFS returning the first frontier intersection, which is
  not lowest in merge-heavy DAGs (merging the root into each branch
  demoted the base from X back to R) and was argument-order dependent on
  criss-crosses. Ancestor-set intersection with non-minimal candidates
  dropped, computed in one bottom-up pass; ties resolve to the smallest
  hash, documented on `merge_base`. (#47)

- **Retry keeps its first attempt as our side.** Rebuilding the commit
  after a lost CAS hashed identically but wrote different HAMT nodes,
  stranding the first attempt's nodes where the sweep cannot find them;
  the retry now merges from the already-built commit.

- **Non-LF line endings survive clean merges; labels reject all line
  breaks.** `_terminate` treats every `str.splitlines` boundary as
  terminated instead of rewriting lone-CR endings to CRLF, and conflict
  labels may not contain any of them — one consistent notion of line
  break across split, terminate, and label validation.

- **Retry restores pre-commit state when HEAD can't be re-read.** A
  retry whose HEAD re-read returns `None` (branch deleted mid-race) or
  rejects now restores the snapshot, so the failed commit leaves the
  handle exactly as it found it.

## [0.3.8] - 2026-09-07

### Added

- **Merge policy by key prefix.** `set_merge_prefix(prefix, policy)` (on
  `Staged` and `VersionedKV`) registers one policy for every key under a
  prefix, for keys whose names are not known when it is set — `"runs/"`
  covering `runs/<id>`. A key takes the most specific registration that
  applies: its exact key, else the longest registered prefix it starts
  with, else `default_merge`, else a contested key is a conflict as
  before. `commit()`, `merge()` and `merge_heads()` take a matching
  `merge_prefixes=` argument for one call, layered over the
  instance-level registrations the same way `merge_fns=` already is.

- **A registration may be a `MergeChoice` instead of a function, giving
  one side a whole namespace.** `set_merge_prefix("__agno__/",
  MergeChoice.OURS)` — also accepted by `set_merge_fn`, `merge_fns=`,
  `merge_prefixes=` and `default_merge=` — is a standing policy rather
  than a conflict resolver, and that is the difference that matters: a
  merge function is consulted only where both sides changed a key, so it
  can never stop a key the other branch merely *added* from arriving. A
  registered choice governs every key either side changed under it, so
  `OURS` drops their added key, keeps a key they removed, ignores their
  modification, and leaves a key we removed removed; `THEIRS` is the
  mirror image. Nothing is read or decoded for those keys, and they
  count as auto-merged. Merge functions keep their contested-only reach
  exactly as before.

- **`text_merge()`: the marker text merge at the value level.** `Staged`
  decodes both sides before calling a merge function, so
  `kvgit.merges.text` — which reads its arguments as bytes — fits only
  keys whose stored values are already `bytes`; registered on a key
  holding `str` it raised, and the key was filed as a conflict.
  `kvgit.text_merge(*, ours_label=, theirs_label=)` is the factory to
  register there instead: it encodes `str` sides as UTF-8, marker-merges,
  and hands back `str` when any side was `str`, leaving a `bytes` key to
  merge as bytes. `CantMark` propagates as before, so unmarkable values
  still file as ordinary conflicts. `kvgit.merges.text` is unchanged.

- **`ours` / `theirs`: pick-a-side merge functions that keep the stored
  value.** `kvgit.merges.ours` and `kvgit.merges.theirs` resolve a
  contested key to one side's committed value. They answer with a
  `MergeChoice` rather than bytes, so the merge carries that side's
  existing blob pointer instead of writing a new copy of a value the
  store already holds; if the chosen side removed the key, the merge
  removes it. Merge functions written by hand may return
  `MergeChoice.OURS` / `MergeChoice.THEIRS` too, at the bytes level or
  from a `Staged` merge function over decoded values. A key resolved
  this way produces no new value, so `post_check` does not run for it.

- **A GC lease, so `deep_clean` no longer needs a promise the caller cannot keep.** `deep_clean` used to ask for a quiescent store — no other process or thread writing, for the whole call — which is a condition a caller can intend but not verify. It now establishes that condition itself. The sweep takes a lease in the reserved key `__gc_lease__` (`{"owner": <opaque id>, "expires": <unix time>}`) by CAS, sleeps `grace` seconds so write batches already in flight can land, marks and sweeps, and releases the lease in a `finally`. Every write path — `commit`, a merge commit, `tag` — reads the lease immediately before its write batch and waits while a live one is held, at the cost of one `get` when no sweep is running, which is the common case.

  New keyword arguments: `deep_clean(store, min_age=3600, *, grace=5.0, lease_ttl=600.0)`, and the same on `VersionedKV.deep_clean`. Both have defaults, so existing calls are unchanged apart from the five-second pause.

  **Waiting covers every write that a sweep can invalidate**, not just the commit batch: the commit and merge-commit `set_many`s, `tag`, and every branch-head write — the HEAD advance behind `commit`, `create_branch`, `reset_to`, and the corrupt-HEAD repair. The head writes wait *before* checking their target commit exists, so the check and the write see the same store; `create_branch(at=...)`, `reset_to` and `tag` on a commit a concurrent sweep collects now report it gone instead of installing a head that names nothing.

  **A commit is also protected between its write batch and the CAS that publishes it.** Those are two steps, and in between the commit is fully written and completely unreachable — indistinguishable from garbage, and at `min_age=0` fair game. The sweep therefore keeps every unreachable commit stamped at or after `lease acquisition - grace`, marking its payload and leaving its metadata, whatever `min_age` says. The two guards answer different questions: `min_age` is the caller's policy on how long abandoned work lingers, this bound is the lease's own correctness rule.

  **The one assumption the guarantee rests on:** a writer's whole window, from reading the lease to the CAS that advances HEAD, is shorter than `grace`. A writer slower than that can still lose its nodes and chunks. Five seconds covers an in-memory or local-disk store with room to spare; raise it for a slow or remote backend. `lease_ttl` bounds what a crashed holder costs — writers wait out a lease's remaining term and no longer — and a sweep that outlives its own lease is not extended silently: it finishes and logs a warning at `kvgit.orphans` naming the overrun.

  A writer that does not read the lease is still exposed, which is the same hazard in its original shape: an older kvgit, or a process editing the backend directly, commits mid-sweep and the namespace scan takes its nodes. Every process touching a store you deep-clean needs a version that honours the lease.
- **`kvgit.GcBusy`**, raised by `deep_clean` when another deep clean holds a live lease. Nothing is swept and the holder's lease is left untouched; retry later.

### Changed

- **`clean_orphans` waits out a deep clean's lease before its own removals.** It takes no lease and needs none — everything it deletes is found by walking an orphan's own keyset, and every class it deletes is commit-scoped — but two sweeps deleting at once reclaim nothing extra and make a store under maintenance harder to reason about.
- **`deep_clean` validates the storage version before taking the lease.** A store stamped above the layout this code reads now comes out of the call with nothing written to it at all; checking after acquisition left an expired lease record behind in a store kvgit had no business writing to. `clean_orphans` keeps its own check inside the sweep.
- **Docs no longer describe `deep_clean` as requiring a quiescent store.** What it requires now is that `grace` exceeds a writer's whole check-write-publish window, and that every writer on the store honours the lease.

### Fixed

- **Docs: which built-in merge functions work at which level.** The API
  reference claimed the `kvgit.merges` functions were all usable at
  either level. That holds for `ours` and `theirs`, which never inspect
  the values they are handed, but not for `text` / `make_text_merge`,
  which read theirs as bytes. The reference and the README now say which
  is which, and their examples register `text_merge()` where the values
  are `str`.

- **A merge commit's metadata now describes the blob it kept.** Merged
  entries took our side's `MetaEntry` whenever we had one, even where
  the merge kept the other side's blob pointer, leaving `size` and the
  `chunks` list describing a blob the entry no longer pointed at. Since
  `deep_clean` traces live chunks through `MetaEntry.chunks`, a chunked
  value carried in from the other side could have its chunks reclaimed
  while still referenced. Metadata is now indexed by blob pointer, so it
  travels with the pointer that won.

- **Both sides writing the same bytes no longer conflicts.** A blob
  identifier is scoped to the commit that wrote it, so two writers
  making the identical change from the same base ended up with different
  pointers to identical content, and the merge — which compared pointers
  — filed a conflict on a key both sides agreed about. Contested keys
  now fall back to comparing the bytes themselves and merge cleanly when
  they match, as git does. The two extra blob reads happen only on the
  contested path. A key one side removed and the other modified remains
  a conflict.

- **`Composite` served a stale branch HEAD from its cache tiers.** A process reading through a `Composite` over a shared authoritative store cached `__branch_head__<branch>` in L1. After another process committed, this one took a `ConcurrencyError`, called `refresh()`, and read the same stale head straight back out of the cache — permanently, since nothing invalidated it. `get`, `get_many` and `__contains__` now read every `__`-prefixed key from the authoritative tier alone and never populate a cache with one, and a successful `cas` on such a key no longer writes it into the cache tiers either.

  The rule the class now states: **cache tiers serve only immutable, content-derived keys.** Every mutable key kvgit writes is `__`-prefixed — branch heads, their prev-HEAD backups, the storage version stamp, the GC lease — and so is commit metadata, which is immutable but small enough that reading it through costs little. `kvgit:keyset:`, `kvgit:chunk:` and `<commit>:<key>` are unaffected and remain the bulk of cached reads.

## [0.3.7] - 2026-09-04

### Added

- **Cross-branch merge.** `Staged.merge(their_head)` (and
  `VersionedKV.merge_heads`) merges any commit in the store — usually
  another branch's HEAD — into the current branch: lowest common
  ancestor, three-way resolve, two-parent merge commit guarded on your
  own head. A generic `post_check(key, merged_bytes)` predicate files
  merge-produced values as conflicted; `on_conflict="abandon"` leaves
  the branch untouched instead of raising. Merging with staged changes
  present refuses — commit or reset first. See the new "Merging" README
  section.

## [0.3.6] - 2026-09-04

### Added

- **`kvgit.merges`: text merge with conflict markers.** `text` (usable as
  `default_merge` directly) and `make_text_merge(*, ours_label=,
  theirs_label=)` (custom marker labels) resolve disjoint line changes
  cleanly and emit git-style `<<<<<<<` markers for overlapping ones.
  Anything unmarkable — non-UTF-8 bytes, NUL bytes, inputs over the 1 MiB
  cap — raises `CantMark`, which the merge machinery files as an ordinary
  conflict. Marker output is verified byte-identical to
  `git merge-file` on the agreement zone (plus a pinned, documented,
  safe-direction divergence where adjacent edits merge clean).

## [0.3.5] - 2026-09-02

### Added

- **Tags: immutable names for commits, kept alive by garbage collection.** `s.tag("v1")` names the current commit (or another, with `at=`), `s.tags()` lists them, `s.tag_info("v1")` returns a `TagInfo`, and `s.delete_tag("v1")` removes one and sweeps. Available on `Staged` and `VersionedKV`, with `checkout(tag="v1")` and `peek(key, tag="v1")` reading a tagged commit without a branch. A tag never moves — creating one over an existing name raises, so pointing a name elsewhere is `delete_tag` then `tag` — and tags live in their own namespace, unrelated to branches.

  **A tag is stored as a branch head under the reserved name `refs/tags/<name>`**, hidden from `list_branches()` and `VersionedKV.branches(store)`, and refused by the rest of the branch API (`create_branch`, `switch_branch`, `delete_branch`, `peek(branch=...)`, and the `branch=` constructor argument all raise for a reserved name). That representation *is* the safety property: every kvgit version decides reachability by walking branch heads, so a tagged commit is a root in all of them — including versions written before tags existed, and including their anchor-free `kvgit.delete_branches`, which sweeps a raw backend without consulting the storage version. A new key kind would have been invisible to that code, and no stamp added here could have taught it. The one thing an older version can do to a tag is delete it explicitly as a branch named `refs/tags/<name>`, or switch to it and commit — deliberate acts naming a path that says what it is.

  `Staged.tag()` names the last *committed* state; the staging buffer is not part of any commit and is never what gets tagged. A tag whose commit is missing from the store reports `dangling=True` and keeps nothing alive, exactly as an unresolvable branch head does.
- **`kvgit.delete_tags(names, ...)`**, the anchor-free admin counterpart of `delete_branches`: removes each tag's reserved head, that head's `__branch_head_prev__` backup and its `__tag_info__` record directly on the backend, then sweeps once. Missing names are no-ops, and a bare string is one name.
- **`TagInfo`**, exported from `kvgit` — `name`, `commit`, `time`, `info`, `dangling`.

### Changed

- **No storage version change ships with tags.** `STORAGE_VERSION` stays 3, and a store with tags still opens under kvgit versions that predate them — by design, since those versions handle tags correctly. `CHUNK_STORAGE_VERSION` names the layout a chunked write requires (3), separately from "the newest layout this code writes".
- **Every sweep now checks the storage version before marking.** `clean_orphans` and `deep_clean` refuse a store stamped above what they can read rather than sweeping a layout they do not know, and the anchor-free `kvgit.delete_branches` and `kvgit.delete_tags` check before their first removal, so such a store comes out of the call untouched instead of half-edited. This is hygiene for future layout changes; it is not what protects tags, and it cannot be — the versions it would need to hold back have already shipped.
- **The storage-version stamp is written by CAS rather than read-then-set.** Two first-time writers stamping different versions could interleave so that the lower one landed last, leaving a store whose stamp under-describes what it holds — the exact state an older reader is willing to open. The stamp is now raised by a CAS against the bytes the decision was made from, retried on a stale read, and never lowered.

## [0.3.4] - 2026-09-01

### Changed

- **Recovering a corrupt HEAD by scanning the store is no longer the default — it is opt-in.** When a branch's HEAD is unreadable *and* its `__branch_head_prev__` backup is missing or equally broken, head resolution used to scan every `__commit_root__` and return the newest tip no healthy branch claimed. That answer could be another branch's deleted data: a deleted branch's commits are unclaimed by definition until `clean_orphans` collects them, so an ordinary `delete_branch` followed by damage to an *unrelated* branch made the survivor resolve onto the deleted branch's tip — no race, no concurrency, nothing louder than a `logger.warning`. Such a branch now resolves to `None`, and opening a handle on it raises. **This affects you if** you relied on that automatic recovery: reads that used to return a plausible commit now report the branch unrecoverable. The scan is kept and exported as `recover_by_commit_scan`; pass it back in to restore the old behaviour:

  ```python
  from kvgit.versioned.kv import recover_by_commit_scan

  v = VersionedKV(store, recover_from_corrupt_head=recover_by_commit_scan)
  ```

  `repair_head(store, branch, recover_from_corrupt_head=...)` takes the same argument. A corrupt HEAD that still has a usable backup recovers exactly as before, and healthy branches are untouched. `clean_orphans` and `deep_clean` never use a recoverer, even one your handle carries — GC must not decide reachability from a guess.

### Fixed
- **A backup outliving its branch could resurrect it.** Recovery tiers exist for a HEAD that is present and unusable; `delete_branch` removes the key, so an *absent* HEAD means the branch is gone. The prev-HEAD tier did not check that, and writing the backup after the CAS (v0.3.3) opened a route to a lone backup: a writer descheduled between its CAS and its backup write, resuming after a concurrent `delete_branch`, recreated only the backup — and the deleted branch's state became readable again. This is the v0.3.1 failure class reached from a new direction. The tier is now gated on HEAD existing, the same condition the commit-scan tier below it already applied. A corrupt-but-present HEAD recovers exactly as before. Installing a branch anchor — `create_branch`, or the initial commit minted for an unclaimed name — now also drops any backup under that name, since a branch that has just been created has no previous HEAD and a stale backup would otherwise become reachable again the moment the fresh HEAD was damaged. `kvgit.store()` takes the same argument, so the opt-in is expressible from the documented entry point and not only by constructing a `VersionedKV` by hand.

## [0.3.3] - 2026-08-31

### Fixed

- **Orphan cleanup could delete a live commit's HAMT nodes and chunks.** `clean_orphans` reached its delete list through several independent `store.keys()` scans. Anything a concurrent writer committed between the commit-metadata scan and the later node/chunk scans was invisible to the mark phase but visible to the sweep, so its keyset nodes and chunks were deleted while its `__commit_root__` survived — leaving a live branch HEAD whose keyset could not be loaded and whose data was silently gone. Affects anyone running `clean_orphans` (including implicitly via `delete_branch` or `kvgit.delete_branches`) on a store with another writer active; single-writer stores were never at risk. `clean_orphans` now finds every deletion candidate by walking the keysets of the orphan commits it is deleting, and no longer deletes chunks at all, and is safe to run against a live store.
- **Orphan-scoped collection still lost chunks a live commit needed.** Walking only orphan keysets is enough for blobs and HAMT nodes, which are keyed by commit hash, but not for chunks: `kvgit:chunk:<content_hash>` has nothing commit-derived in it, so an orphan's chunk and a chunk a brand-new commit just deduped onto are the same key. The sweep never scanned that commit, and narrowing the window cannot fix it. `clean_orphans` now deletes no chunks whatsoever, which is correct by construction. See the Changed note below for what that costs.
- **The HEAD recovery backup could name a commit that was never HEAD.** `__branch_head_prev__<branch>` was written *before* the CAS that advances HEAD, so it landed whether or not the swap succeeded. A writer that lost the race overwrote the winner's backup with its own stale value, leaving the branch's recovery target two or more commits behind HEAD; and where that value came from the corrupt-HEAD commit scan rather than from HEAD itself, the backup ended up naming a commit that had never been HEAD at all — including the surviving tip of a deleted branch, which recovery would then graft onto the branch as a lineage it never had. This is the same failure class as the v0.3.1 `delete_branch` fix, arriving by a different route. The backup is now written only after a swap succeeds, so it always names a value `__branch_head__` really held. The backup is still not guaranteed to be exactly one commit back: the swap and the backup write are two steps, so a crash — or simply being descheduled while another writer completes both of its own — lets the older writer's backup land last, and recovery then skips whatever came between. No backend offers a CAS across two keys, and losing commits is the right side of a trade whose other side is losing the branch.
- **Resolving a corrupt HEAD mutated the store from a read path.** Every read — opening a handle, `peek`, `switch_branch`, `refresh`, the mark phase of a sweep — repaired a damaged HEAD by writing the recovered commit back. Read-only consumers could not read such a store at all, and two concurrent readers could race each other into different answers. Reads now recover in memory and leave the store untouched.

### Added

- **`deep_clean(min_age=3600)`**, on `VersionedKV` and as `kvgit.versioned.kv.deep_clean(store, ...)` — the previous full-namespace sweep, now opt-in and labelled. It is now the only way to reclaim chunks at all, and the only way to reclaim keyset nodes that no commit references, and it is **not safe against concurrent writers**: run it only on a quiescent store.
- **`repair_head()`**, on `VersionedKV` and as `kvgit.versioned.kv.repair_head(store, branch="main")` — persists a recovered HEAD for a damaged branch, now that reads do not. Idempotent, a no-op on a healthy branch, and CAS-guarded so it cannot overwrite a HEAD another process fixed or advanced. Returns the commit HEAD now names, or `None` if the branch does not exist or nothing was recoverable.

### Changed

- **`clean_orphans` no longer reclaims chunks, at all.** Routine GC — including the implicit sweep in `delete_branch` and `kvgit.delete_branches` — now leaves every chunk in place, even ones a deleted orphan uniquely owned. Commits, blobs and HAMT nodes are collected exactly as before. This matters if you use chunked codecs, because chunks are where the bytes are: numpy and pandas buffers from deleted branches accumulate on disk until a maintenance pass runs. Stores that never use a chunked codec have no chunks and are unaffected. To reclaim the space, schedule `deep_clean()` during a window when nothing else is writing to the store.
- **`clean_orphans` no longer collects commit-less nodes.** HAMT nodes that no commit points at — leftovers from an interrupted write, or from a store swept by an earlier kvgit — now survive `clean_orphans` and need the same `deep_clean` pass.
- **A damaged HEAD is now healed by writers, not readers.** Since a CAS against a corrupt HEAD always fails, a branch nothing repaired would become permanently unwritable. A writer that finds HEAD unresolvable now replaces it with the recovered commit and retries its CAS once. The replacement is itself a CAS against the exact damaged bytes, so racing writers cannot both win, and a HEAD that merely *moved* — an ordinary lost race — is never touched. Net effect for most callers: a damaged branch still self-heals on the next successful commit, and only read-only consumers need `repair_head()`. Reads on a damaged store do pay the fallback each time until it is repaired — negligible for the prev-HEAD tier, O(store) for the commit-scan tier below it.
- **Lint configuration is now explicit** — `[tool.ruff.lint]` names the rules the project enforces instead of inheriting ruff's default selection (which changed shape in 0.16), and `ruff` is pinned to `>=0.16,<0.17` in the `dev` extra.

## [0.3.2] - 2026-07-20

### Added

- **`kvgit.delete_branches(names, *, kind="disk", path=None, db_name="kvgit", min_age=3600)`** — module-level admin teardown that deletes branches with no branch anchor. `VersionedKV.delete_branch` refuses to delete the branch its handle is anchored on, and a handle always carries a current branch — so when the doomed branch is the store's only branch there is nothing safe to anchor on. The new function opens the raw `KVStore` backend (no `VersionedKV`, hence no current branch), removes each name's `__branch_head__` and `__branch_head_prev__` recovery backup, then runs a single orphan sweep. Missing names are no-ops (idempotent teardown), a bare string is one name (not iterated per character), deleting every branch is legal (a fresh empty `main` mints on next open), and the disk backend handle is released via `finally`.
- **`Disk.close()`** — closes the underlying diskcache connection, so admin teardown can release the directory handle for the next opener.

### Changed

- **`clean_orphans` is now also a module-level function** — `kvgit.versioned.kv.clean_orphans(store, min_age=3600)` holds the mark-and-sweep implementation; `VersionedKV.clean_orphans` delegates to it. Lets the anchor-free admin path share one implementation. Instance behavior (default `min_age`, return value, `kvgit.orphans` logging) is unchanged.

## [0.3.1] - 2026-07-11

### Removed

- **`VersionedGP` and the GitPython backend.** The git-backed `Versioned` implementation has been deleted along with the `kind="git"` factory option, the `kvgit[git]` extra, and the `gitpython` dev dependency. The backend never gained chunked-codec support (storage v3 is KV-only) and was carrying a per-protocol-change tax on every refactor without a known user. `VersionedKV` remains the sole `Versioned` implementation.
  - Removed: `kvgit.versioned.gp` module, `VersionedGP` from the `kvgit` and `kvgit.versioned` namespaces, `kind="git"` branch in `kvgit.store()`, `tests/versioned/test_gp.py`, `tests/versioned/test_conformance.py` (now redundant with `test_kv.py`).
  - Migration: there is no in-place upgrade path. Stores written by `VersionedGP` were git repositories on disk and remain readable as plain git repositories — they are just no longer accessible through this library. If you need versioned KV semantics going forward, use `kind="disk"` (diskcache) or any other `KVStore` backend.

### Fixed

- **`delete_branch` no longer leaves the branch recoverable.** Deleting a branch removed `__branch_head__<name>` but left the `__branch_head_prev__<name>` recovery backup behind — so creating a branch with the same name later would silently "recover" the deleted branch's state through `_resolve_head`'s corrupt-HEAD fallback (deleted data rising from the grave, nondeterministically: it depended on where prev-HEAD pointed). The backup key is now removed with the HEAD, before `clean_orphans`, so commits only it referenced are collectable.

- **`Composite` no longer silently swallows tier failures.** Previously every tier operation was wrapped in a bare `except Exception: pass`, which would mask programming bugs (e.g. an `AttributeError` from a misconfigured tier) the same way it masked legitimate "tier unavailable" errors. The exception handlers now re-raise programming-bug exceptions (`TypeError`, `AttributeError`, `AssertionError`) so they surface, and log the rest at WARNING via the `kvgit.kv.composite` logger so cache degradation is visible. The "fall through to the next tier on operational failure" semantic is preserved.

## [0.3.0] - 2026-04-28

Adds an opt-in `kvgit.codecs` package for content-addressed chunk dedup of large numpy / pandas values. Storage format bumps to v3, but v2 stores remain readable by v3 code and are only stamped as v3 on the first chunked write — the on-disk layout is unchanged for plain-pickle workloads.

### Added

- **`kvgit.codecs` package** — pluggable chunked-codec layer over the existing `Staged` encoder/decoder slot. Externalizes large sub-values as content-addressed chunks (under a new `kvgit:chunk:<hash>` namespace) and emits a small token via pickle's `persistent_id`. Composes with arbitrary container nesting; equal buffers are stored exactly once across keys, commits, and branches.
  - `compose(*codecs) -> (encoder, decoder)` — public entry point.
  - `Codec` / `ChunkSink` / `ChunkReader` protocols (`kvgit.codecs.base`).
  - `NumpyCodec(min_bytes=1024)` (`kvgit.codecs.numpy`) — externalizes ndarrays; chases `.base` so view slices share the parent's chunk; passes through object-dtype and below-threshold standalone arrays.
  - `PandasCodec` (`kvgit.codecs.pandas`) — alias of `NumpyCodec`. DataFrame block buffers are reachable through pandas' pickle path, so the numpy codec catches them automatically (including `iloc` row-slice views that share blocks with their parent).
- **`MetaEntry.chunks`** — optional list of chunk-reference hashes per key. Omitted from the on-disk encoding when empty, so v2-format entries stay byte-identical and remain readable by older code.
- **`Versioned.commit(chunks=..., chunk_refs=...)`** — new keyword args carrying the per-commit chunk batch through to `_create_commit`. Backends that don't support chunks ignore them.
- **`Staged` autodetects chunked encoder/decoder** by signature (second positional parameter has no default). Default `pickle.dumps` / `pickle.loads` continue to behave as before.
- **`pyproject.toml` extras**: `numpy`, `pandas`, `scientific`.
- **`kvgit.codecs.scientific()`** — one-liner returning a pre-composed `(encoder, decoder)` pair using whichever scientific codecs are installed. Exposed as a named preset on the factory: `kvgit.store(codecs="scientific")`. The `codecs=` argument is mutually exclusive with explicit `encoder` / `decoder`.
- **75 new tests** under `tests/codecs/` covering hash determinism, the pickler glue (composition, dedup-by-identity vs by-content, codec ordering, error paths), numpy round-trips across dtypes/shapes/views, pandas DataFrame/Series including row-slice dedup, end-to-end via `Staged`, GC reachability and young-orphan protection, v2 ↔ v3 import-as-migration dedup, and the `codecs="scientific"` factory shortcut.

### Changed

- **`STORAGE_VERSION` 2 → 3.** Lazy upgrade: `_check_storage_version` accepts `{2, 3}` on open; the v3 stamp is written by `_create_commit` only when the commit includes chunks. A v3-aware reader can open a v2 store transparently; a v2-only reader still refuses v3 stores (intentional — it can't decode chunked blobs).
- **`clean_orphans` traces chunk reachability.** The mark phase accumulates `MetaEntry.chunks` from every reachable commit. Young orphan commits (younger than `min_age`) also contribute chunks to the reachable set, protecting in-flight writers. The sweep phase removes unreferenced `kvgit:chunk:*` entries alongside unreferenced HAMT nodes.

### Limitations

- **Merge results don't chunk.** When `Staged`'s wrapped merge function re-encodes a merged value, it falls back to plain `pickle.dumps`. The bytes-level merge protocol has no place to land chunks. Subsequent commits that overwrite the merged key go through the chunked path normally.
- **Decode allocates per key.** Every read materializes a fresh, writable array (one memcpy, same cost shape as plain `pickle.loads`). The codec is a storage-layer optimization — it saves disk and quota but doesn't reduce in-process RAM after read.

## [0.2.2] - 2026-04-28

### Added

- **`Hamt.walk(skip_nodes=...)` / `Keyset.walk(skip_nodes=...)`** — optional cumulative seen-set parameter. Subtrees whose root hash is in `skip_nodes` are not fetched, not recursed into, and not included in the returned `nodes` set; items beneath them are also omitted. Pass an accumulating set across multiple walks (e.g. across the commits of a branch's history) so structurally-shared HAMT subtrees are visited only once. Turns N walks over a shared tree from `O(N · subtree)` into `O(unique nodes)`.

### Changed

- **`clean_orphans` mark phase shares walk work across commits and branches** — the cumulative `reachable_nodes` set is now passed as `skip_nodes` to each per-commit `Keyset.walk()`. On long histories with heavy structural sharing (e.g. ~600 commits where each commit changes a few keys against a large keyset), this collapses redundant subtree traversal: the mark phase becomes proportional to unique HAMT nodes instead of `commits × subtree-size`.

### Fixed

- **`IndexedDB` open no longer hangs forever when the database is blocked by another connection.** The `_idb_open` executor now wires `onblocked` alongside `onsuccess` / `onerror`, rejecting with an actionable error message ("close other tabs holding the database open and reload, or restart the browser") instead of leaving `run_sync` suspended indefinitely. Previously a zombie connection from a closed tab could wedge `IndexedDB.__init__` until the browser was restarted.

## [0.2.1] - 2026-04-18

### Added
- **`Staged.commit(keys=...)`** — partial commits. Pass a set of keys to flush only those entries from the staging buffer; uncommitted keys remain staged for a future commit. Enables selective version control workflows.

## [0.2.0] - 2026-04-10

Per-commit keysets are now stored as a content-addressable HAMT, so
single-key commits write O(log N) new nodes instead of rewriting the
full keyset. Cold loads and orphan cleanup use batched BFS for
O(log N) round-trips on high-latency backends. **Storage format is
not backward compatible with v0.1.x** -- pre-v2 stores raise on open.

### Breaking Changes

- **Storage format v2** -- `__commit_keyset__` / `__meta__` / `__total_var_size__` replaced by `__commit_root__` + `kvgit:keyset:<hash>` HAMT nodes. New `__kvgit_version__` sentinel raises on pre-v2 stores.
- **`MetaEntry.last_touch` removed** along with `_touch()` / `_touch_counter`. Persisting touch counts would rewrite every leaf on every commit, defeating structural sharing. `MetaEntry` is now `(size, created_at)`.
- **`Disk` default `size_limit` is now unbounded.** Previously defaulted to 1 GiB, silently evicting past the cap. `None` also accepted as an explicit "no limit".
- **`Hamt.commit` / `Keyset.commit` renamed to `.persist`** -- avoids name collision with `Versioned.commit`.
- **`kvgit.encoding` helpers renamed**: `to_bytes` → `dumps`, `from_bytes` → `loads`, plus new `safe_loads`. Matches the `json` module's convention.
- **`MetaEntry` relocated** from `kvgit.encoding` to `kvgit.versioned.keyset`.

### Added

- **`kvgit.hamt.Hamt`** -- generic content-addressable HAMT over a `KVStore`. Branching factor 16, configurable `bucket_max` (default 8), canonical form preserved across insert/delete patterns.
- **`kvgit.versioned.keyset.Keyset`** -- thin kvgit-specific wrapper that decodes HAMT values into `KeysetEntry(blob, meta)`.
- **`Hamt.materialize()` / `Keyset.materialize()`** -- batched BFS returning the full map as a dict in O(log_branching N) round-trips instead of one read per node.
- **`Hamt.walk()` / `Keyset.walk()`** -- single batched BFS returning `(items, node_hashes)` for GC mark phases.
- **`KVStore` bulk methods accept `Mapping` / `Iterable` forms** (non-breaking): `set_many({"a": b"1"})`, `get_many(["a", "b"])`, `remove_many(["a", "b"])`. Existing `**kwargs` / `*args` callers continue to work.
- **`Keyset.diff()`** -- structural diff that skips identical subtrees by hash equality.
- **`tests/benchmark_storage.py`** -- storage-growth and cold-load benchmarks, including a `--latency-ms` mode that simulates network-attached backends.
- **`tests/stress_kill.py`** -- concurrent commit + branch-delete stress test.

### Changed

- **`clean_orphans` uses batched walks** -- mark phase uses `Keyset.walk()` (one BFS per commit instead of separate `items()` + `reachable_nodes()` passes); sweep phase uses `Keyset.materialize()` for orphan blob enumeration.
- **`_three_way_merge` dedupes `_load_keyset` calls** -- loads each unique commit's keyset once per merge instead of up to three times.

### Fixed

- **`clean_orphans` could corrupt live branches under concurrent writes.** `delete_branch` previously called `clean_orphans(min_age=0)`, bypassing the age guard. The sweep is now also batched into a single `remove_many` so it's atomic at the store level.
- **`kvgit.store(kind="disk")` was producing zero-byte caches.** The factory passed `size_limit=0`, which `diskcache` 5.6.3 interprets as "zero bytes allowed". Every write was evicted immediately. Adds disk-factory round-trip regression tests.
- **`VersionedGP` now raises `ImportError` instead of `NameError`** when GitPython is missing. `tests/versioned/test_gp.py` uses `pytest.importorskip("git")` so the full suite runs cleanly without GitPython installed.

### Performance

Measured against the new benchmarks (1000 keys, 1000 single-key commits for storage; 1000-key cold load and 5-branch / 20-commits-per-branch `delete_branch` for round-trips):

| Metric | v0.1.x | v0.2.0 | Speedup |
|---|---|---|---|
| Per-commit storage growth | ~195 KB | ~6.2 KB | **~30x** |
| Cold load (1 ms latency) | ~400 ms | ~10 ms | **~38x** |
| Cold load (5 ms latency) | ~1.9 s | ~40 ms | **~47x** |
| `delete_branch` (1 ms latency) | ~2 min | ~1.2 s | **~100x** |
| `delete_branch` (5 ms latency) | ~9 min | ~4.7 s | **~115x** |

Local backends (Memory, Disk) are unchanged -- the batching wins apply only where per-call latency dominates.

### Removed

- **`__commit_keyset__` / `__meta__` / `__total_var_size__`** storage keys (`__total_var_size__` was dead weight; the others are replaced by the HAMT).
- **`kvgit.encoding.meta_to_bytes` / `meta_from_bytes`**.
- **`MetaEntry.last_touch`**, **`VersionedKV._touch_counter`**, **`VersionedKV._touch()`**.

## [0.1.11] - 2026-04-08

### Fixed
- **IndexedDB binary data corruption** -- write path now uses `.slice()` to copy `to_js(bytes)` WASM memory views into standalone ArrayBuffers before storing, preventing pickle stream corruption through IndexedDB's structured clone (manifested as `UnpicklingError: invalid load key, '\x0a'`)
- **IndexedDB read path** -- removed `Uint8Array.new()` constructor from `_to_bytes`, calling `.to_py().tobytes()` directly to avoid constructor failures in some Pyodide environments

### Added
- **Binary round-trip test** -- `test_binary_roundtrip` covers all 256 byte values and realistic pickle payloads across `set`, `set_many`, and `cas`

## [0.1.9] - 2026-04-01

### Added
- **Backup HEAD** (`__branch_head_prev__`) -- each HEAD update now saves the previous HEAD, providing a one-commit-behind fallback if a write is interrupted (e.g. browser tab closed mid-commit)
- **Automatic HEAD recovery** -- all HEAD resolution goes through a three-tier fallback: current HEAD, prev HEAD, full commit scan. Corrupt HEADs are auto-repaired and logged as warnings. Covers `__init__`, `peek`, `switch_branch`, `refresh`, and `clean_orphans`

### Fixed
- **IndexedDB byte conversion** -- `_to_bytes` now handles corrupted or unexpected JS values gracefully instead of crashing
- **`latest_head` property** is now side-effect free (reads but never writes to the store); repair only happens in explicit methods

## [0.1.8] - 2026-03-18

### Fixed
- **IndexedDB byte conversion** -- replaced slow `bytes(js_proxy)` with `Uint8Array.to_py().tobytes()` for fast memcpy across the JS/WASM boundary (76MB: ~10s → ~14ms)
- **`items()` cursor** -- updated to use the same fast byte conversion

## [0.1.7] - 2026-03-12

### Added
- **`clean_orphans(min_age=3600)`** on `VersionedKV` -- mark-and-sweep cleanup of commits unreachable from any branch HEAD, safe for shared blob histories
- **Automatic orphan cleanup** -- `delete_branch()` now calls `clean_orphans(min_age=0)` after removing the branch HEAD

### Removed
- **`GCVersionedKV`** -- destructive LRU eviction class removed entirely. Use `delete_branch()` (which auto-cleans orphans) or call `clean_orphans()` directly.
- **`RebaseResult`** and **`MetaEntry`** removed from public API docs

## [0.1.6] - 2026-03-08

### Added
- **IndexedDB backend** (`kvgit.kv.indexeddb.IndexedDB`) -- browser-persistent KV store for Pyodide environments using IndexedDB and JSPI
- **`kind="indexeddb"`** option in `kvgit.store()` factory with `db_name` parameter
- **Pyodide CI job** -- IndexedDB tests run in Chrome via pytest-pyodide

## [0.1.5] - 2026-03-05

### Added
- **`Versioned` protocol** in `kvgit.protocol` -- shared interface for all versioned backends
- **`VersionedGP`** (`kvgit.versioned_gp`) -- GitPython-backed versioned store
- **`kind="git"`** option in `kvgit.store()` factory

### Changed
- **`Versioned`** (class) renamed to **`VersionedKV`** and moved to `kvgit.versioned_kv`
- **`GCVersioned`** renamed to **`GCVersionedKV`** and moved to `kvgit.gc_kv`
- **`GitVersioned`** renamed to **`VersionedGP`** and moved to `kvgit.versioned_gp`
- **`Staged`** now typed against the `Versioned` protocol, accepting any implementation
- Shared types (`MergeResult`, `DiffResult`, `BytesMergeFn`, `MetaEntry`) moved to `kvgit.protocol`

### Removed
- Old modules: `kvgit.versioned`, `kvgit.git_versioned`, `kvgit.gc`

## [0.1.4] - 2026-03-01

### Added
- **`current_branch`** property on Versioned and Staged -- returns the name of the active branch
- **`switch_branch(name)`** on Versioned and Staged -- switch to an existing branch in-place (Staged clears its staging buffer)
- **`delete_branch(name)`** on Versioned and Staged -- delete a branch by name
- **`peek(key, *, branch)`** on Versioned and Staged -- read a key from another branch's HEAD without switching
- **`create_branch(name, *, at=None)`** -- optional `at` parameter to fork from a specific commit instead of current HEAD

## [0.1.3] - 2026-02-28

### Fixed
- **ConcurrencyError state recovery**: Store state is now restored after CAS failures during commit, preventing stale in-memory state
- **Bare assert in versioned.py**: Replaced with proper ValueError guard

### Changed
- **GC docs**: Clarified that size tracking covers serialized value bytes only
- **backends.md**: Updated to reference concrete classes instead of removed protocol types
