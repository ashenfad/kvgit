# API Reference

kvgit's public API is three objects over one backend:

| Object | What it is |
|--------|------------|
| [`Repo`](#repo) | The repository: owns the `KVStore`, and everything store-wide — branches, tags, history, snapshots, garbage collection. Safe to share across threads; processes share the store, each through its own `Repo`. |
| [`Worktree`](#worktree) | One branch checked out for work: a `MutableMapping[str, Any]` whose writes stay pending until `commit()`. Belongs to one thread at a time. |
| [`Snapshot`](#snapshot) | A read-only `Mapping[str, Any]` pinned to one commit. |

```python
from kvgit import Repo
from kvgit.kv.disk import Disk

with Repo(Disk("/tmp/db")) as repo:
    wt = repo.worktree("main", create=True)
    wt["k"] = "v"
    wt.commit(info={"msg": "first"})
    repo.tags.create("v1", wt.head)
    repo.snapshot(tag="v1")["k"]  # "v"
```

Commit hashes are plain `str`s; a `Commit` record describes one. Every ref argument that names a starting point — `snapshot`, `log`, `Worktree.merge` — takes exactly one of `commit=` / `branch=` / `tag=`.

---

## `kvgit.open()`

The one-line happy path: open a store, creating it if it is new, and a worktree on one of its branches — as `shelve.open` does for a shelf.

```python
kvgit.open(
    kind="memory",       # "memory" or "disk"
    *,
    path=None,           # required for "disk"
    branch="main",
    codec="pickle",
    cache_bytes=32 * 1024 * 1024,
    value_cache_bytes=32 * 1024 * 1024,
) -> Worktree
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `kind` | `Literal["memory", "disk"]` | `"memory"` | Backend type |
| `path` | `str \| None` | `None` | Required for `"disk"` |
| `branch` | `str` | `"main"` | Branch to open; created at the empty root commit if missing |
| `codec` | see [Codecs](#codecs) | `"pickle"` | How values become stored bytes |
| `cache_bytes` | `int` | 32 MB | See [The cache](#the-cache) |
| `value_cache_bytes` | `int` | 32 MB | See [The read cache](#the-read-cache) |

The returned worktree's `repo` is the repository; close it with `wt.repo.close()`. For any other backend, or repo-wide options, construct a [`Repo`](#repo).

`kvgit.open()` creates a missing branch; `repo.worktree(name)` does not, unless asked with `create=True`. Opening is where creating by default belongs, and a repository's API stays strict.

```python
wt = kvgit.open()                                    # in-memory
wt = kvgit.open("disk", path="/tmp/db")              # opens or creates branch "main"
wt = kvgit.open("disk", path="/tmp/db", branch="dev", codec="bytes")
```

---

## Repo

```python
from kvgit import Repo

repo = Repo(
    backend,                          # any KVStore
    *,
    codec="pickle",
    merge_fns=None,
    merge_prefixes=None,
    default_merge=None,
    recover_from_corrupt_head=None,
    cache_bytes=32 * 1024 * 1024,
    value_cache_bytes=32 * 1024 * 1024,
    now=None,
)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `backend` | `KVStore` | (required) | `Memory()`, `Disk(path)`, `Postgres(dsn)`, a `Composite`, or your own |
| `codec` | `str \| (encoder, decoder)` | `"pickle"` | See [Codecs](#codecs) |
| `merge_fns` | `dict[str, MergeFn \| MergeChoice] \| None` | `None` | Merge rules by key, for every worktree this repo opens |
| `merge_prefixes` | `dict[str, MergeFn \| MergeChoice] \| None` | `None` | Merge rules by key prefix, likewise |
| `default_merge` | `MergeFn \| MergeChoice \| None` | `None` | The rule for keys no other rule covers |
| `recover_from_corrupt_head` | `CorruptHeadRecoverer \| None` | `None` | Last-resort HEAD recovery; see [HEAD Recovery](#head-recovery) |
| `cache_bytes` | `int` | 32 MB | Memory for what the store never rewrites; `0` turns it off. See [The cache](#the-cache) |
| `value_cache_bytes` | `int` | 32 MB | Memory for the values each worktree reads; `0` holds none. See [The read cache](#the-read-cache) |
| `now` | `Callable[[], float] \| None` | `None` (`time.time`) | The clock commit and tag times are read from and a sweep's `min_age` is measured by, in seconds. GC leases always expire by the wall clock. |

None of these settings is written to the store: they belong to the process that opens it. Opening reads the store's version stamp once and raises [`StorageVersionError`](#errors) for a layout this code does not read. It stamps a fresh store, and writes nothing else.

A `Repo` is a context manager; `close()` closes the backend.

### Branches — `repo.branches`

`repo.branches` is every branch, as a `Mapping[str, str]` of name to the commit it points at, shaped like pygit2's `repo.branches`. It is a live view: each read goes to the store, so it sees branches other processes create, move and delete.

```python
list(repo.branches)                      # ["dev", "main"]: sorted, never tags
"dev" in repo.branches                   # True; never writes
repo.branches["dev"]                     # "a1b2c3...": the tip
repo.branches.get("nope")                # None
repo.branches.create("fix", at=commit)   # or positionally: create("fix", commit)
repo.branches.delete("fix")
```

| Member | Returns | Description |
|--------|---------|-------------|
| `branches[name]` | `str` | The commit a branch points at. `UnknownBranchError` (a `KeyError`) if missing; `CorruptHeadError` if its HEAD is damaged beyond recovery — from `get()` too, since damage is not absence. |
| `name in branches`, `iter`, `len`, `get`, `keys`, `items`, `values` | | The `Mapping` protocol; iteration is by name, sorted |
| `create(name, at=None)` | `str` | Create a branch at commit `at` (default: the empty root commit); returns that commit. `BranchExistsError` if taken, `UnknownCommitError` if `at` is not in the store. |
| `delete(name, *, expected=None)` | `None` | Delete any branch, including the last one and one with open worktrees. Removes its HEAD and HEAD backup; its commits become collectable at the next [`gc()`](#garbage-collection). `UnknownBranchError` if missing; `ConcurrencyError`, with nothing removed, if the branch moved or was recreated elsewhere between the read and the removal. A branch recreated at the same commit is indistinguishable and is deleted, as with git's `update-ref -d <ref> <old-oid>`. With `expected`, the branch goes only while it is at that commit, and otherwise `BranchMovedError` is raised with nothing removed: a caller removes a branch it made without removing what someone has committed to it since. |

Moving a branch is a worktree's job: `Worktree.reset(commit)`, or a commit or merge.

| `Repo` method | Returns | Description |
|--------|---------|-------------|
| `worktree(name, *, create=False)` | `Worktree` | Check out a branch. Raises `UnknownBranchError` if missing — unless `create=True`, which creates it at the empty root commit first. `CorruptHeadError` if its HEAD is damaged beyond recovery. |
| `repair_head(name)` | `str \| None` | Persist a recovered HEAD; see [HEAD Recovery](#head-recovery). |

Branch names are any non-empty string, `/` and `%` included, except the reserved `refs/tags/` prefix. Every branch method refuses the empty name and reserved names with `ValueError`.

A worktree on a deleted branch still reads from its `head`; its next `commit()` raises `UnknownBranchError`.

### Tags — `repo.tags`

`repo.tags` is every tag, as a live `Mapping[str, str]` of name to the commit it names, with the same shape as `repo.branches`.

```python
repo.tags.create("v1", commit, info={"by": "ann"})
dict(repo.tags)                          # {"v1": "a1b2c3..."}
repo.tags["v1"]                          # "a1b2c3..."
repo.tags.info("v1")                     # TagInfo(name=..., commit=..., info={"by": "ann"}, ...)
repo.tags.delete("v1")
```

| Member | Returns | Description |
|--------|---------|-------------|
| `tags[name]` | `str` | The commit a tag names — even if that commit is no longer in the store (`info(name).dangling`). `UnknownTagError` (a `KeyError`) if missing. |
| `name in tags`, `iter`, `len`, `get`, `keys`, `items`, `values` | | The `Mapping` protocol; iteration is by name, sorted, and `items()` reads every tag in one pass |
| `create(name, commit, *, info=None)` | `None` | Name a commit permanently. `TagExistsError` if taken, `UnknownCommitError` if the commit is not in the store. `info` must be a JSON-serializable dict with `str` keys (others raise `TypeError`). |
| `delete(name)` | `None` | Remove a tag. A commit only it kept alive becomes collectable at the next `gc()`. `UnknownTagError` if missing; `ConcurrencyError`, with nothing removed, if the tag was recreated between the read and the removal, even at the same commit (its info record carries its creation time). |
| `info(name)` | `TagInfo` | Details for one tag. `UnknownTagError` if missing. |

See [Tags](#tags) for the semantics.

### Commits and history

| Method | Returns | Description |
|--------|---------|-------------|
| `get_commit(commit)` | `Commit` | One commit's record. `UnknownCommitError` if missing. |
| `log(*, commit=None, branch=None, tag=None, limit=None, first_parent=False)` | `Iterator[Commit]` | Commits reachable from the one starting point named, newest first. Follows every parent of a merge; `first_parent=True` follows only the line made on the branch itself. |
| `diff(a, b)` | `DiffResult` | Keys added, removed and modified going from commit `a` to `b`, with each one's stored size on both sides. A structural diff: it reads only the parts of the two keysets that differ, and no values. |
| `merge_base(a, b, *, restores=())` | `str \| None` | Lowest common ancestor, or `None` if the two share no history. Criss-cross ties go to the smallest hash. `UnknownCommitError` if either is not in the store. `restores` reads history past commits that [put an earlier state back](#going-back-and-merging-again). |
| `snapshot(*, commit=None, branch=None, tag=None)` | `Snapshot` | Read-only view of the commit the ref resolves to now |

History ends at the empty root commit every branch starts from (`ROOT_COMMIT`, the same hash in every store). Its root is `EMPTY_ROOT`, the root of an empty keyset: a commit whose `root` equals it holds nothing.

### Resolving values

| Method | Returns | Description |
|--------|---------|-------------|
| `resolve(base, ours, theirs, *, merge_fns=None, merge_prefixes=None, default_merge=None)` | `Resolution` | A three-way merge of values the caller names, by the same rules a branch merge uses |
| `merge_rule(key, *, merge_fns=None, merge_prefixes=None, default_merge=None)` | `MergeFn \| MergeChoice \| None` | The rule that governs `key`: exact key, else the longest prefix it starts with, else the default |

`resolve` takes each side's state of the keys in question as a mapping; a key missing from one is absent on that side. What one side changed since `base` is taken, keys both changed alike agree, and keys both changed differently go to the merge rules, the call's layered over the repository's. Two values are the same when the codec encodes them to the same bytes. Nothing is read from or written to the store. It answers with the change to `ours` (a [`Resolution`](#resolution)), or raises [`MergeConflict`](#mergeconflict) for keys no rule resolves.

This is the merge with the base chosen by the caller rather than found in history: applying a change between two commits to a third, for example, where the caller reads the three sides itself. `merge_rule` tells a caller which keys a `MergeChoice` decides outright, whose values it then needn't read.

### Garbage collection

| Method | Returns | Description |
|--------|---------|-------------|
| `gc(*, min_age=3600, deep=False, wait=True, lease_ttl=60, piece_keys=None)` | `int` | Reclaim what no branch, tag or in-flight commit reaches; returns how many commits were removed |
| `expire(*, older_than, keep=(), restores=(), min_age=3600, wait=True, lease_ttl=60, piece_keys=None)` | `int` | Do that, and remove what commits older than `older_than` held, keeping their records; returns how many commits expired. See [Expiry](#expiry) |

| Parameter | Default | Description |
|-----------|---------|-------------|
| `older_than` | required | Seconds a commit's contents stay after a later commit replaced it. |
| `keep` | `()` | Commits that stay whole at any age, whether or not a branch or tag reaches them. One that isn't in the store, or has expired, is passed over. |
| `restores` | `()` | [Rules](#going-back-and-merging-again) for the commits that put an earlier state back. The commits branches would merge from in that reading of history stay whole too. |
| `min_age` | `3600` | Orphans younger than this many seconds survive. Policy only: any value, `0` included, is safe beside concurrent writers. |
| `deep` | `False` | Also scan the content namespaces for anything no commit references — crash leftovers. See [`deep=True`](#deeptrue--reclaiming-commit-less-artifacts). |
| `wait` | `True` | Wait for another sweep's lease; `False` raises [`GcBusy`](#errors) instead |
| `lease_ttl` | `60` | Seconds a crashed sweep can hold writers up; a running sweep renews its lease. See [The GC lease](#the-gc-lease). |
| `piece_keys` | `None` | Keys each piece of the removal takes. By default pieces are sized to take about a tenth of a second on the store at hand. |

Nothing sweeps implicitly — deleting a branch or tag doesn't. Run `gc()` when it suits the deployment: a scheduled job for a shared Postgres store, a quiet moment in the embedding process for a local one. See [Orphan Cleanup](#orphan-cleanup).

### The cache

A repository remembers what its store never rewrites: tree nodes, and each commit's parents, generations, time and info. Every worktree and snapshot of the repository shares that memory, from any thread. Over a networked backend it turns most of a commit's reads, and most of a snapshot's, into none: a commit on a warm repository makes one read and two writes.

- **What it never holds.** A commit's root, which is the store's answer to whether a commit exists, so `snapshot(commit=)` of a swept commit still raises and a tag on one still reads as `dangling`. Blobs and chunks, which can be large and are rarely read twice. Branch heads, tags, the GC lease, anything else that changes. Absence: a key missing now can be written by the next commit.
- **When it empties.** Every sweep that removes anything rewrites the GC lease record, and every commit reads that record beside HEAD. A record different from the last one seen means a sweep ran, in this process or any other, on this host or another, so the cache empties before the commit builds on anything the sweep may have removed. Every sweep reads the record before it marks, so one that follows another's empties the cache first; a sweep that finds nothing to delete writes no record and leaves the cache alone. With `gc()` on a schedule the cost is one re-warm per run; in a tight loop the cache would stay cold.
- **What it can't see.** Keys removed outside kvgit: a `DELETE` in SQL, a truncated table, a directory emptied under a running process. Existence checks still go to the store, so those read as missing where it matters. But restart processes after editing a store by hand. Reads and removals made through `repo.store`, the backend itself, bypass the cache the same way.
- **Its size.** `cache_bytes` bounds it, least recently used first out, 32 MB by default: tens of thousands of tree nodes. Each `Repo` has its own, so a process that opens many pays for each; share one `Repo` per store instead.

`repo.cache` is the cache, with `hits`, `misses`, `clears`, `size_bytes` and `clear()`; it is `None` with `cache_bytes=0`.

### Other members

| Member | Description |
|--------|-------------|
| `store` | The backend `KVStore`, as handed in. Reads and removals through it bypass [the cache](#the-cache). |
| `now` | The clock commit and tag times are read from: the `now` the repo was given, else `time.time` |
| `cache` | The [`ContentCache`](#the-cache), or `None` with `cache_bytes=0` |
| `close()` | Close the backend; also `__enter__` / `__exit__` |

---

## Worktree

A branch checked out for work: a `MutableMapping[str, Any]` bound to one branch for its whole life. Writes are pending until `commit()` — there is no separate index to stage into. Several worktrees may hold the same branch, in one process or many; a commit that finds the branch moved merges automatically, unless it passes `on_moved="raise"`.

Get one from `repo.worktree(name)` or `kvgit.open()`.

### Reading and writing

| Member | Description |
|--------|-------------|
| `wt[key]`, `get(key, default=None)` | A value, pending changes included. `wt[key]` raises `KeyError` if absent. |
| `get_many(*keys)` | `dict` of the keys that exist |
| `keys()`, `iter(wt)`, `len(wt)`, `key in wt` | Committed keys plus pending writes, minus pending deletions |
| `wt[key] = value` | A pending write |
| `del wt[key]` | A pending deletion; `KeyError` if absent. Deleting a key that exists only as a pending write just drops the write. |
| `status()` | `Status(updated, removed)`: the pending keys, as `frozenset`s. Falsy when nothing is pending. |

### Properties

| Property | Type | Description |
|----------|------|-------------|
| `repo` | `Repo` | The repository |
| `branch` | `str` | The branch this worktree holds |
| `head` | `str` | The commit this worktree is based on. The branch tip may have moved since: `repo.branches[wt.branch]`. |
| `cache` | `ValueCache` | The values read at `head` that this worktree remembers; see [The read cache](#the-read-cache) |

### The read cache

A worktree remembers the decoded values it reads at its head, so reading a key twice decodes it once. Each worktree has its own, separate from [the repository's cache](#the-cache).

- **What it holds.** Only committed values, read at `head`. Pending writes are kept apart and never pass through it, so letting a value go never loses one: the next read decodes it from the store again.
- **Its size.** `value_cache_bytes` bounds it, least recently used first out, 32 MB by default. A value costs the bytes it was decoded from, chunks included. A value costing more than a quarter of the budget is never held, so one large read doesn't push out everything else.
- **When it empties.** Whenever the head moves (a commit, merge, apply, reset or refresh) and on `discard()`. `wt.cache.clear()` empties it without either.

`wt.cache` has `size_bytes`, `max_bytes`, `len()` and `clear()`.

### Committing

#### `commit(*, keys=None, info=None, on_conflict="raise", on_moved="merge", merge_fns=None, merge_prefixes=None, default_merge=None) -> MergeResult`

Encode pending changes and write them as one atomic commit. If the branch has moved past `head`, a three-way merge is performed.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `keys` | `set[str] \| None` | `None` | Commit only these pending keys; the rest stay pending. Keys with nothing pending are ignored. |
| `info` | `dict \| None` | `None` | Metadata attached to the commit: JSON-serializable, with `str` keys (others raise `TypeError`) |
| `on_conflict` | `str` | `"raise"` | `"raise"` or `"abandon"` (a falsy result, nothing written). Checked only when there is something to commit: with nothing pending and no `info`, the commit is a `no_op` whatever this says. |
| `on_moved` | `str` | `"merge"` | What a commit does when the branch moved past `head`: `"merge"` three-way merges onto the tip; `"raise"` raises `BranchMovedError` |
| `merge_fns` | `dict[str, MergeFn \| MergeChoice] \| None` | `None` | Per-key rules for this call |
| `merge_prefixes` | `dict[str, MergeFn \| MergeChoice] \| None` | `None` | Rules by key prefix for this call |
| `default_merge` | `MergeFn \| MergeChoice \| None` | `None` | Fallback rule for this call |

Raises `MergeConflict` on a conflict in `"raise"` mode, `ConcurrencyError` if the commit keeps losing the race to publish, and `UnknownBranchError` if the branch was deleted.

**Refusing to merge.** Where keys are not independent (pages of one database, say), a merge of two disjoint changes is a state neither writer made. With `on_moved="raise"` the commit lands only as a fast-forward from `head`, decided by the same compare-and-swap that publishes it. If the branch moved, before the commit or inside that swap, it raises `BranchMovedError` (with nothing to commit too), a `ConcurrencyError` whose `head` is the tip it found, whatever `on_conflict` says. Nothing reachable is written and the pending changes stay; `refresh()` then moves to the tip (dropping them) to redo the work.

```python
try:
    wt.commit(on_moved="raise")
except kvgit.BranchMovedError as err:
    wt.refresh()  # now at err.head; redo the work and retry
```

```python
wt["a"] = b"alpha"
wt["b"] = b"beta"
wt.commit(keys={"a"}, info={"message": "just a"})
# "a" is committed; "b" is still pending
```

### Merging and applying changes

Each of these refuses with `ValueError` while changes are pending — commit or `discard()` first — and takes the same options:

| Option | Default | Description |
|--------|---------|-------------|
| `info` | `None` | Metadata attached to the new commit |
| `on_conflict` | `"raise"` | `"raise"` or `"abandon"` (leaves the branch untouched) |
| `merge_fns`, `merge_prefixes`, `default_merge` | `None` | Rules for this call, layered over the registered ones |
| `post_check` | `None` | `(key, merged_bytes) -> bool` over each merge-produced value; `False` files that key as conflicted. A key resolved by a [`MergeChoice`](#mergechoice) produces no new value, so nothing is checked for it. |

#### `merge(*, commit=None, branch=None, tag=None, base=None, **options) -> MergeResult`

Merge another branch, tag or commit into this worktree's branch: lowest common ancestor (criss-cross ties go to the smallest hash), three-way resolve, and a two-parent merge commit whose first parent is this branch's head.

| Case | Result |
|------|--------|
| The branch already contains theirs | `strategy="no_op"`; nothing written. The branch must still be at the worktree's `head`, as for the other outcomes: `ConcurrencyError` (or a falsy result under `"abandon"`) if it moved, `UnknownBranchError` if it was deleted. |
| The branch has not moved since the fork, `fast_forward=True` (default) | `strategy="fast_forward"`: HEAD moves to theirs, no commit is written, so `info` is not recorded |
| The branch has not moved since the fork, `fast_forward=False` | A merge commit, as below |
| Both sides moved | `strategy="three_way"`: a merge commit |
| `base` given | `strategy="three_way"`: a merge commit on both, always, even when nothing changes or the branch already contains theirs |

Finding the common ancestor costs a few batched reads however long the history: see [Generations](#generations). Resolving reads each side's changes since the ancestor as a structural diff of the two keysets — subtrees they share are skipped by hash, one batched read per tree level — so a merge costs what changed, not the size of the keyset.

`base` is a commit to merge from in place of the common ancestor. `UnknownCommitError` if it is not in the store, `ExpiredCommitError` if it has expired.

#### Going back and merging again

`reset` moves a branch back, and later merges work as they do in git. The commits it leaves are then in the branch's history no longer, and a sweep may take them. To keep them, write the earlier commit's state as a new commit instead. Everything merged in between then still counts as merged: the next merge from the same source brings only what is newer, and the work that was stepped off never returns.

Say which commits went back, and history reads as git reads it after a reset: each counts as made on the commit it restored and on nothing else.

```python
rules = [RestoreRule("restore_of", has={"tool": "checkout"})]

wt.commit(info={"tool": "checkout", "restore_of": earlier})
base = repo.merge_base(wt.head, theirs, restores=rules)
if base != theirs:  # else already merged
    wt.merge(commit=theirs, base=base)
```

`RestoreRule(to, has={}, lacks=())` fits a commit whose info names a commit under `to`, holds every field of `has` with that value, and holds none of `lacks`; the first rule that fits decides. The commit named should be in the history of the one that restored it: a sweep takes a commit no branch or tag reaches, whatever a rule says of it. Pass the same rules to [`expire`](#expiry), or it may take a commit such a merge starts from.

#### `apply(base, target, **options) -> MergeResult`

Apply the change from commit `base` to commit `target` onto this branch, as an ordinary single-parent commit. `base` stands in for the common ancestor in a three-way merge between this branch's head and `target`, so keys the change did not touch are left as they are. A change already present is a no-op (`strategy="no_op"`, nothing written), provided the branch is still at the worktree's `head`: `ConcurrencyError` (or a falsy result under `"abandon"`) if it moved, `UnknownBranchError` if it was deleted. `UnknownCommitError` if `base` or `target` is not in the store.

#### `cherry_pick(commit, **options) -> MergeResult`

`apply(first parent of commit, commit)`: the change one commit made.

#### `revert(commit, **options) -> MergeResult`

`apply(commit, first parent of commit)`: undo the change one commit made.

### Moving

| Method | Description |
|--------|-------------|
| `discard()` | Drop pending changes (`git restore .`) |
| `reset(commit)` | Move the branch to `commit` and drop pending changes (`git reset --hard`). `UnknownCommitError` if not in the store; `UnknownBranchError` if the branch was deleted, which it does not recreate. |
| `refresh()` | Move to the branch's current tip, dropping pending changes. `UnknownBranchError` if the branch was deleted. |

### Merge rules

Each rule is either a merge function — `fn(old, ours, theirs) -> merged` — or a [`MergeChoice`](#mergechoice). See [MergePolicy](#mergepolicy) for how far each kind reaches.

A merge function receives **decoded values**, not bytes, so pick one written for that level: `text_merge()` rather than `kvgit.merges.text` for a key holding `str`. A merged value is encoded with the repo's codec. See [Built-in merge functions](#built-in-merge-functions).

| Method | Description |
|--------|-------------|
| `set_merge_fn(key, fn)` | Register a rule for one key |
| `set_merge_prefix(prefix, fn)` | Register a rule for every key starting with `prefix` — keys whose names are not known when the policy is set (`"runs/"` covering `runs/<id>`) |
| `set_default_merge(fn)` | Register the rule for keys no exact-key or prefix rule covers |

**Layering.** The repository's rules (`Repo(merge_fns=...)`), then this worktree's registrations, then a call's `merge_fns=` / `merge_prefixes=` / `default_merge=`, each overriding the one before for the same key or prefix.

**Resolution order.** A key takes the most specific rule that applies: its exact key, else the longest registered prefix it starts with, else the default. Merge functions and `MergeChoice` policies compete in that one order, so a longer prefix wins whichever kind each holds. A contested key no rule covers is a conflict.

```python
wt.set_merge_prefix("runs/", MergeChoice.OURS)  # this branch owns runs/
wt.set_merge_prefix("runs/counts/", counter())  # except these
wt.set_merge_fn("runs/counts/total", theirs)    # and this one exactly
```

---

## Snapshot

A read-only `Mapping[str, Any]` pinned to one commit, from `repo.snapshot(commit=... | branch=... | tag=...)`. A branch that moves later does not move the snapshot.

| Member | Description |
|--------|-------------|
| `snap[key]`, `get`, `keys`, `items`, `values`, `in`, `len`, `iter` | The usual `Mapping` reads, decoded with the repo's codec |
| `get_many(*keys)` | `dict` of the keys that exist |
| `commit` | The commit hash |
| `raw` | The same snapshot as a read-only `Mapping[str, bytes]` of stored bytes, whatever the codec (`RawSnapshot`, with `get_many` too) |

`raw` reads bytes without decoding them — what a caller that encodes its own values, or does not trust a store's pickles, reads through. It exists only on snapshots: a worktree's pending values are not encoded until commit, so read its committed state as `repo.snapshot(commit=wt.head).raw`. Under the `"scientific"` codec the stored bytes are an envelope that refers to chunks elsewhere in the store, so they are not self-contained outside it; `"pickle"` and `"bytes"` values are.

---

## Commit and Status

```python
@dataclass(frozen=True)
class Commit:
    hash: str
    parents: tuple[str, ...]  # first parent is the branch's own line
    time: float | None
    info: dict | None         # what commit(info=...) attached
    root: str                 # keyset root: equal roots mean equal contents
    expired: bool             # its contents are gone: see Expiry

@dataclass(frozen=True)
class Status:
    updated: frozenset[str]   # keys with pending writes
    removed: frozenset[str]   # keys with pending deletions
```

---

## Codecs

A repo's codec turns values into stored bytes and back. It is chosen when the repo is opened (`Repo(..., codec=)` or `kvgit.open(codec=)`):

| `codec=` | Values | Stored as |
|----------|--------|-----------|
| `"pickle"` (default) | Anything picklable | `pickle.dumps(value)` |
| `"scientific"` | Anything picklable | Pickle, with large numpy / pandas buffers stored once as [chunks](#chunked-codecs). Requires `pip install kvgit[scientific]`. |
| `"bytes"` | `bytes` only (`TypeError` otherwise, at commit) | The bytes as they are; nothing is ever decoded |
| `(encoder, decoder)` | Whatever the pair handles | `encoder(value)` |

A pair is detected by signature: a one-argument `encoder(value) -> bytes` / `decoder(bytes) -> value`, or a chunk-aware `encoder(value, sink)` / `decoder(bytes, reader)` pair as returned by `kvgit.codecs.compose(...)`. The check is "at least two positional parameters without defaults", made for the encoder and the decoder separately, so `pickle.dumps` (whose `protocol` has a default) is one-argument.

### Codecs and trust

Pickle is what makes a worktree a dict of anything. But unpickling can execute code, so anyone who can write a pickle-codec store — a shared Postgres table, a disk directory — can run code in every process that reads it, `"scientific"` included. For a store more than one party can write, use `codec="bytes"`: kvgit then never decodes anything, and the embedder encodes its values itself, choosing where, if anywhere, untrusted pickles are loaded — in a sandbox, say, rather than the host process.

The codec is fixed per store in practice. Nothing records it in the store, and values written under one codec read back as their stored bytes under `"bytes"` — `snapshot.raw` reads them under any — and generally fail to decode under any other, so switching an existing store means rewriting its values.

---

## Tags

A tag is an immutable name for a commit.

```python
repo.tags.create("v1", wt.head)
repo.tags.create("v1-reviewed", wt.head, info={"by": "ann"})
dict(repo.tags)                          # {"v1": "a1b2c3...", "v1-reviewed": "a1b2c3..."}
repo.tags.info("v1-reviewed")         # TagInfo(name=..., commit=..., info={"by": "ann"}, ...)
repo.snapshot(tag="v1")["config"]    # read the tagged state
repo.tags.delete("v1")
```

**Tags never move.** Creating one over an existing name raises `TagExistsError`; pointing a name somewhere else is `tags.delete` then `tags.create`, so the move is visible in the calling code. Tags and branches are separate namespaces — `release` can be both, and the two are unrelated.

**Names** are any non-empty string, `/` included, so embedders can namespace their own (`pub/v1`). Unlike branch names, they may not contain `%`, since tag keys are built by `%`-formatting a template. `info` must be JSON-serializable, like commit info.

**A tag is a garbage collection root**, and it is one by construction: a tag is stored as a *branch head* under the reserved name `refs/tags/<name>`, hidden from the branch API. Every sweep walks every branch head, so a tag's commit — and everything it descends from — stays alive with no tag-specific rule anywhere in the sweep. Tagging a commit and then deleting every branch that reached it leaves the commit alive until the tag goes. `tags.delete` removes the reserved head, its `__branch_head_prev__` backup and the `__tag_info__` record; the next `gc()` takes what only the tag kept alive.

A tag whose commit is not in the store (`dangling=True`) marks **nothing** — it is a head that does not resolve, and the sweep already treats those as roots pointing nowhere. That is damage rather than an ordinary state: a tag cannot be created for a commit that does not exist, and `snapshot(tag=...)` / `log(tag=...)` on one raise `UnknownCommitError`.

Tags do not get the prev-HEAD recovery tiers a branch gets. kvgit never writes a backup for a tag, because it never moves one; reading through a tag reads the reserved head key and nothing else.

To work from a tagged commit, branch from it: `repo.branches.create("hotfix", at=repo.tags["v1"])`.

**One race, and it is narrow.** Tagging a commit that is *already* an orphan older than `min_age` can lose to a sweep running concurrently, which was free to collect that commit before the tag existed. In practice callers tag a commit they are holding — a head, or something a head descends from — and a commit a branch reaches is never a sweep candidate.

### Compatibility across kvgit versions

Storing a tag as a reserved branch head, rather than as a key kind of its own, is what makes tags safe in a store that other kvgit versions also open — **no storage version change shipped with tags**, and a tagged store still opens under versions that predate them.

The reason is that a version stamp cannot protect anything from code that already shipped. kvgit 0.3.4's anchor-free `delete_branches` opens a backend directly and sweeps without consulting the stamp at all, so a new key kind holding tag pointers would have been invisible to it and every tag-only commit would have been collected. Reachability, in every version, is "walk the branch heads" — so a tag that *is* a branch head is honoured by all of them, including ones written before tags existed.

What an older version sees is a branch named `refs/tags/<name>`. It will list it among the branches, and it can delete that branch by name or switch to it and commit — deleting or moving the tag. Both are deliberate acts naming a path that says what it is. Current code refuses reserved names everywhere in the branch API (`worktree`, `branches.create`, `branches.delete`, `branches[name]`, `repair_head`, and `branch=` in `snapshot` / `log` / `merge`) and hides them from `repo.branches`.

The `__tag_info__<name>` record is a separate key kind, and nothing collects it: every sweep, this version's and older ones', deletes only commit metadata keyed by commit hash, orphan-owned blobs, HAMT nodes and chunks, and — in a deep sweep — anything unreferenced under `kvgit:blob:`, `kvgit:keyset:` and `kvgit:chunk:`.

Storage version checks are what lock older kvgit out of a [v4 store](#storage-versions): `Repo` refuses a store stamped with a layout it doesn't read when it is opened, and `gc()` checks again before removing anything. They are not what protects tags.

---

## Namespaced

Key-prefixed view over any `MutableMapping[str, Any]`. All keys are transparently prefixed with `namespace/`.

### Construction

```python
from kvgit import Namespaced

ns = Namespaced(store, "myns")
```

Raises `ValueError` if namespace contains `/`, and `TypeError` if `store` is not a `MutableMapping`. Nesting is supported:

```python
inner = Namespaced(ns, "sub")
inner.namespace  # "myns/sub"
```

### Reading

| Method | Signature | Description |
|--------|-----------|-------------|
| `get` | `(key, default=None) -> Any` | Get from namespaced view |
| `get_many` | `(*keys) -> dict[str, Any]` | Batch get; returns unprefixed keys |
| `keys` | `() -> set[str]` | Direct child keys only |
| `descendant_keys` | `() -> Iterable[str]` | All keys including nested namespace paths |
| `__getitem__` | `(key) -> Any` | Raises `KeyError` if missing |
| `__contains__` | `(key) -> bool` | Check existence |
| `__iter__` | `() -> Iterator[str]` | Iterate over direct child keys |
| `__len__` | `() -> int` | Number of direct child keys |

### Writing

| Method | Signature | Description |
|--------|-----------|-------------|
| `__setitem__` | `(key, value) -> None` | Set (auto-prefixed) |
| `__delitem__` | `(key) -> None` | Remove (auto-prefixed) |

### Properties

| Property | Type | Description |
|----------|------|-------------|
| `namespace` | `str` | Full namespace path (e.g., `"agent/worker"`) |

### Merge functions

Register merge rules on the underlying worktree (or repo) with the full prefixed key:

```python
wt.set_merge_fn("myns/counter", fn)
wt.set_merge_prefix("myns/", fn)  # the whole namespace
```

---

## Types

### MergeResult

Frozen dataclass returned by `commit()`, `merge()`, `apply()`, `cherry_pick()` and `revert()`. Truthy when the call succeeded.

| Field | Type | Description |
|-------|------|-------------|
| `merged` | `bool` | Whether the commit succeeded |
| `commit` | `str \| None` | The commit the branch is at afterwards; `None` when abandoned |
| `strategy` | `str` | `"no_op"`, `"fast_forward"`, `"three_way"`, or `"apply"` (a change applied as a single-parent commit) |
| `auto_merged_keys` | `tuple[str, ...]` | Keys a merge rule decided: keys both sides changed that a merge function (or the `MergeChoice` it returned) resolved, and keys under a registered `MergeChoice` that either side changed |
| `carried_keys` | `tuple[str, ...]` | Keys the other side changed that the merge took as they were — the other writer's changes on a lost race, the merged branch's on a merge or fast-forward, the picked change on `apply` |

Both are empty for a commit with no other side (`fast_forward` on `commit()`) and for `no_op`. A key both sides changed identically appears in neither, unless a registered `MergeChoice` covers it: the policy decides every key it covers, so the key is in `auto_merged_keys`.

### Resolution

Frozen dataclass returned by `Repo.resolve()`: the change to `ours`.

| Field | Type | Description |
|-------|------|-------------|
| `values` | `dict[str, Any]` | The value each changed key takes, where it differs from ours |
| `removals` | `frozenset[str]` | Keys ours holds that the merged state doesn't |
| `auto_merged_keys` | `tuple[str, ...]` | Keys a merge rule decided, as in `MergeResult` |
| `carried_keys` | `tuple[str, ...]` | Keys only theirs changed, taken as they were |

### TagInfo

Frozen dataclass returned by `repo.tags.info()`.

| Field | Type | Description |
|-------|------|-------------|
| `name` | `str` | The tag name |
| `commit` | `str` | Commit the tag names |
| `time` | `float \| None` | When the tag was created. `None` if the tag's info record is missing. |
| `info` | `dict \| None` | Caller metadata passed to `tags.create()`, if any |
| `dangling` | `bool` | Whether the tagged commit is absent from the store — damage, not an ordinary state |

### DiffResult

Frozen dataclass returned by `Repo.diff()`.

| Field | Type | Description |
|-------|------|-------------|
| `added` | `frozenset[str]` | Keys in commit_b but not commit_a |
| `removed` | `frozenset[str]` | Keys in commit_a but not commit_b |
| `modified` | `frozenset[str]` | Keys in both with different blob hashes |
| `sizes` | `Mapping[str, tuple[int \| None, int \| None]]` | Each changed key's stored size in bytes in commit_a and in commit_b, as its entries record them; `None` where the key is absent or its entry records no size (written before kvgit kept sizes). Read-only, and not part of equality: two results compare by their three sets. |

### MergeFn

Merge function type, over decoded values — whatever you stored:

```python
MergeFn = Callable[[Any | None, Any, Any], Any]
# (old_value, our_value, their_value) -> merged_value
```

### TextMergeFn

The type of the bytes-level text merges in `kvgit.merges` — `text`, and what `make_text_merge` builds. Under `codec="bytes"` the decoded values *are* bytes, so these fit as they are:

```python
TextMergeFn = Callable[[bytes | None, bytes | None, bytes | None], bytes]
```

### MergeChoice

One side of a merge, named as the answer for a key.

| Member | Meaning |
|--------|---------|
| `MergeChoice.OURS` | Our side's state stands |
| `MergeChoice.THEIRS` | Their side's state stands |

Either way the merge carries that side's existing blob pointer, so no new blob is written for the key, and if that side does not have the key the merge does not either. The key counts as auto-merged.

It has two uses, with deliberately different reach:

**Returned by a merge function**, in place of bytes — the merged value for that *contested* key is that side's stored value, unchanged:

```python
def keep_the_longer(old, ours, theirs):
    return MergeChoice.OURS if len(ours) >= len(theirs) else MergeChoice.THEIRS
```

`kvgit.merges.ours` and `kvgit.merges.theirs` are the two constant cases. A key resolved this way produces no new value, so `post_check` does not run for it.

**Registered in place of a merge function** — a standing policy, described under [MergePolicy](#mergepolicy).

### MergePolicy

A merge registration — on a `Repo`, a `Worktree` or a single call — holds a `MergeFn` or a `MergeChoice`. `kvgit.MergePolicy` is the same at the bytes level: a function from stored bytes, `(old, ours, theirs) -> bytes | MergeChoice`, or a `MergeChoice`.

The two kinds differ in how far a registration reaches:

| Registration | Applies to |
|--------------|-----------|
| merge function | Keys **both** sides changed. A change only one side made is applied untouched, as with no registration at all. |
| `MergeChoice` | **Every** key either side changed under it. Nothing is read or decoded for those keys. |

That difference is the point of the `MergeChoice` form: a merge function cannot express "this branch owns this namespace", because a key the other branch merely *added* is not contested and never reaches a function. Under `MergeChoice.OURS`, a key the other side added is dropped, a key it removed survives, a key it modified keeps our value, and a key we removed stays removed. `MergeChoice.THEIRS` is the mirror image, discarding our-only changes under the prefix.

```python
# The conversation on this branch is never overwritten by a merge, and a
# merged-in branch's new __agno__/runs/<id> keys do not come along.
wt.set_merge_prefix("__agno__/", MergeChoice.OURS)
```

---

## Built-in merge functions

They come at two levels, and the level decides where a function fits. A worktree decodes every side before calling a merge function, so it receives your values as you stored them — a `str` key arrives as `str`, not as UTF-8 bytes. The bytes-level functions read their arguments as bytes, so they fit keys whose values are `bytes`, which under `codec="bytes"` is every key.

### Value-level, from `kvgit.content_types`

Factories, for values of any type.

#### `counter() -> MergeFn`

Integer counter merge: `ours + theirs - old`. Both sides' increments are preserved.

#### `last_writer_wins() -> MergeFn`

Always returns `theirs`, re-encoded as the merged value: the merged-in side on `merge()`, and the branch tip — the value already committed — when a commit merges after losing a race, so the committing worktree's own write is discarded. `kvgit.merges.theirs` does the same thing without rewriting the value.

#### `text_merge(*, ours_label="ours", theirs_label="theirs", strict=False) -> MergeFn`

Marker merge for keys holding `str` or `bytes`: disjoint line changes merge cleanly, overlapping ones come back with git-style `<<<<<<<` markers under the given labels, which may not contain line breaks. `str` sides are encoded as UTF-8 for the merge and the result comes back as `str` when any side was `str`; a key whose values are `bytes` merges as bytes. With `strict=True` a conflict raises `CantMark` instead of marking, so the merge aborts rather than landing hunks. A value that is neither, and anything unmarkable — non-UTF-8 bytes, NUL bytes, inputs over the 1 MiB cap — raises `CantMark`, which the merge machinery files as an ordinary conflict.

This is the one to register for text. `kvgit.merges.text` below is the same merge over raw bytes.

### Bytes-level, from `kvgit.merges`

The difference is worth stating exactly: `ours` and `theirs` never look at the values they are handed, so they fit any key; `text` and `make_text_merge` do read their arguments as bytes, so they fit only keys whose values are `bytes`. Registered on a key holding `str`, `text` receives a `str` and raises, and the key is filed as a `MergeConflict` — use `text_merge()` above instead.

#### `text(old, ours, theirs) -> bytes`

Marker merge for line-oriented text over bytes: disjoint line changes merge cleanly, overlapping ones come back with git-style `<<<<<<<` markers. `make_text_merge(*, ours_label=, theirs_label=, strict=)` builds one with custom labels (no line breaks allowed in labels); `strict=True` raises `CantMark` instead of marking, so a true conflict aborts the commit rather than landing hunks. `text_merge_result(old, ours, theirs, *, ours_label=, theirs_label=)` runs the same merge and returns `(merged_bytes, conflicted)`, reporting reliably whether hunks were introduced even when the inputs contain marker-like lines. Anything unmarkable — non-UTF-8 bytes, NUL bytes, inputs over the 1 MiB cap — raises `CantMark`, which the merge machinery files as an ordinary conflict.

#### `ours(old, our, their) -> MergeChoice`

Take our side on a *contested* key. Returns [`MergeChoice.OURS`](#mergechoice): our stored value is kept as it stands, so no new blob is written, and if we removed the key the merge removes it. Being a merge function, it is consulted only where both sides changed the key — register `MergeChoice.OURS` itself for a policy that also governs one-sided changes.

#### `theirs(old, our, their) -> MergeChoice`

Take their side, on the same terms.

---

## Errors

Every error kvgit raises about the state of a store derives from `KvgitError`, so one `except KvgitError` catches them all. None subclasses `ValueError`: argument validation — a bad name, two refs where one is expected, an unknown `on_conflict` or `on_moved` — raises `ValueError`, and that is a bug in the call rather than a state to handle.

| Error | Raised when |
|-------|-------------|
| `ConcurrencyError` | A commit keeps losing the race to publish (below), or `branches.delete` / `tags.delete` found the head changed under it |
| `BranchMovedError` | A `ConcurrencyError`: a `commit(on_moved="raise")` found the branch moved past the worktree's head, or a `branches.delete(name, expected=)` found the branch at another commit. `branch`, `base` (the head the call expected) and `head` (the tip it found) are attributes |
| `MergeConflict` | A merge leaves keys no rule resolves (below) |
| `UnknownBranchError` | A branch does not exist — `worktree`, `branches[name]`, `branches.delete`, `snapshot(branch=)`, `log(branch=)`, `merge(branch=)`, a commit, merge, `reset` or `refresh` on a deleted branch |
| `UnknownTagError` | A tag does not exist — `tags[name]`, `tags.delete`, `tags.info`, `snapshot(tag=)`, `log(tag=)` |
| `UnknownCommitError` | A commit is not in the store — `get_commit`, `branches.create(at=)`, `tags.create`, `reset`, `merge`, `apply`, `diff`, `merge_base`, a dangling tag |
| `MissingContentError` | A commit is in the store, but something it held is not. A read, listing, `diff`, `merge` or `apply` that needs it raises this rather than answer as if the key were absent, and `branches.create(at=)`, `tags.create` and `reset` refuse the commit. Nothing is written |
| `ExpiredCommitError` | A `MissingContentError`: the commit's contents have [expired](#expiry), and its records are still there |
| `BranchExistsError` | `branches.create` over a taken name |
| `TagExistsError` | `tags.create` over a taken name |
| `CorruptHeadError` | A branch HEAD is damaged and nothing recovers it; see [HEAD Recovery](#head-recovery) |
| `StorageVersionError` | The store is stamped with a layout this code does not read; see [Storage versions](#storage-versions) |
| `GcBusy` | `gc(wait=False)` found another sweep holding an unexpired lease |
| `IntegrityError` | A commit transferred from another store doesn't match what it carries — its hash or its parents' generations — or a parent it needs never came. Nothing of it is written. Only the internal sync raises it. |

All are importable from `kvgit` (and `kvgit.errors`).

### ConcurrencyError

Raised when a commit cannot publish and the failure is not mergeable. A lost race is retried through the three-way merge path instead of raising, so this surfaces only when that cannot resolve — no common ancestor, a second lost race — while a true conflict raises `MergeConflict` in `raise` mode (or abandons, leaving the branch untouched, in `abandon` mode). `refresh()` moves the worktree to the branch tip.

A commit made with `on_moved="raise"` takes no merge path: any move of the branch, lost race included, raises the subclass `BranchMovedError` (see [Committing](#committing)).

### MergeConflict

Raised when a three-way merge encounters keys changed by both sides with no merge function to resolve them. Nothing is written.

Both sides writing the *same* bytes to a key is not a conflict, and needs no merge function: the merge compares the bytes and carries the key through. A key one side removed and the other modified stays a conflict.

| Attribute | Type | Description |
|-----------|------|-------------|
| `conflicting_keys` | `set[str]` | Keys that could not be resolved |
| `merge_errors` | `dict[str, Exception]` | Per-key exceptions from merge functions that raised |

### GcBusy

Raised by `gc(wait=False)` when another sweep holds an unexpired lease on the store. Nothing is swept and the holder's lease is left alone. Retry later; the lease carries an expiry, so a holder that dies without releasing it blocks nothing past that point. See [Orphan Cleanup](#orphan-cleanup).

---

## Chunked codecs

`kvgit.codecs` is an opt-in layer that externalizes large sub-values (byte strings, numpy buffers, pandas DataFrames, ...) as content-addressed chunks. Equal chunks are stored once across keys, commits, and branches. Pass a `compose(...)` pair to choose codecs. The `"scientific"` preset enables the numpy / pandas codec.

The bytes example below needs only kvgit. For numpy or pandas, install `kvgit[numpy]` or `kvgit[scientific]`.

### `compose(*codecs) -> (encoder, decoder)`

Build the encoder/decoder pair from a list of codecs. Codecs are tried in order during encoding -- the first to claim an object wins. Plain pickling handles anything no codec claims; there is no need to register a "pickle codec".

```python
from kvgit.codecs import compose
from kvgit.codecs.numpy import NumpyCodec

repo = Repo(backend, codec=compose(NumpyCodec()))
```

Order matters when codecs claim overlapping types. Put the more specific codec first.

### `AppendBytesCodec()`

```python
from kvgit.codecs import AppendBytesCodec, compose

repo = Repo(backend, codec=compose(AppendBytesCodec()))
```

Use this for growing logs or other byte strings whose earlier bytes tend
to stay in place. The codec claims plain `bytes` of at least 1 KiB wherever
pickle encounters them, including inside containers. It leaves smaller
values inline. It uses pickle, so only use it with trusted writers.
The raw `codec="bytes"` format is separate and unchanged.

The codec takes complete 256 KiB blocks, then splits the remainder into
descending powers of two down to 1 KiB. For example, a 21 KiB remainder
plus 256 bytes yields 16, 4 and 1 KiB chunks and 256 inline bytes.
Appending another 256 bytes changes just the inline suffix. When the suffix
reaches 1 KiB it joins the chunks, combining adjacent equal-sized pieces up
to 256 KiB. The `append-bytes-v1` token holds the total length, ordered
chunk references and inline suffix. The split depends only on the final
bytes, so a single write and a sequence of appends produce the same chunks.

Each write still hashes the complete value. Each read reconstructs it in
memory. Insertions near the start can shift all later blocks and reduce
sharing. Ordinary pickles remain readable. Every process reading a value
written with this codec needs `AppendBytesCodec` registered, including when
reading historical snapshots.

When you read several files, use `worktree.get_many(*keys)` or
`snapshot.get_many(*keys)`. With the decoder from `compose(AppendBytesCodec())`,
these calls fetch chunks across files in groups. A shared chunk is fetched
once per group, and each file still counts its full decoded size toward
the worktree value cache. This also works when a reader uses this decoder
with a plain pickle encoder.

Each group prefetches at most 128 distinct chunks (32 MiB at the maximum
chunk size). A file with more references than that uses its usual single
chunk lookup. The limit covers temporary prefetched payloads, excluding
the encoded blobs and the returned values. There is no persistent chunk
cache. Raw snapshots fetch only blobs. Other codec combinations keep
their existing read behavior because their chunk sizes can be unbounded.

### `scientific() -> (encoder, decoder)`

One-liner shortcut: compose the numpy codec (which transparently handles pandas DataFrames via their pickle path). Equivalent to `compose(NumpyCodec())`. Raises `ImportError` if numpy is not installed.

```python
from kvgit.codecs import scientific

codec = scientific()
```

The same shortcut is `codec="scientific"` -- prefer that when you don't need to tune codec parameters.

### `NumpyCodec(min_bytes=1024)`

Externalizes `numpy.ndarray` instances. Built-in dedup behaviors:

| Case | What happens |
|------|--------------|
| Same buffer (Python `is`) | One chunk; `id()` memo skips the second hash |
| Two arrays with identical bytes | One chunk via content-addressed hash |
| `arr2 = arr[i:j]` (view of a parent) | Chunk hashes the **root** buffer; both arrays share it |
| `arr.dtype.hasobject` (object dtype) | Pass through to pickle (elements may be intercepted by other codecs) |
| `arr.nbytes < min_bytes` and not a view | Pass through to pickle (chunk overhead exceeds savings) |

Materialized arrays are independent, writable copies. Reads allocate a fresh array (one memcpy per key, equivalent to plain `pickle.loads`); the dedup story is purely at the storage layer. Mutating an array returned from one key has no effect on any other key, even when they share the same chunk on disk.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `min_bytes` | `int` | `1024` | Below this size, standalone arrays inline rather than chunk. Tunable per backend: one with more per-entry overhead may want a higher threshold. |

### `PandasCodec`

Currently an alias for `NumpyCodec`. Pickling a DataFrame visits its block ndarrays as Python objects, which the numpy codec catches before reduction -- so DataFrame block buffers chunk for free, including `iloc` row-slice views that share blocks with their parent. Extension dtypes whose pickle path doesn't expose ndarrays uniformly (some `ArrowDtype` / `MaskedArray` cases) fall back to opaque pickle without chunking.

```python
from kvgit.codecs.pandas import PandasCodec  # alias of NumpyCodec
```

### Codec protocol

Custom codecs implement two methods. Each codec must declare a unique short `name` (used as the persistent-id tag inside encoded blobs).

```python
class Codec(Protocol):
    name: str

    def try_externalize(self, obj, sink: ChunkSink) -> Any | None:
        """Return a picklable token, or None to pass."""

    def materialize(self, token, reader: ChunkReader) -> Any:
        """Reconstruct the value from the token."""
```

`ChunkSink.put(data) -> str` registers a chunk and returns its content-addressed reference. `ChunkReader.get(ref) -> bytes` and `get_many(refs)` fetch chunks during decode.

During a worktree commit, kvgit supplies a sink with a `current_key`
attribute. In `encoder(value, sink)`, read `sink.current_key` to choose
an encoding based on the top-level worktree key. Treat it as read-only.
It resets to `None` when the call ends, even if the encoder raises.
Each encoded value must remain decodable without the key. Custom sinks
used outside worktree commits only need to implement `put`.

### Storage layout (chunks)

Chunks, which arrived in v3, are stored as:

| Key pattern | Contents |
|-------------|----------|
| `kvgit:chunk:<hash>` | Content-addressed chunk bytes |
| a keyset entry's `chunks` (per key) | List of chunk hashes referenced by that key's blob; see [Keysets](storage.md#keysets) |

Chunks are reclaimed like all content: a sweep marks the chunks of every entry of every live commit — reachable, in flight, or younger than `min_age` — and takes an orphan's chunks that nothing live references. See [Orphan Cleanup](#orphan-cleanup).

* **Mixed entries**: a single store can hold both plain-pickle and chunked entries. A chunk-aware codec (`"scientific"`, a `compose(...)` pair) reads both; `"pickle"` cannot read chunked ones.
* **Migration**: import values from a store without chunks into a fresh chunked target (`new[k] = old[k]; new.commit()`). Equal buffers across the source's keys collapse into one chunk in the target -- you get retroactive dedup as a side effect of the copy.

### Storage versions

The `__kvgit_version__` key records a store's layout. This code reads v4 and v5: a store stamped v2 or v3 is refused with `StorageVersionError`, as is a store with branches and no stamp, and a fresh store is stamped v4 when it is opened. A store an older kvgit wrote is stamped v4 by kvgit 0.4.x's first commit to it, and then reads here; everything it holds is read as it was stored.

| Version | Stamped by | What it added |
|---------|------------|---------------|
| 2 | — | The HAMT keyset layout. |
| 3 | the first chunked write | `kvgit:chunk:<hash>` and each keyset entry's `chunks`. |
| 4 | opening a fresh store; kvgit 0.4.x's first commit, for an older one | Blobs keyed by content (`kvgit:blob:<sha256>`), keyset entries without a timestamp, a commit hash over the parents, keyset root, time and info, and each commit's parents' [generations](#generations) (`__parent_gens__<commit>`). |
| 5 | the first [expiry](#expiry), in kvgit 0.6 and later | `__expired__<commit>`, for a commit whose contents are gone. Everything else is v4's. |

v4 changes how *new* objects are keyed; nothing already stored is rewritten. Every existing commit hash, branch head and tag stays valid, a keyset may hold blobs of both kinds (`<commit_hash>:<key>` from before v4, `kvgit:blob:<sha256>` after), and an untouched entry keeps the bytes it was stored as. Two consequences follow from content keys:

* **Equal bytes are one blob**, across keys, commits and branches, and the two sides of a merge agree about a key exactly when they point at the same blob. Keys that both sides changed to equal bytes still merge cleanly when one side's blob predates v4.
* **A commit hash names one root.** Because the time is part of the hash, two writers making the same change mint two commits rather than one hash over two different keysets, and every key under `__commit_*__<hash>` is written once and never rewritten.

A stamp locks older code out, deliberately: an older sweep deletes by rules that are wrong for content it did not write. `Repo` and `gc()` refuse a store stamped with any other layout with `StorageVersionError`, before writing anything. kvgit releases whose admin paths predate that check refuse to open such a store, and their sweeps fail on the first v4 entry they decode.

### Generations

A commit's generation is one more than its highest parent's, and 0 for a commit with no parents. Every commit sits above all of its ancestors, so a search for the common ancestor of two commits can visit commits highest generation first and stop as soon as it has found it — rather than reading both histories to the root.

Each commit stores its parents' generations, in parent order, under `__parent_gens__<commit>`, beside `__parent_commit__<commit>`. Keeping the parents' generations with the child means one read tells the search both where a commit's parents are and where they fall, and every commit at the same generation is read in one `get_many`. Two tips that forked recently resolve in two or three reads, however long the history below the fork.

Commits written before generations were stored have no `__parent_gens__` key. A search that reaches one falls back to walking both whole histories, which is exact but reads one commit at a time. A new commit whose parent is such a commit works out its parent's generation from history once, when it is written, so the history above it is searched quickly from then on. Garbage collection removes the key with the rest of a commit's metadata.

### Limitations

* **Merge results are not chunked.** A value a merge function produces is encoded with plain `pickle.dumps` under a chunked codec (the bytes-level merge protocol has no place to land chunks). Subsequent commits that overwrite the merged key go through the chunked path normally. In single-writer use cases (e.g., one agent per branch), merges are rare and this rarely matters.
* **Decode allocates per key.** The codec is a storage-layer optimization — every read materializes a fresh, writable array (one memcpy, same cost shape as plain `pickle.loads`). It saves disk and quota; it doesn't reduce in-process RAM after read.
* **Chunk dedup is a disk/storage optimization, not an in-memory one.** While values are pending in a worktree, they're still distinct Python objects. Dedup happens at encode time.

---

## HEAD Recovery

A branch HEAD lives in one key, `__branch_head__<branch>`, and a backup of the value it held before its current one lives in `__branch_head_prev__<branch>`. If HEAD is unreadable — truncated bytes, a hash whose commit metadata is gone — head resolution tries the backup, and if that does not resolve either, reports `None`: the branch is unrecoverable.

There is a third tier below the backup, and it is **off by default**. When HEAD is unresolvable *and* the backup is missing or equally broken, the information needed is no longer in the store, so nothing kvgit can do is correct — only lucky. `recover_from_corrupt_head` is the seam for a caller who decides a guess beats losing the branch:

```python
from kvgit import recover_by_commit_scan

repo = Repo(backend, recover_from_corrupt_head=recover_by_commit_scan)
```

The recoverer is `(store, branch) -> str | None`, fired only when HEAD is present and both tiers above have failed. It applies to every resolve the repo makes — `worktree()`, `repo.branches[name]`, `snapshot(branch=)`, `log(branch=)`, a worktree's `refresh()` and commits, `repair_head()`. Without one, those raise `CorruptHeadError` for a branch nothing recovers.

`recover_by_commit_scan` is the implementation kvgit used to run by default, kept and exported. It scans every `__commit_root__` and returns the newest tip not claimed by a healthy branch. Know what you are buying:

* **It can serve another branch's deleted data.** "Unclaimed" is its only signal for whose commit a commit is, and a deleted branch's commits are unclaimed until `gc()` collects them. Delete a branch, damage an unrelated branch's HEAD, lose its backup, and the survivor resolves onto the deleted branch's tip.
* **It is O(store)**, per unresolved read, until `repair_head()` runs.

It is a reasonable trade on a single-branch store, or one where branches are never deleted — neither hazard is in play there.

`gc()` never uses a recoverer, even one the repo carries. GC must not decide reachability from a guess: a wrong answer marks the wrong commits live, so real garbage survives and another branch's ancestry gets pinned into this one's mark set. The sweep marks only from branches whose HEAD actually resolves.

Two further rules govern this.

**Reads never write.** Resolving a damaged branch on a read path — opening a worktree, `repo.branches[name]`, `snapshot`, `refresh`, the mark phase of a sweep — recovers in memory and leaves the store exactly as it found it. A read-only consumer can therefore read a damaged store, two concurrent readers cannot race each other repairing the same branch to different answers, and the damage stays visible instead of being quietly papered over. The cost is that the fallback runs on each read until someone repairs it: the backup tier is a couple of extra `get` calls and is flat in store size, and an injected recoverer costs whatever it costs.

Two things persist a recovery:

* `repo.repair_head(name)` — the explicit maintenance call, and the one to reach for. It returns the commit HEAD now names, or `None` if nothing was recoverable.
* A successful write. A CAS against a damaged HEAD always fails, which would leave the branch permanently unwritable, so a writer that finds HEAD unresolvable replaces it with the recovered commit and retries once. The replacement is itself a CAS against the exact damaged bytes, so two writers racing it cannot both win, and a HEAD that merely *moved* — an ordinary lost race — is never touched.

```python
repo.repair_head("main")
```

**The backup is exactly the previous HEAD.** `__branch_head_prev__` is written in the same atomic `cas_many` that moves HEAD, conditioned on HEAD holding the value being backed up. So the backup always names the commit HEAD held immediately before its current one — never a losing writer's stale value, never a commit that was never HEAD — and a crash cannot leave one moved without the other. Deleting a branch removes both keys in one call, so a backup cannot outlive its branch either. (Stores written by older kvgit, which wrote the two separately, can still hold a backup older than one commit back, or one with no HEAD; resolution never serves a backup whose HEAD is absent.)

## Orphan Cleanup

When branches or tags are deleted, the commits they referenced may become unreachable ("orphaned"). Nothing is swept as part of a delete: `repo.gc()` is its own step. The default `min_age=3600` (1 hour) decides which unreachable commits are old enough to delete; younger orphans are taken by a later `gc()` once they age past it.

Reachability is decided by walking live branch heads. [Tags](#tags) need no special case: a tag is a branch head under a reserved name, so it keeps its commit's whole ancestry alive by being walked with everything else.

Every commit stores an [added list](storage.md#added-lists): the tree nodes it wrote and the blobs and chunks of the entries it changed. `gc()` marks live content from the lists of live commits, and finds what it deletes in the lists of the orphans it removes; it walks the keyset only of a commit without a list, as older kvgit wrote them, and gives a live one a list as it goes (about half a second's worth a sweep, so an older store catches up over a few). It deletes each orphan's commit metadata and list, and whatever the orphan held — blobs, HAMT nodes, chunks — that nothing live shares. "Live" is every commit the sweep saw: reachable from a branch head or tag, in flight (below), or an orphan younger than `min_age`. Content is keyed by what it holds, so an orphan's blob may be the very key a live commit uses; what makes deleting it safe is that each piece of the removal runs under the [GC lease](#the-gc-lease), which no commit batch can land beside, after the sweep has looked again for commits written since it marked.

`min_age` is policy alone — how long abandoned work lingers before it is taken — and any value is safe beside concurrent writers, `0` included.

```python
removed = repo.gc()            # default: only orphans older than 1 hour
removed = repo.gc(min_age=0)   # delete unreachable commits immediately
```

### A lost CAS leaves garbage, and that is the safe outcome

A commit writes its blobs, HAMT nodes, chunks and metadata *before* it publishes the HEAD that makes it reachable. A writer that loses the race to publish leaves its commit behind — kept as one side of the merge it retries through, or, if it gives up, withdrawn from flight and left as an ordinary orphan. Nothing deletes it inline: its content is shared by key with whatever else holds the same bytes, so only a sweep, which sees every live commit, can tell what is safe to take.

### Expiry

`gc()` never takes anything a branch or tag reaches, so a branch that goes on for months keeps every version of every value it ever held. `expire()` trades old versions for space: it removes what old commits held, and keeps their records.

```python
WEEK = 7 * 24 * 3600
expired = repo.expire(older_than=WEEK)
expired = repo.expire(older_than=WEEK, keep=[release, fork_point])
```

A commit's contents stay until `older_than` seconds after a later commit replaced it. Every state a branch was in during the last week is there after `older_than=WEEK`, including the one it was in when the week began, however old that is. These stay whole at any age:

* every branch's head, and the head before it;
* tags, and commits in flight;
* the commits two branches or tags would merge from;
* on a branch that syncs, what it has yet to send;
* the commits in `keep`, even where no branch or tag reaches them. If you hold commit hashes outside the store, pass them here. This holds for the one call: a later `gc()`, or an `expire()` without them, takes them as it would any other commit. To hold a commit for good, tag it.

**An expired commit is still history.** It keeps its hash, parents, time, info and root, so `log`, `get_commit`, `merge_base` and generations read as before, with `Commit.expired` true. What needs its contents raises `ExpiredCommitError`: `snapshot`, `reset`, `diff`, `merge`, `apply`, `cherry_pick` and `revert`, and `branches.create` and `tags.create` at it. A worktree left behind at a commit that has since expired gets it from `commit()`; `refresh()` moves the worktree on.

**Contents don't come back.** The one exception is a transfer that sends the commit again whole, which fills it in.

**Expired history still syncs.** A commit whose contents have expired is sent as its records, so a branch with expired history can go to a store that has none of it. There it is expired too, which stamps that store v5. A store that has the commit whole keeps its contents. So devices can each expire on their own schedule, and one that keeps everything loses nothing by syncing with one that doesn't. A branch head never expires, so what is sent always ends at a whole commit. kvgit before 0.7 refuses a transfer that needs this: a history with expired commits, or a merge of work that began before the last sync. Update every device before one of them expires.

**Older kvgit is locked out.** To a kvgit before 0.6, an expired commit reads as one that holds nothing. The first commit to expire stamps the store [v5](#storage-versions), which those versions refuse to open. They look when they open a store and when they sweep it, so stop any that already have it open before the first `expire()`.

Like `gc()`, it is safe beside concurrent writers, removes in pieces, and takes orphans older than `min_age` as it goes. If it is interrupted, any later sweep finishes with the commits it had begun on.

### `deep=True` — reclaiming commit-less artifacts

`gc(deep=True)` does everything a routine sweep does and then scans the whole `kvgit:blob:`, `kvgit:keyset:` and `kvgit:chunk:` namespaces, deleting anything not reachable from a live commit. That scan reaches what no orphan keyset points at — leftovers from crashes and interrupted writes, and from stores swept by an earlier kvgit. Run it as an occasional maintenance pass; the routine sweep is the everyday one.

```python
repo.gc(deep=True)
```

Either kind waits for another sweep's lease by default; `wait=False` raises [`GcBusy`](#gcbusy) instead.

### The GC lease

A sweep deletes whatever it did not see live, so it is only correct if no commit it should have seen can appear between what it read and what it deletes. Every sweep establishes that itself rather than asking the caller to promise it. It marks without the lease, then removes in pieces, each under the lease and each after checking again for what landed since.

The lease lives in one reserved key, `__gc_lease__`, holding `{"owner": <opaque id>, "expires": <unix time>}`. Absent, expired, or bytes that do not decode all mean "no live lease"; any of those may be taken over by a CAS against exactly those bytes, so two sweeps racing the same dead lease cannot both win.

| Step | What happens |
|------|--------------|
| Version check | Refuse a store stamped with another layout than the one this code reads, *before* touching the lease key, so such a store comes out of the call with nothing written to it. |
| Read | Read the lease record. With `wait=False`, a live lease held by someone else raises [`GcBusy`](#gcbusy) now, before any work. |
| Mark | Without the lease: from in-flight markers, then branch heads, then young orphans, from added lists. A sweep that finds nothing to remove stops here, the lease untouched. |
| Acquire | For each piece, CAS the lease key. On a live lease held by someone else, wait it out — or, with `wait=False`, raise `GcBusy` — before the first piece; another sweep taking it before a later piece ends this one there, for that sweep to finish. |
| Check | Read in-flight markers, heads and the commit namespace again: a commit written since is live, so is any orphan it reaches, and what they hold leaves the removal. |
| Remove | One batch of deletes, conditional on our lease record: orphan roots first, then content, then commit records and lists. |
| Release | Between pieces, and in a `finally`: CAS our own bytes to an expired record carrying our owner id. A failed release means the lease was already reclaimed by someone else, and theirs is left alone. |

Writers hold up their end inside the store's own atomicity. Every path that writes something a sweep could delete — or that makes a commit reachable — reads the lease, waits while a live one is held, and then writes with a [`cas_many`](#compare-and-swap) that expects the lease key to still hold the bytes it read:

| Path | What it writes |
|------|----------------|
| `commit()` fast-forward and merge batches (and those of `merge()` / `apply()`) | Nodes, blobs, chunks, commit metadata, in-flight marker |
| the HEAD advance that publishes one | `__branch_head__<branch>`, its backup, and the in-flight markers' removal |
| `branches.create(name, at=...)` | `__branch_head__<name>` |
| `Worktree.reset(commit)` | `__branch_head__<branch>` and its backup |
| `tags.create(name, commit)` | `__branch_head__refs/tags/<name>` and `__tag_info__<name>` |
| corrupt-HEAD repair (`repair_head()`, and the retry inside a losing publish) | `__branch_head__<branch>` |

Every acquisition writes a fresh owner id and release writes an expired record rather than deleting the key, so bytes a writer read before a sweep can never match again: a sweep that starts after the read makes the write fail, and the writer waits and tries again. The head writes check their target commit exists and write the head against the same lease record, so `branches.create(at=...)`, `reset` and `tags.create` aimed at a commit a concurrent sweep collects report it gone rather than installing a head that names nothing.

`lease_ttl` (default 60 seconds) bounds what a crashed holder costs: writers wait out a lease's remaining term and no longer. A running sweep renews its lease whenever less than half of it is left, so the TTL needn't cover a piece, only the longest step between renewals (one batched read of the check, or one removal batch). A writer that finds a lease lapsed but never released (its sweep died, or stalled past it) releases it before writing; a stalled sweep then fails its next renewal or its removal, both conditional on the record it last wrote, and raises `GcBusy` having removed nothing more. The next sweep finishes the job from what the stopped one left: an orphan whose root is gone has its list's content removed with its records. A sweep that ran past its lease between renewals logs a warning at `kvgit.orphans` naming the overrun.

The price is small: writers wait out one piece of a removal at most, and never the marking.

### Commits between their write batch and their HEAD advance

A commit lands in two steps: the batch that writes its nodes, blobs, chunks and metadata, and — later — the write that publishes it as a branch HEAD, or the three-way merge that folds it into one. In between it is fully written and unreachable from every head.

So the batch also writes an in-flight marker, `__inflight__<commit>`, holding the time its protection lapses (`IN_FLIGHT_TTL`, 600 seconds), and the publishing write removes it in the same atomic step that moves HEAD. A sweep reads the markers *before* the branch heads: a commit published after its marker was read is under a head read later, and one published before has no marker to miss. So a commit in flight is marked live whatever `min_age` says, and a sweep never deletes a commit whose writer is about to publish it — or whose writer is still reading it back, as the merge path does.

A writer that abandons its attempt withdraws its markers, each only if it still holds the bytes that writer wrote (another writer producing the identical commit rewrites the key, and its protection stays); one that dies leaves them, and they lapse, after which the next sweep takes the commit like any other orphan. The publishing write also expects the lease record — the one its latest batch landed against, so the common case costs no extra read — which keeps a publish from landing between a piece's check and its removals. And it expects each marker to hold the bytes its writer wrote, so a writer that took longer than `IN_FLIGHT_TTL` to publish — whose marker lapsed and may have been reaped along with its commit — gets an error instead of a head over a commit that is gone.

**A writer that bypasses kvgit is still exposed**: a process editing the backend directly, or an older kvgit (which the storage version stamp locks out), can land writes a sweep never saw.

---

## KVStore

Abstract base class for storage backends. All values are `bytes`.

```python
from kvgit.kv.base import KVStore
```

| Method | Signature | Description |
|--------|-----------|-------------|
| `get` | `(key) -> bytes \| None` | Get value or None |
| `set` | `(key, value) -> None` | Set a value |
| `get_many` | `(keys)` or `(*keys) -> Mapping[str, bytes]` | Batch get; only existing keys |
| `set_many` | `(items)` or `(**kwargs) -> None` | Batch set |
| `keys` | `(prefix="") -> Iterable[str]` | All keys, or those starting with `prefix` |
| `items` | `() -> Iterable[tuple[str, bytes]]` | All key-value pairs |
| `__contains__` | `(key) -> bool` | Check existence |
| `remove` | `(key) -> None` | Remove (no-op if missing) |
| `remove_many` | `(keys)` or `(*keys) -> None` | Batch remove |
| `cas_many` | `(expected, writes, removes=()) -> bool` | Atomic conditional batch |
| `cas` | `(key, value, expected) -> bool` | One-key compare-and-swap (provided) |
| `clear` | `() -> None` | Remove all entries |

### Compare-and-swap

`cas_many(expected, writes, removes=())` applies `writes` and `removes` atomically if and only if every key in `expected` currently holds its value — `None` meaning "must not exist" — and returns `True`; otherwise it changes nothing and returns `False`. No other writer's change may land between the check and the write. This is the foundation of kvgit's concurrency: every commit batch expects the GC lease record, and every publish expects the branch HEAD while moving it, writing its backup and removing the commit's in-flight marker in one step.

`cas(key, value, expected)` is the one-key case, provided by the base class on top of `cas_many`.

When committing a chunked value, Python supplies every referenced chunk
to the conditional write. `Disk` and `Postgres` check for those immutable
chunks inside the transaction and write only missing bodies. SQLite holds
the write lock throughout. PostgreSQL locks matching rows for share in the
same round trip as the expectation checks, so a concurrent deletion must
wait. A retry checks again. Reuse assumes stored content matches its
content address and does not verify or repair existing chunks.

This optimization applies only to chunks identified by a committing codec.
Ordinary `cas_many` writes still replace values regardless of key prefix.
Backends can keep writing the complete mapping as before. The codec still
processes the whole value, and every reference remains visible to GC.

A backend implements `cas_many` with whatever multi-key atomicity it has: a lock (`Memory`), a SQLite transaction (`Disk`), a Postgres transaction (`Postgres`), or — outside kvgit — a Redis `MULTI`/`WATCH`, a DynamoDB transactional write. `keys(prefix)` lets a backend with an ordered index answer the sweep's and the branch listing's prefix scans without reading every key; `Memory` and `Disk` filter, `Postgres` scans an index range.

---

## Memory

In-memory `KVStore`. Thread-safe. No dependencies.

```python
from kvgit.kv.memory import Memory

store = Memory()
store.memory  # underlying dict, for debugging
```

---

## Disk

Persistent `KVStore` in one SQLite table, `kvgit.sqlite3` in a directory of its own. It needs only the standard library.

```python
from kvgit.kv.disk import Disk

store = Disk("/path/to/db")   # the directory, created if missing
```

Keys are an indexed `TEXT` primary key, so `keys(prefix)` reads only the keys under the prefix, and values are `BLOB`s of any size. The database runs in WAL mode, so readers never block the writer, and any number of processes may share the directory: every write is one transaction, and `cas_many` holds SQLite's write lock from its first read to its last write. Each thread uses its own connection; `close()` closes them all.

A directory holding a diskcache store (the layout this backend kept before 0.5) and no `kvgit.sqlite3` raises `StorageVersionError`. Copy it with no writer running:

```python
store = Disk.import_diskcache("/path/to/db")                  # beside the old files
store = Disk.import_diskcache("/path/to/db", "/path/to/new")  # into another directory
```

The import copies every key with its bytes, including the values diskcache kept in files of their own, and unpickles nothing: a key or value that isn't plain text and bytes, which kvgit never writes, refuses it with `ValueError`. It writes the database under a temporary name and links it into place whole, so a failed import leaves nothing that opens, and a store another process made at the destination meanwhile is left as it is. Imported beside them, the old files stay until you remove them: `cache.db` and diskcache's hex-named subdirectories. `FileExistsError` if the destination already holds a `Disk` store.

---

## Postgres

`KVStore` in one PostgreSQL table, for a store shared by processes on several machines. Requires `pip install kvgit[postgres]` (psycopg 3 and psycopg-pool) and PostgreSQL 11 or later.

```python
from kvgit import Repo
from kvgit.kv.postgres import Postgres

backend = Postgres("postgresql://app@db.internal/kvgit")        # table "kvgit"
backend = Postgres("dbname=kvgit", table="sessions", max_size=16)
repo = Repo(backend)
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `conninfo` | `""` | libpq connection string or URL (libpq environment variables apply). Ignored when `pool` is given. |
| `table` | `"kvgit"` | Table holding this store — lowercase letters, digits, underscores. Several stores may share a database. |
| `pool` | `None` | An existing `psycopg_pool.ConnectionPool` to draw from; its connections should be in autocommit mode. |
| `create` | `True` | Create the table if it does not exist. |
| `max_size` | `8` | Size of the pool the store opens when `pool` is not given. |
| `compression` | `"auto"` | TOAST compression for the value column of a **new** table. Accepts `"auto"`, `"default"`, `"lz4"` or `"pglz"`. |

For new tables, `"auto"` prefers LZ4 on PostgreSQL 14 or later when the server
was built with LZ4 support. Otherwise it uses the server default.
Use `"default"` to follow the server setting, or `"lz4"` or `"pglz"` to
request a particular method. An explicit LZ4 request fails if the server
cannot create the table with LZ4. PostgreSQL handles compression on disk.
The bytes kvgit reads and writes stay the same.

Opening an existing table leaves its settings alone, even with an explicit
method. With `create=False` kvgit skips table creation entirely.
To opt an existing store into LZ4, run the following once as the table
owner, substituting your table name. Choose a quiet time because
[`ALTER TABLE`](https://www.postgresql.org/docs/current/sql-altertable.html)
requires an exclusive lock. It leaves existing rows in place, so old and new
values can use different compression methods.

```sql
ALTER TABLE kvgit ALTER COLUMN v SET COMPRESSION lz4;
```

Use `SET COMPRESSION default` to follow the server setting again for future writes.

Keys are a `text COLLATE "C"` primary key, so `keys(prefix)` is an index range scan; values are `bytea`. Every method but `cas_many` is one statement on an autocommit connection — one round trip, atomic on its own — and batch writes go in key order, so concurrent batches upserting overlapping keys cannot deadlock.

`cas_many` is one transaction that locks every expected key with Postgres's own row locking, so no write to it — by any method, `set` and `remove` included — can land between the check and the batch. A key expected to hold a value is read `FOR UPDATE`; a key expected absent gets a placeholder row inserted, which a concurrent insert of the same key must wait on (and if the row already exists, the check fails). Then come the writes, and the removal of placeholders the batch does not write. The statements are pipelined, so a batch costs two round trips. A write Postgres aborts to break a deadlock is retried; one that fails otherwise is rolled back.

`close()` closes the pool if the store opened it; `drop()` drops the table.

---

## Composite

N-tier cache composing any number of `KVStore`s, ordered fastest first. The last tier is authoritative.

```python
from kvgit.kv.composite import Composite
from kvgit.kv.disk import Disk
from kvgit.kv.memory import Memory

store = Composite([Memory(), Disk("/path/to/db")])
```

| Operation | Behaviour |
|-----------|-----------|
| `get` / `get_many` / `__contains__` | Check L1, L2, ..., Ln in order; a hit at tier *i* populates L1..L(i-1). **Except for `__`-prefixed keys**, which are read from Ln only and never cached. |
| `set` / `set_many` / `remove` / `remove_many` / `clear` | Ln first (its failures propagate — durability is the contract), then the cache tiers. |
| `cas_many` / `cas` | Decided by Ln alone. On success the cache tiers take the writes, except `__`-prefixed keys, and the removals. |
| `keys` / `items` | Ln only. |

Tier failures that look operational (`OSError`, network errors) are logged at WARNING and the next tier is tried. `TypeError`, `AttributeError` and `AssertionError` are treated as programming bugs and propagate.

### Cache tiers serve only immutable, content-derived keys

A key starting with `__` names a value that changes under a fixed key — a branch head, its `__branch_head_prev__` backup, the `__kvgit_version__` stamp, the `__gc_lease__` record. Cached, those let a process keep serving state another process has already replaced: the worktree takes a `ConcurrencyError` on commit, calls `refresh()`, and reads the same stale head back out of L1, forever. So they are read from the authoritative tier alone.

Everything else is keyed by its own content — `kvgit:blob:<hash>`, `kvgit:keyset:<hash>`, `kvgit:chunk:<hash>`, and `<commit>:<key>` blobs from before v4 — so the same key always holds the same bytes and a hit at any tier is the right answer. Those are what the cache tiers are for, and they are the bulk of the reads. Commit metadata (`__commit_root__`, `__parent_commit__`, `__parent_gens__`, `__commit_time__`, `__info__`) is immutable too, but it is small and `__`-prefixed, so it rides the same read-through rule rather than earning an exception.
