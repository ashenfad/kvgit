# Design

kvgit is one Rust core under two packages: `kvgit` on PyPI and
`@agex-ts/kvgit` on npm. This document says what the core owns, where
each package takes over, and why. The details live elsewhere:

- [Storage format](storage.md): every key kvgit writes.
- [The request protocol](protocol.md): how a host drives the core.
- [GitHub sync](github-sync.md): the format TypeScript's GitHub
  transport writes.
- [The corpus](../corpus/README.md): the scenarios every
  implementation runs.
- [Benchmarks](../bench/README.md): the numbers behind the choices
  below.

## Why one core

Both packages share a store format byte for byte, the same API shape
(one synchronous, one async), the same merge rules and the same GC
lease protocol. Kept as two implementations, every change landed twice,
and the changes that recurred were the subtle ones: conditional
deletes, `on_moved`, the lease, head recovery, publishing a head with
its backup. Golden fixtures pinned the bytes, but nothing pinned the
protocol except two test suites written separately.

With one core the protocol is one piece of code, and a store either
package writes, the other reads, with the same commit hashes. It also
makes Python faster where pure Python was slowest: building and walking
the tree, and sweeping.

## The core and the hosts

The core (`crates/core`) owns everything that is bytes or protocol:

- **Encoding:** canonical JSON as Python's `json.dumps` writes it
  (ASCII escapes, Python's float repr), SHA-256, layout keys.
- **The tree:** HAMT nodes, keyset entries, lookups, updates, the
  structural diff, the walk a sweep marks with.
- **Commits:** records, the commit hash, generations, merge bases,
  ancestry.
- **Refs:** branch and tag names, creation, conditional deletion, tag
  records.
- **Heads:** resolving HEAD and its backup, the caller's recoverer,
  `repair_head`, the commit-scan recoverer.
- **Merging:** picking a rule (exact key, longest prefix, default),
  three-way resolution, fast-forward, `apply` with its cherry-pick and
  revert forms, `post_check`, and the line-oriented text merge.
- **The write protocol:** waiting out a live sweep, landing a commit's
  batch with its in-flight marker, publishing the head with its backup
  in one write, the lost-race merge, `on_moved="raise"`.
- **GC:** the lease, mark and sweep, the deep scan.
- **The content cache:** write-once records (tree nodes, commits) kept
  in memory, bounded in bytes, emptied when the lease record changes.
- **Sync:** a commit's wire form, the walk that produces it, the replay
  that checks every hash before writing, sync heads, and each pull's
  and push's decisions.

Each host (`crates/py` with `python/kvgit`, `crates/wasm` with `ts/`)
owns:

- **Backends.** Python: memory, disk, PostgreSQL and composite.
  TypeScript: memory, IndexedDB and SQLite.
- **Values:** a blob's bytes, and hashing them to the blob's key.
- **Codecs.** Python: pickle, bytes, and chunked numpy and pandas.
  TypeScript: bytes, JSON and CBOR. The core sees only blob keys and,
  for chunked values, the chunk references a codec reports.
- **Merge functions over decoded values,** which the core calls back.
- **The value cache:** decoded values a worktree has read, bounded in
  bytes.
- **The public API:** `Repo`, `Worktree`, `Snapshot`, branches, tags,
  errors, `open()`.
- **Transport:** TypeScript's `PackRemote` over GitHub and its fake.
- **Time and waiting:** the clock, sleeping, cancellation.

## Repository layout

```
Cargo.toml        the Rust workspace, whose version both packages take
crates/core/      kvgit-core: no I/O, no host dependencies
crates/py/        PyO3 bindings, built as kvgit._core
crates/wasm/      wasm-bindgen bindings
python/kvgit/     the Python package (python/tests/ beside it)
pyproject.toml    maturin, with python-source = "python"
ts/               @agex-ts/kvgit, a standalone pnpm package
corpus/           scenarios every implementation runs
bench/            benchmarks and recorded numbers
docs/
```

`pyproject.toml` sits at the root, so `uv sync` and `uv run pytest` work
from there; its `[tool.uv] cache-keys` list the Rust sources, so uv
rebuilds the extension when they change.

## Driving the core

The core never touches a store, a clock or a thread. An operation is a
machine the host drives: the core hands back a request (read these
keys, scan this prefix, write this batch if these keys still hold these
values, wait, run this merge function, recover this head), the host
performs it and resumes the operation with the answer, until it ends.
The protocol has the details.

Why requests, rather than the core calling a store interface:

- **One core serves a synchronous host and an async one.** Python's
  driver blocks on each request and TypeScript's awaits it. Nothing
  blocks across the wasm boundary, and the core needs no async runtime.
- **The host keeps control of I/O:** batching, transactions,
  cancellation, and what a backend does with each request.
- **Interleavings are testable.** A test drives two machines over one
  in-memory store and chooses which advances next, so a race that would
  need threads and luck to hit is one scenario in the corpus.

The cost is one boundary crossing per request. Requests are batched (a
tree level per read, one conditional batch per write), so a commit
makes a handful of crossings.

Inside the core, operations are ordinary sequential code against a
request channel, polled by a small executor that surfaces each pending
request to the binding. The protocol reads as straight-line code rather
than state tables, and runs the same in wasm.

Every resume carries the host's wall clock, which lease and in-flight
expiries use. Commit and tag times come from a clock the caller can
replace (`now` on `Repo`). The lease owner's id comes from the host, so
the core needs no random source.

## Values stay in the host

Values don't cross the boundary. The core deals in blob keys, sizes and
chunk references, and the host reads and writes the bytes:

- **Writing:** the host encodes a value, hashes it and hands the core
  the key and size; when the core's batch names that blob, the host
  supplies the bytes it holds.
- **Reading:** the core resolves a key to its entry, and the host
  fetches the blob in its own batched read.
- **Merging:** a merge request names the three sides by blob key; the
  host decodes them, runs the rule, and replies with the result's key
  and size.

The built-in text merge is the one place value bytes enter the core,
and only for the keys it merges. This matters for large values: kvsql
stores database snapshots as 8 MB chunks, and copying each into wasm
memory and back would cost more than the commit it belongs to.

## Worktrees

A worktree is a root plus its pending changes, and reads go through the
repository's content cache, which holds tree nodes. Opening one costs a
single read whatever the keyset's size, and a commit rewrites only the
paths it changes.

Walking the tree for every listing is too slow for a large keyset (the
world keeps one key per file), so a worktree also keeps a key index, a
cache over the same model:

- The first `keys()`, listing or iteration builds it in one walk.
  Nothing builds it on open, so a worktree that never lists never pays
  for it.
- It holds the sorted keys and nothing else. Pending changes are
  values, so they stay with the host, which lays them over the index.
- A commit or merge carries it to the new root with its own changes.
  Moving to a root the worktree didn't write (a checkout, a refresh, a
  reset) updates it by a structural diff of the two roots, which reads
  only the subtrees that differ.
- A lookup is a tree path through the cache; the index only answers
  that a key is absent, without a read.

TypeScript's `lazy` option, which chose between this and a worktree
that held its whole keyset, is accepted and does nothing.

## Older stores

The format is storage v4. Raising a store to v4 rewrote nothing, so a
store stamped v4 can still hold objects written before it, and the core
reads them as stored:

- **Blob pointers of the form `<commit>:<key>`** read like any other
  pointer.
- **Entries carrying `created_at`** are read and written back with it,
  so an untouched subtree re-encodes to the bytes it was stored as. No
  new entry gets one.
- **Commits without generations** are read; a search that reaches one
  walks the whole history below it.
- **Parents stored as a bare string** read as a one-parent list.

A store stamped v2 or v3 is refused; one commit under kvgit 0.4.x
raises its stamp. No release rewrites old history, and none needs to.

Pre-v4 history doesn't sync. A replay recomputes every commit's hash by
v4's formula and refuses a commit whose hash differs, and a pre-v4
commit carries a hash made another way.

## The public API

Each package keeps an API native to its language: Python synchronous
and dict-like, TypeScript async. Where the two differed without reason,
they match: `now` on `Repo`, the commit-scan recoverer, a byte-bounded
value cache, `Namespaced` as a wrapper over a worktree. The engine
layer isn't public in either.

Python's three-way resolve over caller-named values is `Repo.resolve`,
beside `Repo.merge_rule`, running the core's resolve. A resolve writes
nothing, so chunk-aware codecs encode its values as merge output.

`SequenceMatcher` stays in TypeScript's exports as TypeScript's own.
The core's matcher runs without difflib's autojunk heuristic, while the
world's diffs follow Python's default, which uses it.

Every public change is listed in the CHANGELOG, with a Breaking prefix
where it breaks.

## Errors

The core reports errors as kinds with fields (`BranchMoved { branch,
base, head }`, `MergeConflict { keys, errors }`, `GcBusy { owner,
expires_in }`, and so on). Each host maps them to the exception classes
it exports, with the same names in both languages. An exception raised
by a host callback (a merge function, a recoverer) passes through the
core and is re-raised as the error the API documents; a merge
function's failure files its key as a conflict.

## Not in scope

- **Changing the storage format.** Stores stay v4, and a commit keeps
  its hash whichever package made it.
- **An async Python API.** The core makes one possible; nothing needs
  it yet.
- **A Pyodide build of the Python package.** Python in a browser
  reaches versioned state through the TypeScript package rather than by
  opening a store itself.
- **A Python sync transport.** Python has the core's sync primitives,
  a reference remote, and pull and push, all internal (`kvgit._sync`)
  until a Python transport wants them.

## Python's disk backend

`Disk` keeps a store in one SQLite table: a conditional batch is one
transaction, and a sweep's prefix scans are index ranges (the
benchmarks' "On disk" has the difference from the diskcache layout it
replaced). `Disk.import_diskcache` copies an older diskcache store into
a new one, key for key with its bytes, and unpickles nothing: kvgit
never writes anything but text keys and byte values, so the import
refuses anything else rather than running it.

## Toolchain and distribution

- **Rust:** stable, edition 2024, with few dependencies. The canonical
  JSON writer is kvgit's own, since it must match Python's byte for
  byte.
- **Python:** maturin builds `abi3` wheels for CPython 3.10 and later on
  Linux (x86_64 and aarch64, glibc and musl), macOS (arm64 and x86_64)
  and Windows, so `pip install kvgit` needs no compiler on those. The
  sdist needs a Rust toolchain.
- **TypeScript:** wasm-bindgen, with the module's bytes inlined in the
  package, so no bundler or server has to resolve a `.wasm` URL. It
  loads under Node 22 and in browser builds, in the main thread and in
  workers. `Repo.open` loads it, so callers see no extra step;
  `loadCore()` loads it ahead of time.
- **Versions:** both packages release together under one version
  number, the Cargo workspace's, from one tag.
- **Changelog:** one `CHANGELOG.md` at the root, entries marked by
  package where they differ.

## Testing

- **The corpus** is the shared specification: scenarios as data, each
  an initial store, a script of operations by named actors, and the
  expected results and final store bytes. Each package runs it through
  its public API; the core runs the commit scenarios over an in-memory
  store with full control of interleaving.
- **Each package's suite** tests its public API. The engine's internals
  are tested in Rust or by corpus scenarios.
- **Benchmarks** (`bench/`) run the same workloads in both packages,
  with recorded numbers to measure a change against.

## Working across repositories

agex-ts (`world`, `kvsql`, `agex-ts`), agex-studio and nontainer depend
on the published packages. Developing against a local checkout uses a
pnpm `link:` in TypeScript and a local path in Python, neither
committed, and a change that spans kvgit and a consumer lands as two
PRs, kvgit's released first.

## Open questions

- **Python's composite backend** caches mutable keys per tier and has
  been a source of stale-HEAD bugs. Whether the content cache now covers
  its purpose is worth asking.
