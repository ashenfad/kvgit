# Storage format (v4)

A kvgit store is a key-value store of bytes. This is everything kvgit
writes into it. Both packages read and write it byte for byte the same:
a store one writes, the other reads, and a commit either makes gets the
same hash in both. The rules live in the Rust core
(`crates/core/src/layout.rs`, `tree.rs`, `keyset.rs`, `commit.rs`); the
corpus (`corpus/`) pins them across both packages.

## Records

Every record is JSON as Python's `json.dumps(value, separators=(",", ":"))`
writes it: no spaces, ASCII escapes for anything outside ASCII, floats as
Python's `repr` writes them (`2.0`, `1e+16`, `1.7000000000000002`),
object keys in the order given. Where a hash covers JSON, its keys are
sorted (`sort_keys=True`).

## Keys

| Key | Holds |
|---|---|
| `__kvgit_version__` | The storage version stamp, `4`, or `5` once a commit has expired. |
| `__branch_head__<branch>` | The commit a branch's head names, as a JSON string. |
| `__branch_head_prev__<branch>` | The commit the head named before, written in the same batch as the head, so it always names a commit the head really held. |
| `__branch_head__refs/tags/<tag>` | The commit a tag names. A tag is a branch head under a reserved name that the branch API hides, so every kvgit, older ones included, walks it as a root. |
| `__tag_info__<tag>` | `{"time": <float>, "info": <object or null>}`, written with the tag. |
| `__commit_root__<commit>` | The commit's keyset root: a tree node's hash. |
| `__parent_commit__<commit>` | Its parents, a list, in order. The first is the head a merge landed on. |
| `__parent_gens__<commit>` | Each parent's generation, in the same order. Absent on commits written before v4 and on the root commit. |
| `__commit_time__<commit>` | Seconds since the epoch, a float. |
| `__info__<commit>` | The caller's info object, when given. |
| `__added__<commit>` | The commit's [added list](#added-lists), in binary. Absent on commits older kvgit wrote. |
| `__expired__<commit>` | The time (a float) of the sweep that [expired](#expiring) the commit. |
| `kvgit:keyset:<hash>` | A tree node, keyed by the SHA-256 of its bytes. |
| `kvgit:blob:<sha256>` | A value's bytes, keyed by the SHA-256 of those bytes. |
| `kvgit:chunk:<hash>` | A chunk of a chunked value (Python's scientific codec). |
| `<commit>:<key>` | A value written before v4, keyed by the commit that wrote it. Read, never written. |
| `__gc_lease__` | `{"owner": <string>, "expires": <float>}`: the lease a sweep holds while it removes. |
| `__inflight__<commit>` | The time (a float) a written, not yet published commit's protection lapses. |
| `__sync_head__<branch>` | The commit a branch last synced to, for remotes without an id. |
| `__sync_head_at__<branch>/<remote>` | The same for the remote with that id, both parts escaped as JavaScript's `encodeURIComponent` escapes them. |
| `__sync_mark__<branch>` | `true` while the branch syncs somewhere. |

## Generations

A commit's generation is 0 for a commit with no parents, else one more
than its highest parent's. A commit stores its parents' generations,
not its own, so a search that reads one record learns where each parent
falls. Searches visit commits highest generation first; history without
stored generations is walked whole.

## Keysets

A commit's keys live in a hash array mapped trie. Each node is JSON:

- a leaf, `{"items":{<key>:<entry>},"kind":"leaf"}`, holding up to 8
  entries;
- a branch, `{"children":{<hex digit>:<node hash>},"kind":"branch"}`,
  sending each key on by the next hex digit of the SHA-256 of the key.

Map keys are written in code-point order. A node is stored under
`kvgit:keyset:` and the SHA-256 of its bytes, so an unchanged subtree is
shared between commits by hash alone. The empty leaf,
`{"items":{},"kind":"leaf"}`, is never written; its hash,
`a01262f23a252767acf71bcd9d1ca8deca5fda1519228657ef7d44990698fd30`, is the
root of an empty keyset.

An entry is the JSON text `[<blob key>,<meta>]`, base64-encoded into the
leaf. The meta's fields are `size` (always), `created_at` (only on
entries written before v4, kept so they re-encode to their stored
bytes) and `chunks` (the chunk keys of a chunked value, only when
there are some), in that order.

## Commits

The root commit every branch starts from is
`821bf06b4dcb406ea508a4a992eadc22f29850cd` in every store: no parents, no
info, an empty keyset.

Any other commit's hash is the first 40 hex digits of the SHA-256 of

```
["kvgit/4", [<parent>, ...], <root>, <time>, <info or null>]
```

as JSON with sorted keys. It covers the parents in order, the keyset
root, the time (a float) and the info, so one hash names exactly one
root, and every `__commit_*__<hash>` key is written once and never
rewritten. Commits written before v4 carry hashes made another way;
they read, and a transfer refuses them.

## Added lists

A commit's added list names what it adds to the tree it was built on,
one of its parents' (its first parent's for a transferred commit, or
for one a sweep gave a list): the tree nodes it writes, and the blobs
and chunks of every entry it updates. That tree and the list together
name everything the commit's tree holds, so a sweep marks live content
from lists instead of walking trees. A list may name more than the
commit added, never less.

The bytes are a version byte, `1`, then three sections in turn (nodes,
blobs, chunks), each a LEB128 count and that many items, sorted and
without repeats. An item is a tag byte and its body: `0` and the 32
bytes of a SHA-256 digest, standing for 64 lowercase hex digits (after
`kvgit:blob:` in the blobs section); or `1`, a LEB128 length and that
many bytes of UTF-8, the name as it stands. Bytes that don't read as a
list, to the last byte, count as no list.

## Writing a commit

A commit lands in one conditional batch: its blobs, nodes, records and
added list, and an `__inflight__` marker, expecting the GC lease record
its writer read after waiting out any live lease. Publishing moves the head, writes
the backup and removes the marker in one more batch. A sweep that starts
between the two finds the marker and keeps the commit.

## Sweeping

A sweep marks without the lease. It reads the in-flight markers, then
the branch heads (tags included), then every commit's parents and added
list, and marks what is held by the commits those reach and by commits
younger than its `min_age`: from their lists, walking the tree only of
a commit without one, or with a parent that isn't whole. What orphan commits held beyond that goes, with
their records and lists.

A live commit without a list, its tree not empty, is given one: what
its tree holds beyond its first parent's, by the rules above. Each
sweep gives as many as it can in about half a second, in batches of
512, so a store older kvgit wrote gets its lists over a few sweeps.
These writes need no lease: a list only adds marks.

It removes in pieces, each under `__gc_lease__`, and gives the lease up
between them. Every write a sweep must see expects the lease record, so
none lands during a piece. Before each piece the sweep reads markers,
heads and commits again: a commit written since is live, as is any
orphan it reaches, and what they hold stays. Roots go first, then
content, then records and lists, so a sweep that stops partway leaves
lists for the next one to finish from. A sweep with nothing to remove
never takes the lease. Lease and marker times are always wall-clock
seconds.

## Expiring

A sweep can also take the contents of live commits and keep their
records. Each such commit has an `__expired__` record, which lands
before anything it held goes. A commit with one holds nothing: it marks
nothing in a sweep, no head or tag is put at it, and nothing is built on
it. Every write that lands a commit expects the commits whose trees it
draws on to be there and to have no such record.

An expired commit's added list stays until everything it alone held is
gone, and the nodes of expired trees go children first, after the values
they lead to. So a commit with both an `__expired__` record and a list is
one a sweep stopped part way through, and what is left of its tree can
be walked from its root; any later sweep does that, and removes the list
last. A commit expiring without a list is given an empty one with its
record.

A commit written again whole by a transfer lands in full, and the write
that lands it removes the record. One sent as records alone lands with an
`__expired__` record and no added list, only where the store lacks it.

A transfer may measure a commit's changes from another commit than its
first parent. Its added list then names its whole tree: the list is of
what it holds beyond its first parent, and the two may share little that
the changes would show.

## Versions

The store is stamped 5 before the first `__expired__` record lands.
Nothing else tells 5 from 4, and code that reads one reads both.

A store stamped with any version other than those, or with branches and no
stamp, is refused, by every handle and every sweep, and nothing is
written to it. A fresh store is stamped 4 when it is opened. Stores
written by kvgit 0.3 read once their stamp is raised to 4, which kvgit
0.4's first commit to a store does; nothing they hold is rewritten.

Added lists change no version. A commit without one, as older kvgit
writes them, is walked until a sweep gives it one, and a list an older
sweep leaves behind with its commit gone is removed by the next sweep.
