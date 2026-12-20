# Ordered key index prototype

The Python API is opt-in. Use a disposable copy of the backend for experiments.
This branch keeps the package version of its base. Install from the branch in a
fresh environment. Building kvgit from source needs a Rust toolchain.

```python
import kvgit

wt = kvgit.open("memory", key_index=True)
wt.update({"src/a": 1, "src-old/b": 2, "test/a": 3})
wt.commit()
assert wt.keys_with_prefix("src/", "test/") == ["src/a", "test/a"]
snapshot = wt.repo.snapshot(commit=wt.head)
del wt["src/a"]
assert wt.keys_with_prefix("src/") == []
assert snapshot.keys_with_prefix("src/") == ["src/a"]
wt.repo.clear_key_index()
```

`Repo(backend, key_index=True)` and `repo.key_index = True` enable the
same behavior. Worktrees include pending additions and exclude pending
deletions. Snapshots stay pinned. Prefixes are literal strings, combined
as a sorted union. Zero prefixes match nothing. The empty string matches
everything and takes the ordinary walk. With the option off, the API filters
the existing keys in memory and never writes the index.

## Costs and compatibility

- Opening, forking and committing do no extra index work. The first nonempty
  prefix query on an unindexed history walks the whole keyset and builds
  sorted pages. It can cost more than a single filtered walk. Prewarm with
  a representative prefix query after seeding the store.
- The optional records use `kvgit:ordered:v1:` in the same backend. Pointers
  bind a keyset root to an ordered tree of immutable pages. Leaves hold up
  to 128 key names and branches hold upper bounds and child digests.
  Queries batch reads by tree depth. Value bytes stay in the original tree.
- On a new root, the first query searches up to eight first parents for
  an indexed root. A structural diff from there to the actual target handles
  merges, partial commits and older writers. Only changed key membership
  rewrites pages. Pure overwrites add a pointer. A longer gap may rebuild.
- No change to the Rust core, TypeScript client, v4 commit hashes, storage
  stamp or sync protocol. Derived records are local to the backend. A
  missing pointer, missing page or checksum failure falls back to the
  authoritative keyset. Cache writes may occur on snapshot reads too.
  The cache assumes trusted storage, just like the repository.
- Prototype limit: pages can retain historical key names and consume space
  after normal or deep GC. Use `repo.clear_key_index()` with prefix readers
  paused to purge all versions. It leaves commits and user data intact.
  Automatic reclamation, coalescing sparse pages after deletion and
  chunking very large initial builds remain open work.

Run `python -m pytest python/tests/test_prefix.py` after installing the
branch. The [MonkeyFS experiment](https://github.com/ashenfad/monkeyfs/blob/prototype/scoped-listings/docs/scoped-listings.md)
exercises both branches together.
