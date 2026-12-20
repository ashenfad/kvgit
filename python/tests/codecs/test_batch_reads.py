"""Cold reads of append-heavy files through live and historical views."""

import pickle
from concurrent.futures import ThreadPoolExecutor

import pytest

from kvgit import Repo
from kvgit._store import CHUNK_PREFIX
from kvgit.codecs import AppendBytesCodec, compose
from kvgit.kv.memory import Memory

K = 1024


class Traced(Memory):
    def __init__(self):
        super().__init__()
        self.reads = []

    def get_many(self, *args):
        keys = list(self._normalize_keys(args))
        chunks = [k for k in keys if k.startswith(CHUNK_PREFIX)]
        if chunks:
            self.reads.append(chunks)
        return super().get_many(keys)


def seed(values):
    db = Traced()
    repo = Repo(db, codec=compose(AppendBytesCodec()))
    wt = repo.worktree("main", create=True)
    wt.update(values)
    wt.commit()
    return db, repo, wt


@pytest.mark.parametrize("snapshot", [False, True])
def test_shared_chunks_fetched_once_per_batch(snapshot):
    common = b"x" * (256 * K)
    values = {
        "first": common * 2 + b"first",
        "second": [common, b"s" * K, b"end"],
        "same": common * 2 + b"first",
        "plain": 123,
    }
    db, repo, wt = seed(values)
    view = repo.snapshot(commit=wt.head) if snapshot else wt
    assert view.get_many(*values, "missing", "first") == values
    assert len(db.reads) == 1
    assert len(db.reads[0]) == len(set(db.reads[0])) == 2
    if not snapshot:
        assert wt.cache.size_bytes >= 5 * len(common) + K
        assert wt.get_many(*values) == values
        assert len(db.reads) == 1


def test_pending_cached_and_deleted_keys_are_not_fetched():
    values = {letter: letter.encode() * K for letter in "abcde"}
    db, _, wt = seed(values)
    assert wt["a"] == values["a"]
    db.reads.clear()
    wt["b"] = b"changed"
    del wt["c"]
    assert wt.get_many(*values) == {k: wt[k] for k in "abde"}
    assert [len(batch) for batch in db.reads] == [2]


def test_plain_and_raw_reads_do_not_load_chunks():
    db, repo, wt = seed({"a": b"x" * K, "b": b"y" * K, "inline": b"abc"})
    snap = repo.snapshot(commit=wt.head)
    assert set(snap.raw.get_many("a", "b")) == {"a", "b"}
    assert snap.get_many("inline", "missing") == {"inline": b"abc"}
    assert wt.get_many("inline", "missing") == {"inline": b"abc"}
    assert not db.reads


def test_upgraded_reader_with_plain_encoder_batches_old_and_new_values():
    db, _, _ = seed({"a": b"a" * K, "b": b"b" * K})
    _, decode = compose(AppendBytesCodec())
    other = Repo(db, codec=(pickle.dumps, decode)).worktree("main")
    other["c"] = b"c" * K
    other.commit()
    assert other.get_many("a", "b", "c") == {k: k.encode() * K for k in "abc"}
    assert [len(batch) for batch in db.reads] == [2]


def test_parallel_reads_do_not_share_prefetched_chunks():
    values = {str(i): bytes([i]) * K for i in range(80)}
    _, repo, wt = seed(values)

    def read(i):
        view = repo.snapshot(commit=wt.head) if i % 2 else repo.worktree("main")
        keys = list(values)[i : i + 16]
        assert view.get_many(*keys) == {k: values[k] for k in keys}

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(read, range(64)))


@pytest.mark.parametrize("snapshot", [False, True])
def test_bounded_windows_and_oversized_value(monkeypatch, snapshot):
    # Make a window hold two distinct blocks. A single larger file
    # should take its usual single read, never several partial reads.
    monkeypatch.setattr("kvgit._codec._PREFETCH_BYTES", 2 * 256 * K)
    values = {str(i): bytes([i]) * K for i in range(6)}
    db, repo, wt = seed(values)
    view = repo.snapshot(commit=wt.head) if snapshot else wt
    assert view.get_many(*values) == values
    assert [len(batch) for batch in db.reads] == [2, 2, 2]

    values = {"large": b"l" * (7 * K), "small": b"s" * K}
    db, repo, wt = seed(values)
    view = repo.snapshot(commit=wt.head) if snapshot else wt
    assert view.get_many(*values) == values
    assert sorted(map(len, db.reads)) == [1, 3]


def test_missing_chunk_fails_and_is_not_cached_between_reads():
    values = {"a": b"a" * K, "b": b"b" * K}
    db, repo, wt = seed(values)
    snap = repo.snapshot(commit=wt.head)
    assert snap.get_many(*values) == values
    key = next(iter(db.keys(CHUNK_PREFIX)))
    raw = db.get(key)
    db.remove(key)
    with pytest.raises(KeyError):
        snap.get_many(*values)
    db.set(key, raw)
    assert snap.get_many(*values) == values
    assert [len(batch) for batch in db.reads] == [2, 2, 2]


def test_unlisted_chunk_falls_back_to_ordinary_read(monkeypatch):
    values = {k: k.encode() * K for k in "abc"}
    db, repo, wt = seed(values)
    snap = repo.snapshot(commit=wt.head)
    on_tree = snap._on_tree

    def lookup(op, **kwargs):
        rows = on_tree(op, **kwargs)
        if op == "wt_lookup":
            for k, meta in rows:
                if k == "c":
                    meta[2] = None
        return rows

    monkeypatch.setattr(snap, "_on_tree", lookup)
    assert snap.get_many(*values) == values
    assert sorted(map(len, db.reads)) == [1, 2]


def test_arbitrary_chunk_codec_does_not_prefetch():
    # A custom codec can own chunks of any size and read only a subset.
    def encode(value, sink):
        sink.put(value)
        return b"inline"

    def decode(raw, reader):
        return raw

    db = Traced()
    wt = Repo(db, codec=(encode, decode)).worktree("main", create=True)
    wt.update({"a": b"a", "b": b"b"})
    wt.commit()
    assert wt.get_many("a", "b") == {"a": b"inline", "b": b"inline"}
    assert not db.reads
