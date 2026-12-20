"""What every ``KVStore`` owes kvgit beyond reads and writes.

``cas_many`` and ``keys(prefix)`` are run against each backend that can
run here — Postgres when a server answers at ``KVGIT_POSTGRES_DSN``
(default ``dbname=kvgit_test``).
"""

import os
import threading
import uuid

import pytest

from kvgit import Repo
from kvgit._store import CHUNK_PREFIX
from kvgit.codecs._hash import hash_bytes
from kvgit.kv.base import _ChunkWrites, prefix_upper_bound
from kvgit.kv.composite import Composite
from kvgit.kv.disk import Disk
from kvgit.kv.memory import Memory

POSTGRES_DSN = os.environ.get("KVGIT_POSTGRES_DSN", "dbname=kvgit_test")


def _postgres_unavailable() -> str | None:
    """Why the Postgres cases cannot run here, or None if they can."""
    try:
        import psycopg
    except ImportError:
        return "psycopg is not installed (kvgit[postgres])"
    try:
        psycopg.connect(POSTGRES_DSN, connect_timeout=2).close()
    except psycopg.OperationalError:
        return f"no Postgres at {POSTGRES_DSN!r}"
    return None


_WHY_NOT_POSTGRES = _postgres_unavailable()
needs_postgres = pytest.mark.skipif(
    _WHY_NOT_POSTGRES is not None, reason=_WHY_NOT_POSTGRES or ""
)


@pytest.fixture(
    params=[
        "memory",
        "disk",
        "composite-memory",
        "composite-disk",
        pytest.param("postgres", marks=needs_postgres),
    ]
)
def store(request, tmp_path):
    kind = request.param
    if kind == "postgres":
        from kvgit.kv.postgres import Postgres

        pg = Postgres(POSTGRES_DSN, table="t_" + uuid.uuid4().hex[:12])
        yield pg
        pg.drop()
        pg.close()
    elif kind == "memory":
        yield Memory()
    elif kind == "disk":
        disk = Disk(str(tmp_path / "store"))
        yield disk
        disk.close()
    elif kind == "composite-memory":
        yield Composite([Memory(), Memory()])
    else:
        disk = Disk(str(tmp_path / "store"))
        yield Composite([Memory(), disk])
        disk.close()


def test_chunk_reuse_is_a_hint_only_for_codec_writes(store):
    chunk = CHUNK_PREFIX + hash_bytes(b"first")
    assert store.cas_many({}, {chunk: b"first"})
    assert store.cas_many({chunk: b"first"}, {chunk: b"replacement"})
    assert store.get(chunk) == b"replacement"


def test_chunk_batch_preserves_cas_semantics(store):
    a, b = (CHUNK_PREFIX + hash_bytes(v) for v in (b"one", b"two"))
    store.set_many({a: b"one", "head": b"old", "gone": b"x"})
    writes = _ChunkWrites({a: b"one", b: b"two", "head": b"new"}, [a, b])
    assert not store.cas_many({"head": b"stale"}, writes, ["gone"])
    assert store.get_many(a, b, "head", "gone") == {
        a: b"one",
        "head": b"old",
        "gone": b"x",
    }
    with pytest.raises(ValueError):
        store.cas_many({}, writes, [a])
    assert store.cas_many({"head": b"old", b: None}, writes, ["gone"])
    assert store.get_many(a, b, "head", "gone") == writes
    assert writes[a] == b"one"  # The caller's batch is intact for retries.


def test_sweep_between_preparing_chunks_and_landing_retries_with_bytes(
    store, monkeypatch
):
    def encode(value, sink):
        return sink.put(value).encode()

    def decode(blob, reader):
        return reader.get(blob.decode())

    repo = Repo(store, codec=(encode, decode))
    wt = repo.worktree("writer", create=True)
    wt["file"] = b"original"
    wt.commit()
    # A sweep can still take this chunk until the commit batch lands.
    payload = b"previously unreferenced"
    key = CHUNK_PREFIX + hash_bytes(payload)
    store.set(key, payload)
    cas = store.cas_many
    attempts = []

    def sweep_once(expected, writes, removes=()):
        if key not in writes:
            return cas(expected, writes, removes)
        assert isinstance(writes, _ChunkWrites) and key in writes.chunks
        assert writes[key] == payload
        if not attempts:
            Repo(store).gc(deep=True, min_age=0)
            assert store.get(key) is None
        applied = cas(expected, writes, removes)
        attempts.append(applied)
        return applied

    monkeypatch.setattr(store, "cas_many", sweep_once)
    wt["file"] = payload
    wt.commit()
    assert attempts == [False, True]
    repo.gc(deep=True, min_age=0)
    assert store.get(key) == payload
    assert repo.snapshot(commit=wt.head)["file"] == payload


class TestCasMany:
    def test_applies_when_every_expectation_holds(self, store):
        store.set_many({"a": b"1", "gone": b"x"})
        assert store.cas_many(
            {"a": b"1", "absent": None}, {"b": b"2", "c": b"3"}, ["gone"]
        )
        assert store.get_many("a", "b", "c", "gone") == {
            "a": b"1",
            "b": b"2",
            "c": b"3",
        }

    def test_applies_nothing_when_any_expectation_fails(self, store):
        store.set_many({"a": b"1", "keep": b"x"})
        assert not store.cas_many({"a": b"1", "keep": b"other"}, {"b": b"2"}, ["a"])
        assert not store.cas_many({"a": b"1", "absent": b"y"}, {"b": b"2"}, ["a"])
        assert not store.cas_many({"a": None}, {"b": b"2"})
        assert store.get_many("a", "b", "keep") == {"a": b"1", "keep": b"x"}

    def test_an_expected_key_may_be_rewritten(self, store):
        assert store.cas_many({"k": None}, {"k": b"1"})
        assert store.cas_many({"k": b"1"}, {"k": b"2"})
        assert not store.cas_many({"k": b"1"}, {"k": b"3"})
        assert store.get("k") == b"2"

    def test_no_expectations_is_an_atomic_batch(self, store):
        assert store.cas_many({}, {"a": b"1"}, ["missing"])
        assert store.get("a") == b"1"

    def test_rejects_non_bytes_and_a_key_both_written_and_removed(self, store):
        with pytest.raises(TypeError, match="Expected bytes"):
            store.cas_many({}, {"a": "str"})  # type: ignore[dict-item]
        with pytest.raises(ValueError, match="both written and removed"):
            store.cas_many({}, {"a": b"1"}, ["a"])
        assert store.get("a") is None

    def test_cas_is_the_one_key_case(self, store):
        assert store.cas("k", b"1", None)
        assert not store.cas("k", b"2", None)
        assert store.cas("k", b"2", b"1")
        assert store.get("k") == b"2"

    def test_concurrent_writers_each_land_exactly_once(self, store):
        store.set("n", b"0")

        def bump():
            done = 0
            while done < 50:
                cur = store.get("n")
                nxt = str(int(cur) + 1).encode()
                if store.cas_many({"n": cur}, {"n": nxt, f"seen/{nxt.decode()}": b""}):
                    done += 1

        threads = [threading.Thread(target=bump) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert store.get("n") == b"200"
        assert len(list(store.keys("seen/"))) == 200


class TestKeysByPrefix:
    def test_prefix_selects_exactly_the_keys_under_it(self, store):
        store.set_many(
            {
                "__branch_head__main": b"",
                "__branch_head__dev": b"",
                "__branch_head_prev__main": b"",
                "__branch_heae": b"",
                "kvgit:blob:ab": b"",
                "x": b"",
            }
        )
        assert sorted(store.keys("__branch_head__")) == [
            "__branch_head__dev",
            "__branch_head__main",
        ]
        assert list(store.keys("kvgit:blob:")) == ["kvgit:blob:ab"]
        assert list(store.keys("nothing-here")) == []
        assert len(list(store.keys())) == 6
        assert sorted(store.keys("")) == sorted(store.keys())

    def test_non_ascii_prefixes(self, store):
        store.set_many({"é/a": b"", "é/b": b"", "ê": b"", "e": b"", "🔑/x": b""})
        assert sorted(store.keys("é/")) == ["é/a", "é/b"]
        assert list(store.keys("🔑")) == ["🔑/x"]

    def test_prefixes_ending_at_the_last_code_point(self, store):
        top = chr(0x10FFFF)
        store.set_many(
            {f"a{top}": b"", f"a{top}x": b"", "b": b"", top: b"", f"{top}y": b""}
        )
        assert sorted(store.keys(f"a{top}")) == [f"a{top}", f"a{top}x"]
        assert sorted(store.keys(top)) == [top, f"{top}y"]


def test_prefix_bounds_carry_past_the_last_code_point():
    top = chr(0x10FFFF)
    assert prefix_upper_bound("ab") == "ac"
    assert prefix_upper_bound("a" + top) == "b"
    assert prefix_upper_bound(top + top) is None
    assert prefix_upper_bound("a퟿") == "a"
