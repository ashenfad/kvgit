"""Compare disposable indexes with authoritative keyset walks."""

import random

import pytest
from support import fork, worktree

import kvgit
from kvgit import Repo, _prefix
from kvgit.kv.memory import Memory


def test_default_writes_no_index_and_matches_sorted_union():
    wt = kvgit.open()
    wt.update({"a": 1, "aa": 2, "zzz": 3, "β": 4})
    wt.commit()
    assert wt.keys_with_prefix("β", "aa", "a") == ["a", "aa", "β"]
    assert not list(wt.repo.store.keys(_prefix._NAMESPACE))


def test_namespaced_direct_children_only():
    for mapping in ({}, kvgit.open(key_index=True)):
        mapping.update({"a/p": 1, "a/prefix": 2, "a/p/key": 3, "ab/p": 4})
        ns = kvgit.Namespaced(mapping, "a")
        assert ns.keys_with_prefix("p", "pre") == ["p", "prefix"]
        assert ns.keys_with_prefix() == []


def test_overlay_snapshot_refresh_merge_and_partial_commit():
    wt = worktree(key_index=True)
    wt.update({"p/a": 1, "p/b": 2, "other": 0})
    wt.commit()
    base = wt.head
    snap = wt.repo.snapshot(commit=base)
    assert snap.keys_with_prefix("p/") == ["p/a", "p/b"]
    child = fork(wt, "child")
    old = wt.repo.worktree("main")
    del wt["p/a"]
    wt["p/c"] = 3
    assert wt.keys_with_prefix("p/") == ["p/b", "p/c"]
    wt.commit(keys=["p/a"])
    assert wt.repo.snapshot(commit=wt.head).keys_with_prefix("p/") == ["p/b"]
    wt.discard()
    child["p/d"] = 4
    child.commit()
    wt.merge(commit=child.head)
    assert wt.keys_with_prefix("p/") == ["p/b", "p/d"]
    assert old.keys_with_prefix("p/") == ["p/a", "p/b"]
    old.refresh()
    assert old.keys_with_prefix("p/") == ["p/b", "p/d"]
    assert snap.raw.keys_with_prefix("p/") == ["p/a", "p/b"]
    wt.reset(base)
    assert wt.keys_with_prefix("p/") == ["p/a", "p/b"]


def test_reopen_skips_walk_and_overwrite_reuses_every_page(monkeypatch):
    wt = worktree(key_index=True)
    wt.update({f"k{i}": i for i in range(512)})
    wt.commit()
    db = wt.repo.store
    assert not list(db.keys(_prefix._NAMESPACE))
    assert wt.keys_with_prefix("k200") == ["k200"]
    pages = set(db.keys(_prefix._PAGE))
    assert pages
    fresh = Repo(db, key_index=True).worktree("main")
    monkeypatch.setattr(fresh._engine, "keys", lambda: pytest.fail("full walk"))
    assert fresh.keys_with_prefix("k200") == ["k200"]
    fresh["k200"] = 55
    fresh.commit()
    assert fresh.keys_with_prefix("k200") == ["k200"]
    assert set(db.keys(_prefix._PAGE)) == pages
    fresh["k200.1"] = 2
    fresh.commit()
    assert fresh.keys_with_prefix("k200") == ["k200", "k200.1"]
    assert 0 < len(set(db.keys(_prefix._PAGE)) - pages) < len(pages)


@pytest.mark.parametrize("damage", ["delete", "truncate", "root"])
def test_incomplete_index_falls_back_and_repairs(damage):
    wt = worktree(key_index=True)
    wt.update({f"dir/{i}": i for i in range(500)})
    wt.commit()
    expected = sorted(wt.keys())
    assert wt.keys_with_prefix("dir/") == expected
    db = wt.repo.store
    if damage == "delete":
        db.remove(next(iter(db.keys(_prefix._PAGE))))
    elif damage == "truncate":
        db.set(next(iter(db.keys(_prefix._PAGE))), b"[]")
    else:
        db.set(next(iter(db.keys(_prefix._ROOT))), b"oops")
    assert (
        Repo(db, key_index=True).worktree("main").keys_with_prefix("dir/") == expected
    )
    wt.repo.clear_key_index()
    assert not list(db.keys(_prefix._NAMESPACE))
    assert sorted(wt.keys()) == expected


def test_optional_store_failure_is_a_scan(monkeypatch):
    wt = worktree(key_index=True)
    wt["file"] = 1
    wt.commit()
    db = wt.repo.store
    original = db.set_many

    def reject(records, *args, **kwargs):
        if any(k.startswith(_prefix._NAMESPACE) for k in records):
            raise OSError("read-only index")
        return original(records, *args, **kwargs)

    monkeypatch.setattr(db, "set_many", reject)
    assert wt.keys_with_prefix("f") == ["file"]
    assert not list(db.keys(_prefix._PAGE))


def test_mixed_writers_and_gc():
    db = Memory()
    a = worktree(db, key_index=True, now=lambda: 123.0)
    b = worktree(now=lambda: 123.0)
    for w in (a, b):
        w["hi"] = 1
        w.commit()
    assert a.keys_with_prefix("h") == ["hi"]
    assert a.head == b.head
    old = Repo(db).worktree("main")
    old["hey"] = 2
    old.commit()
    old.repo.gc(deep=True)
    a.refresh()
    assert a.keys_with_prefix("h") == ["hey", "hi"]


def test_many_splits_deletes_and_unicode_ranges(monkeypatch):
    monkeypatch.setattr(_prefix, "_FANOUT", 5)
    rng = random.Random(69)
    wt = worktree(key_index=True)
    universe = [
        f"{p}/{i}"
        for p in ("a", "ac", "z", "ह", "🌲", chr(0x10FFFF))
        for i in range(18)
    ]
    assert wt.keys_with_prefix("a") == []
    for _ in range(30):
        for name in rng.sample(universe, 15):
            if name in wt:
                del wt[name]
            else:
                wt[name] = 1
        wt.commit()
        for prefixes in (
            ("a", "ac", "z"),
            ("ह", "🌲"),
            (chr(0x10FFFF),),
            ("",),
            (),
            ("q",),
        ):
            assert wt.keys_with_prefix(*prefixes) == sorted(
                k for k in wt.keys() if k.startswith(prefixes)
            )
    for key in wt.keys():
        del wt[key]
    wt.commit()
    assert wt.keys_with_prefix("a") == []
