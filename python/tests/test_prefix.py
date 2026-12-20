"""Compare native key ranges with the visible mapping."""

import random

from support import fork, worktree

import kvgit


def test_ranges_share_the_index_and_leave_store_untouched(monkeypatch):
    wt = worktree()
    wt.update({"a": 1, "aa": 2, "ab": 3, "aaa": 4, "zzz": 5, "β": 6})
    wt.commit()
    db = wt.repo.store
    before = dict(db.items())
    fresh = kvgit.Repo(db, cache_bytes=0).worktree("main")
    assert fresh.keys_with_prefix("β", "aa", "a", "a", "ab") == [
        "a",
        "aa",
        "aaa",
        "ab",
        "β",
    ]
    assert dict(db.items()) == before

    def unexpected(*args, **kwargs):
        raise AssertionError("warm listing touched the backend")

    monkeypatch.setattr(db, "get", unexpected)
    monkeypatch.setattr(db, "get_many", unexpected)
    assert fresh.keys_with_prefix("a", "aaa") == ["a", "aa", "aaa", "ab"]
    wt_keys = ["a", "aa", "aaa", "ab", "zzz", "β"]
    assert fresh.keys() == set(wt_keys)
    assert fresh.keys_with_prefix("β", "") == wt_keys
    assert fresh.keys_with_prefix() == []


def test_namespaced_direct_children_only():
    for mapping in ({}, kvgit.open()):
        mapping.update({"a/p": 1, "a/prefix": 2, "a/p/key": 3, "ab/p": 4})
        ns = kvgit.Namespaced(mapping, "a")
        assert ns.keys_with_prefix("p", "pre") == ["p", "prefix"]
        assert ns.keys_with_prefix() == []


def test_overlay_snapshot_refresh_merge_and_partial_commit():
    wt = worktree()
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


def test_commits_deletes_and_unicode_ranges():
    rng = random.Random(69)
    wt = worktree()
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
