"""A commit whose contents are gone fails what needs them, rather than
reading as one that holds nothing."""

import pytest
from support import entries, root_of, worktree

from kvgit import MissingContentError, Repo
from kvgit._store import BLOB_PREFIX, gc
from kvgit._sync import walk_delta
from kvgit.kv.memory import Memory
from kvgit.merges import theirs

KEYSET_NODE_PREFIX = "kvgit:keyset:"


def _contents(store, commit: str) -> set[str]:
    """The store keys of everything a commit holds."""
    held = {e.blob for e in entries(store, commit).values()}
    return held | {KEYSET_NODE_PREFIX + n for n in _nodes(store, commit)}


def _nodes(store, commit: str) -> set[str]:
    from kvgit import _core

    op = _core.TreeOp.walk(KEYSET_NODE_PREFIX, 8, root_of(store, commit), set(), True)
    kind, payload = op.resume()
    while kind == "get":
        kind, payload = op.resume(store.get_many(payload))
    return set(payload[1])


@pytest.fixture
def gone():
    """A store whose first commit's contents are gone but for what the
    head still holds: ``(store, old, head)``."""
    store = Memory()
    wt = worktree(store)
    for i in range(40):
        wt[f"k{i:02d}"] = f"old {i}"
    old = wt.commit().commit
    for i in range(20):
        wt[f"k{i:02d}"] = f"new {i}"
    head = wt.commit().commit
    lost = _contents(store, old) - _contents(store, head)
    assert lost
    for key in lost:
        store.remove(key)
    return store, old, head


def test_reads_fail_and_the_head_is_unaffected(gone):
    store, old, head = gone
    repo = Repo(store)
    snap = repo.snapshot(commit=old)
    for read in (
        lambda: snap["k00"],
        lambda: snap.get_many("k00", "k30"),
        lambda: snap.keys_with_prefix("k"),
        lambda: "k00" in snap,
        lambda: len(snap),
        lambda: snap.raw["k00"],
    ):
        with pytest.raises(MissingContentError):
            read()
    now = repo.worktree("main")
    assert len(now.keys()) == 40
    assert now["k00"] == "new 0" and now["k30"] == "old 30"
    assert [c.hash for c in repo.log(branch="main")][:2] == [head, old]
    assert repo.get_commit(old).hash == old


def test_diffs_fail_either_way(gone):
    store, old, head = gone
    for a, b in ((old, head), (head, old)):
        with pytest.raises(MissingContentError):
            Repo(store).diff(a, b)


def test_nothing_can_be_put_at_the_commit(gone):
    store, old, head = gone
    repo = Repo(store)
    wt = repo.worktree("main")
    before = dict(store.items())
    for move in (
        lambda: repo.branches.create("again", at=old),
        lambda: repo.tags.create("again", old),
        lambda: wt.reset(old),
        lambda: wt.apply(old, head),
        lambda: wt.apply(head, old),
    ):
        with pytest.raises(MissingContentError):
            move()
    assert dict(store.items()) == before
    assert wt.head == head and wt["k00"] == "new 0"


def test_a_merge_from_a_base_that_is_gone_publishes_nothing():
    store = Memory()
    main = worktree(store)
    for i in range(40):
        main[f"k{i:02d}"] = i
    base = main.commit().commit
    dev = main.repo.branches.create("dev", at=base) and main.repo.worktree("dev")
    for i in range(40):
        main[f"k{i:02d}"] = f"main {i}"
        dev[f"k{i:02d}"] = f"dev {i}"
    ours, other = main.commit().commit, dev.commit().commit
    kept = _contents(store, ours) | _contents(store, other)
    for key in _contents(store, base) - kept:
        store.remove(key)

    main = Repo(store).worktree("main")
    with pytest.raises(MissingContentError):
        main.merge(branch="dev", default_merge=theirs)
    assert main.repo.branches["main"] == ours
    assert main["k00"] == "main 0"


def test_a_missing_value_fails_like_a_missing_node():
    store = Memory()
    main = worktree(store, codec="bytes")
    main["a"], main["b"] = b"base a", b"b"
    base = main.commit().commit
    main.repo.branches.create("dev", at=base)
    dev = main.repo.worktree("dev")
    lost = entries(store, base)["a"].blob
    assert lost.startswith(BLOB_PREFIX)
    main["a"], dev["a"] = b"ours", b"theirs"
    head = main.commit().commit
    dev.commit()
    store.remove(lost)

    repo = Repo(store, codec="bytes")
    snap = repo.snapshot(commit=base)
    assert snap["b"] == b"b"
    with pytest.raises(MissingContentError, match="'a'"):
        snap["a"]
    # A merge function is never told a value that is gone was absent.
    seen = []
    with pytest.raises(MissingContentError, match="'a'"):
        repo.worktree("main").merge(
            branch="dev", default_merge=lambda *sides: seen.append(sides) or b"x"
        )
    assert not seen and repo.branches["main"] == head


def test_a_transfer_that_needs_it_fails(gone):
    store, _, head = gone
    with pytest.raises(MissingContentError):
        list(walk_delta(store, want=head))


def test_what_was_lost_can_be_written_again_and_a_sweep_keeps_it(gone):
    store, _, _ = gone
    wt = Repo(store).worktree("main")
    for i in range(20):
        wt[f"k{i:02d}"] = f"old {i}"
    wt.commit()
    gc(store, min_age=0, deep=True)
    again = Repo(store).worktree("main")
    assert all(again[f"k{i:02d}"] == f"old {i}" for i in range(40))
