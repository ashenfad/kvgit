"""``Repo.expire``: the contents of old commits go, their records stay."""

import pytest

from kvgit import (
    ExpiredCommitError,
    MissingContentError,
    Repo,
    StorageVersionError,
)
from kvgit._sync import MemoryRemote, push_branch
from kvgit.kv.memory import Memory


class Clock:
    def __init__(self) -> None:
        self.now = 1_700_000_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


def _history(store, clock: Clock, n: int = 6) -> tuple[Repo, list[str]]:
    """``n`` commits on main ten seconds apart, over enough keys for a
    tree of several levels."""
    repo = Repo(store, now=clock)
    wt = repo.worktree("main", create=True)
    wt.update({f"k{i:02}": f"base {i}" for i in range(40)})
    commits = []
    for i in range(n):
        wt["n"] = i
        wt[f"own{i}"] = f"only from {i}"
        wt.commit(info={"i": i})
        commits.append(wt.head)
        clock.now += 10
    return repo, commits


def test_records_stay_and_contents_go(clock):
    store = Memory()
    repo, c = _history(store, clock)
    assert repo.expire(older_than=25, keep=[c[0]]) == 2
    assert [x.expired for x in repo.log(branch="main")] == [
        False, False, False, True, True, False, False,
    ]  # fmt: skip
    assert [x.info for x in repo.log(branch="main", limit=6)] == [
        {"i": i} for i in reversed(range(6))
    ]
    assert dict(repo.snapshot(commit=c[0]))["n"] == 0
    assert len(repo.snapshot(commit=c[3])) == 45
    with pytest.raises(ExpiredCommitError, match=c[1]):
        repo.snapshot(commit=c[1])
    # The one except clause covers both ways of a commit's going.
    assert issubclass(ExpiredCommitError, MissingContentError)
    assert store.get("__kvgit_version__") == b"5"
    assert repo.expire(older_than=25) == 1
    assert repo.gc(min_age=0, deep=True) == 0


def test_a_store_with_expired_commits_opens_again_and_goes_on(clock):
    store = Memory()
    _history(store, clock)
    Repo(store, now=clock).expire(older_than=0)
    repo = Repo(store, now=clock)
    wt = repo.worktree("main")
    wt["more"] = 1
    wt.commit()
    assert store.get("__kvgit_version__") == b"5"
    assert repo.gc(min_age=0, deep=True) == 0
    assert len(dict(repo.snapshot(branch="main"))) == 48
    store.set("__kvgit_version__", b"6")
    with pytest.raises(StorageVersionError):
        Repo(store)


def test_a_worktree_left_at_an_expired_commit_says_so(clock):
    store = Memory()
    repo, _ = _history(store, clock)
    behind = repo.worktree("main")
    other = Repo(store, now=clock).worktree("main")
    for i in range(3):
        other["n"] = 100 + i
        other.commit()
        clock.now += 10
    # From another process, as far as `repo` can tell.
    Repo(store, now=clock).expire(older_than=0)
    behind["mine"] = 1
    with pytest.raises(ExpiredCommitError):
        behind.commit()
    behind.discard()
    behind.refresh()
    behind["mine"] = 1
    behind.commit()
    assert repo.snapshot(branch="main")["n"] == 102


def test_a_branch_that_syncs_still_pushes_what_it_has_not_sent(clock):
    store = Memory()
    repo, _ = _history(store, clock)
    remote = MemoryRemote(Memory(), id="r")
    push_branch(store, remote, "main")
    wt = repo.worktree("main")
    for i in range(4):
        wt["n"] = 100 + i
        wt.commit()
        clock.now += 10
    assert repo.expire(older_than=0) == 5
    assert push_branch(store, remote, "main").transferred == 4
    # A remote with none of it needs all of it.
    with pytest.raises(ExpiredCommitError):
        push_branch(store, MemoryRemote(Memory(), id="new"), "main")
