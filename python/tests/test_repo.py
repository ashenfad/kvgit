"""Tests for Repo: branches, tags, the commit graph, snapshots and gc."""

import os
import random
import tempfile
import time
from collections.abc import Mapping

import pytest
from support import fork, hold_lease, worktree

import kvgit
from kvgit import (
    BranchExistsError,
    BranchMovedError,
    Commit,
    ConcurrencyError,
    CorruptHeadError,
    DiffResult,
    GcBusy,
    KvgitError,
    Repo,
    Snapshot,
    StorageVersionError,
    TagExistsError,
    UnknownBranchError,
    UnknownCommitError,
    UnknownTagError,
)
from kvgit._store import (
    BRANCH_HEAD,
    BRANCH_HEAD_PREV,
    COMMIT_ROOT,
    ROOT_COMMIT,
    STORAGE_VERSION_KEY,
    TAG_INFO_KEY,
)
from kvgit.encoding import dumps
from kvgit.kv.disk import Disk
from kvgit.kv.memory import Memory


def repo_with_history():
    """main: root -> c1 (a=1) -> c2 (a=2, b=1); dev from c1: c3 (d=1)."""
    wt = worktree()
    repo = wt.repo
    wt["a"] = 1
    wt.commit(info={"n": 1})
    c1 = wt.head
    wt["a"] = 2
    wt["b"] = 1
    wt.commit(info={"n": 2})
    c2 = wt.head
    repo.branches.create("dev", at=c1)
    dev = repo.worktree("dev")
    dev["d"] = 1
    dev.commit()
    return repo, wt, dev, c1, c2


class TestOpening:
    def test_a_fresh_store_has_no_branches_until_one_is_made(self):
        repo = Repo(Memory())
        assert list(repo.branches) == []
        with pytest.raises(UnknownBranchError):
            repo.worktree("main")
        wt = repo.worktree("main", create=True)
        assert wt.head == ROOT_COMMIT
        assert list(repo.branches) == ["main"]

    def test_create_is_open_or_create(self):
        repo = Repo(Memory())
        first = repo.worktree("main", create=True)
        first["k"] = 1
        first.commit()
        again = repo.worktree("main", create=True)
        assert again.head == first.head

    def test_opening_does_not_write(self):
        repo, *_ = repo_with_history()
        before = dict(repo.store.items())
        Repo(repo.store).worktree("main")
        Repo(repo.store).snapshot(branch="dev")
        assert dict(repo.store.items()) == before

    def test_a_store_stamped_too_high_is_refused(self):
        backend = Memory()
        backend.set(STORAGE_VERSION_KEY, dumps(99))
        with pytest.raises(StorageVersionError):
            Repo(backend)

    def test_context_manager_closes_the_backend(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "store")
            with Repo(Disk(path)) as repo:
                wt = repo.worktree("main", create=True)
                wt["k"] = "v"
                wt.commit()
            with Repo(Disk(path)) as repo:
                assert repo.snapshot(branch="main")["k"] == "v"

    def test_every_state_error_is_a_kvgit_error(self):
        for error in (
            BranchExistsError,
            CorruptHeadError,
            GcBusy,
            StorageVersionError,
            TagExistsError,
            UnknownBranchError,
            UnknownCommitError,
            UnknownTagError,
        ):
            assert issubclass(error, KvgitError)
            assert not issubclass(error, ValueError)


class TestBranches:
    def test_create_at_root_by_default(self):
        repo = Repo(Memory())
        assert repo.branches.create("dev") == ROOT_COMMIT
        assert repo.branches["dev"] == ROOT_COMMIT
        assert "dev" in repo.branches

    def test_create_at_a_commit(self):
        repo, _, _, c1, _ = repo_with_history()
        assert repo.branches.create("from-c1", at=c1) == c1
        assert repo.snapshot(branch="from-c1")["a"] == 1

    def test_create_errors(self):
        repo, *_ = repo_with_history()
        with pytest.raises(BranchExistsError):
            repo.branches.create("dev")
        with pytest.raises(UnknownCommitError):
            repo.branches.create("x", at="0" * 40)

    def test_branches_are_sorted_and_exclude_tags(self):
        repo, wt, *_ = repo_with_history()
        repo.tags.create("v1", wt.head)
        assert list(repo.branches) == ["dev", "main"]

    def test_delete_any_branch(self):
        repo, *_ = repo_with_history()
        repo.branches.delete("main")  # even one with a worktree open
        assert list(repo.branches) == ["dev"]
        assert "main" not in repo.branches
        with pytest.raises(UnknownBranchError):
            repo.branches.delete("main")

    def test_delete_does_not_sweep(self):
        repo, _, dev, *_ = repo_with_history()
        orphan = dev.head
        repo.branches.delete("dev")
        assert repo.get_commit(orphan)  # collectable, not yet collected
        assert repo.gc(min_age=0) == 1
        with pytest.raises(UnknownCommitError):
            repo.get_commit(orphan)

    def test_head_errors(self):
        repo, *_ = repo_with_history()
        with pytest.raises(UnknownBranchError):
            repo.branches["nope"]
        repo.store.set(BRANCH_HEAD % "main", b"garbage")
        repo.store.remove(BRANCH_HEAD_PREV % "main")
        with pytest.raises(CorruptHeadError):
            repo.branches["main"]

    def test_repair_head(self):
        repo, wt, *_ = repo_with_history()
        good = wt.head
        repo.store.set(BRANCH_HEAD % "main", b"garbage")
        assert repo.branches["main"] != good  # recovered in memory, from the backup
        assert repo.repair_head("main") is not None
        assert repo.store.get(BRANCH_HEAD % "main") != b"garbage"


class TestRefCollections:
    """``repo.branches`` and ``repo.tags`` are live mappings, shaped like
    pygit2's ``repo.branches``."""

    def test_branches_is_a_mapping_of_name_to_tip(self):
        repo, wt, dev, *_ = repo_with_history()
        assert isinstance(repo.branches, Mapping)
        assert dict(repo.branches) == {"dev": dev.head, "main": wt.head}
        assert len(repo.branches) == 2
        assert repo.branches.get("nope") is None
        assert repo.branches.get("main") == wt.head
        assert 42 not in repo.branches

    def test_a_missing_ref_is_a_key_error_that_reads_cleanly(self):
        repo, *_ = repo_with_history()
        with pytest.raises(KeyError) as missing_branch:
            repo.branches["nope"]
        assert isinstance(missing_branch.value, UnknownBranchError)
        assert str(missing_branch.value) == "Branch 'nope' does not exist"
        with pytest.raises(KeyError) as missing_tag:
            repo.tags["nope"]
        assert isinstance(missing_tag.value, UnknownTagError)
        assert str(missing_tag.value) == "Tag 'nope' does not exist"

    def test_damage_is_not_absence(self):
        repo, *_ = repo_with_history()
        repo.store.set(BRANCH_HEAD % "main", b"garbage")
        repo.store.remove(BRANCH_HEAD_PREV % "main")
        assert "main" in repo.branches
        with pytest.raises(CorruptHeadError):
            repo.branches.get("main")

    def test_views_are_live(self):
        repo, wt, *_ = repo_with_history()
        branches, tags = repo.branches, repo.tags
        other = Repo(repo.store)
        other.branches.create("late", wt.head)
        other.tags.create("v9", wt.head)
        assert "late" in branches and branches["late"] == wt.head
        assert list(tags) == ["v9"] and dict(tags.items()) == {"v9": wt.head}
        moved = other.worktree("late")
        moved["x"] = 1
        moved.commit()
        assert branches["late"] == moved.head

    def test_a_kept_items_view_stays_live(self):
        repo, wt, *_ = repo_with_history()
        tag_items, branch_items = repo.tags.items(), repo.branches.items()
        other = Repo(repo.store)
        other.tags.create("v1", wt.head)
        other.branches.create("late", wt.head)
        assert list(tag_items) == [("v1", wt.head)]
        assert ("late", wt.head) in branch_items
        assert ("v1", wt.head) in tag_items and len(tag_items) == 1
        other.tags.delete("v1")
        assert list(tag_items) == [] and len(tag_items) == 0

    def test_create_takes_the_commit_positionally_too(self):
        repo, wt, *_ = repo_with_history()
        assert repo.branches.create("pos", wt.head) == wt.head
        assert repo.branches["pos"] == wt.head

    def test_a_dangling_tag_still_maps_to_its_commit(self):
        repo, _, dev, *_ = repo_with_history()
        repo.tags.create("keep", dev.head)
        repo.store.remove(COMMIT_ROOT % dev.head)
        assert repo.tags["keep"] == dev.head
        assert repo.tags.info("keep").dangling


class TestTags:
    def test_create_list_info_delete(self):
        repo, wt, *_ = repo_with_history()
        repo.tags.create("v1", wt.head, info={"why": "release"})
        assert dict(repo.tags) == {"v1": wt.head}
        info = repo.tags.info("v1")
        assert info.commit == wt.head and info.info == {"why": "release"}
        repo.tags.delete("v1")
        assert dict(repo.tags) == {}
        with pytest.raises(UnknownTagError):
            repo.tags.info("v1")

    def test_tag_errors(self):
        repo, wt, *_ = repo_with_history()
        repo.tags.create("v1", wt.head)
        with pytest.raises(TagExistsError):
            repo.tags.create("v1", wt.head)
        with pytest.raises(UnknownCommitError):
            repo.tags.create("v2", "0" * 40)
        with pytest.raises(UnknownTagError):
            repo.tags.delete("v2")

    def test_a_tag_keeps_its_commit_alive(self):
        repo, _, dev, *_ = repo_with_history()
        repo.tags.create("keep", dev.head)
        repo.branches.delete("dev")
        repo.gc(min_age=0)
        assert repo.snapshot(tag="keep")["d"] == 1

    def test_branch_and_tag_namespaces_are_separate(self):
        repo, wt, dev, *_ = repo_with_history()
        repo.tags.create("dev", wt.head)
        assert repo.snapshot(branch="dev").commit == dev.head
        assert repo.snapshot(tag="dev").commit == wt.head

    def test_the_branch_api_refuses_a_tags_reserved_name(self):
        repo, wt, *_ = repo_with_history()
        repo.tags.create("v1", wt.head)
        reserved = "refs/tags/v1"
        for attempt in (
            lambda: repo.worktree(reserved),
            lambda: repo.branches.create(reserved),
            lambda: repo.branches.delete(reserved),
            lambda: repo.branches[reserved],
            lambda: repo.repair_head(reserved),
            lambda: repo.snapshot(branch=reserved),
        ):
            with pytest.raises(ValueError, match="reserved"):
                attempt()
        assert reserved not in repo.branches
        assert dict(repo.tags) == {"v1": wt.head}


class TestEmptyBranchName:
    """An empty name would write the bare head key: a branch that takes
    commits and roots a sweep, but that no listing shows."""

    def test_every_branch_method_refuses_it(self):
        repo, *_ = repo_with_history()
        before = dict(repo.store.items())
        for attempt in (
            lambda: repo.worktree("", create=True),
            lambda: repo.worktree(""),
            lambda: repo.branches.create(""),
            lambda: repo.branches.delete(""),
            lambda: repo.branches[""],
            lambda: repo.repair_head(""),
            lambda: repo.snapshot(branch=""),
        ):
            with pytest.raises(ValueError, match="non-empty"):
                attempt()
        assert "" not in repo.branches
        assert list(repo.branches) == ["dev", "main"]
        assert dict(repo.store.items()) == before

    def test_a_bare_head_key_is_not_a_branch(self):
        """Written by older code, it still does not read as a branch."""
        repo, wt, *_ = repo_with_history()
        repo.store.set(BRANCH_HEAD % "", dumps(wt.head))
        assert "" not in repo.branches
        assert "" not in list(repo.branches)


class DeleteRaceMemory(Memory):
    """Runs a one-shot hook just before a ``cas_many`` that removes a
    given key: the window between a delete's read and its removal."""

    def __init__(self) -> None:
        super().__init__()
        self.hooks: dict[str, object] = {}

    def before_removing(self, key: str, hook) -> None:
        self.hooks[key] = hook

    def cas_many(self, expected, writes, removes=()):
        removes = list(removes)
        for key in removes:
            hook = self.hooks.pop(key, None)
            if hook is not None:
                hook()  # type: ignore[operator]
        return super().cas_many(expected, writes, removes)


class TestStaleDeletes:
    """A delete decides on the head it read. If another writer replaces
    that head before the removal lands, the delete removes nothing and
    raises; it does not retry, which would delete the newer head."""

    def test_a_branch_made_again_in_the_meantime_survives(self):
        store = DeleteRaceMemory()
        wt = worktree(store)
        repo = wt.repo
        repo.branches.create("dev")
        wt["k"] = "new history"
        wt.commit()
        newer = wt.head
        seen: dict[str, bytes] = {}

        def delete_and_recreate():
            Repo(store).branches.delete("dev")
            Repo(store).branches.create("dev", at=newer)
            seen.update(store.items())

        store.before_removing(BRANCH_HEAD % "dev", delete_and_recreate)
        with pytest.raises(ConcurrencyError, match="nothing was removed"):
            repo.branches.delete("dev")
        assert repo.branches["dev"] == newer
        assert dict(store.items()) == seen

    def test_a_branch_that_moved_is_not_deleted(self):
        store = DeleteRaceMemory()
        wt = worktree(store)
        dev = fork(wt, "dev")

        def advance():
            dev["k"] = "moved"
            dev.commit()

        store.before_removing(BRANCH_HEAD % "dev", advance)
        with pytest.raises(ConcurrencyError):
            wt.repo.branches.delete("dev")
        assert wt.repo.branches["dev"] == dev.head
        # Read again, the caller can delete the newer head deliberately.
        wt.repo.branches.delete("dev")
        assert "dev" not in wt.repo.branches

    def test_a_delete_that_expects_a_head_leaves_a_branch_elsewhere(self):
        wt = worktree()
        repo = wt.repo
        dev = fork(wt, "dev")
        made = dev.head
        dev["k"] = "someone else's"
        dev.commit()
        with pytest.raises(BranchMovedError, match="nothing was deleted") as e:
            repo.branches.delete("dev", expected=made)
        assert (e.value.branch, e.value.base, e.value.head) == ("dev", made, dev.head)
        assert repo.branches["dev"] == dev.head
        repo.branches.delete("dev", expected=dev.head)
        assert "dev" not in repo.branches
        with pytest.raises(UnknownBranchError):
            repo.branches.delete("dev", expected=made)

    def test_a_delete_that_expects_a_head_still_loses_a_race(self):
        store = DeleteRaceMemory()
        wt = worktree(store)
        dev = fork(wt, "dev")
        made = dev.head

        def advance():
            dev["k"] = "moved"
            dev.commit()

        store.before_removing(BRANCH_HEAD % "dev", advance)
        with pytest.raises(ConcurrencyError, match="nothing was removed"):
            wt.repo.branches.delete("dev", expected=made)
        assert wt.repo.branches["dev"] == dev.head

    def test_a_delete_that_expects_a_head_refuses_a_damaged_one(self):
        wt = worktree()
        fork(wt, "dev")
        wt.repo.store.set(BRANCH_HEAD % "dev", b"not json")
        with pytest.raises(BranchMovedError) as e:
            wt.repo.branches.delete("dev", expected=wt.head)
        assert e.value.head == "not json"

    def test_a_tag_made_again_in_the_meantime_survives(self):
        store = DeleteRaceMemory()
        wt = worktree(store)
        repo = wt.repo
        wt["k"] = 1
        wt.commit()
        repo.tags.create("v1", ROOT_COMMIT)
        seen: dict[str, bytes] = {}

        def delete_and_recreate():
            other = Repo(store)
            other.tags.delete("v1")
            other.tags.create("v1", wt.head, info={"note": "replacement"})
            seen.update(store.items())

        store.before_removing(BRANCH_HEAD % "refs/tags/v1", delete_and_recreate)
        with pytest.raises(ConcurrencyError, match="nothing was removed"):
            repo.tags.delete("v1")
        assert repo.tags["v1"] == wt.head
        assert repo.tags.info("v1").info == {"note": "replacement"}
        assert dict(store.items()) == seen

    def test_a_tag_made_again_at_the_same_commit_survives(self):
        """The head bytes match, but the replacement's info record (its
        time and info) does not, and the stale delete must not take it."""
        store = DeleteRaceMemory()
        wt = worktree(store)
        repo = wt.repo
        wt["k"] = 1
        wt.commit()
        repo.tags.create("v1", wt.head, info={"note": "original"})
        seen: dict[str, bytes] = {}

        def delete_and_recreate():
            other = Repo(store)
            other.tags.delete("v1")
            other.tags.create("v1", wt.head, info={"note": "replacement"})
            seen.update(store.items())

        store.before_removing(BRANCH_HEAD % "refs/tags/v1", delete_and_recreate)
        with pytest.raises(ConcurrencyError, match="nothing was removed"):
            repo.tags.delete("v1")
        assert repo.tags["v1"] == wt.head
        assert repo.tags.info("v1").info == {"note": "replacement"}
        assert dict(store.items()) == seen

    def test_a_tag_with_no_record_is_compared_by_its_head(self):
        repo, wt, *_ = repo_with_history()
        repo.tags.create("v1", wt.head)
        repo.store.remove(TAG_INFO_KEY % "v1")
        repo.tags.delete("v1")
        assert "v1" not in repo.tags


class TestCommits:
    def test_get_commit(self):
        repo, _, _, c1, c2 = repo_with_history()
        record = repo.get_commit(c2)
        assert isinstance(record, Commit)
        assert record.hash == c2
        assert record.parents == (c1,)
        assert record.info == {"n": 2}
        assert isinstance(record.time, float)
        assert record.root == repo.get_commit(c2).root
        with pytest.raises(UnknownCommitError):
            repo.get_commit("0" * 40)

    def test_equal_contents_have_equal_roots(self):
        repo, wt, _, c1, _ = repo_with_history()
        wt.reset(c1)
        wt["a"] = 1  # the same state c1 had, in a new commit
        wt["extra"] = 0
        del wt["extra"]
        wt.commit(info={"again": True})
        assert wt.head != c1
        assert repo.get_commit(wt.head).root == repo.get_commit(c1).root

    def test_log_newest_first(self):
        repo, _, _, c1, c2 = repo_with_history()
        assert [c.hash for c in repo.log(branch="main")] == [c2, c1, ROOT_COMMIT]
        assert [c.hash for c in repo.log(commit=c1)] == [c1, ROOT_COMMIT]
        assert [c.hash for c in repo.log(branch="main", limit=2)] == [c2, c1]

    def test_log_follows_every_parent_unless_first_parent(self):
        repo, wt, dev, c1, c2 = repo_with_history()
        wt.merge(branch="dev")
        merge = wt.head
        everything = [c.hash for c in repo.log(branch="main")]
        assert everything[0] == merge and dev.head in everything
        linear = [c.hash for c in repo.log(branch="main", first_parent=True)]
        assert linear == [merge, c2, c1, ROOT_COMMIT]

    def test_log_from_a_tag_and_errors(self):
        repo, wt, *_ = repo_with_history()
        repo.tags.create("v1", wt.head)
        assert next(repo.log(tag="v1")).hash == wt.head
        with pytest.raises(ValueError, match="exactly one"):
            list(repo.log())
        with pytest.raises(UnknownTagError):
            list(repo.log(tag="nope"))

    def test_diff(self):
        repo, _, _, c1, c2 = repo_with_history()
        change = repo.diff(c1, c2)
        assert change.added == {"b"} and change.modified == {"a"}
        assert repo.diff(c2, c1).removed == {"b"}
        assert repo.diff(c1, c1).added == frozenset()
        with pytest.raises(UnknownCommitError):
            repo.diff(c1, "0" * 40)

    def test_diff_gives_each_changed_keys_stored_sizes(self):
        repo = Repo(Memory(), codec="bytes")
        wt = repo.worktree("main", create=True)
        wt["same"], wt["grow"], wt["gone"] = b"s", b"ab", b"xyz"
        wt.commit()
        c1 = wt.head
        wt["grow"], wt["new"] = b"abcd", b"q" * 10
        del wt["gone"]
        wt.commit()
        c2 = wt.head
        sizes = {"grow": (2, 4), "gone": (3, None), "new": (None, 10)}
        assert dict(repo.diff(c1, c2).sizes) == sizes
        assert dict(repo.diff(c2, c1).sizes) == {
            key: (new, old) for key, (old, new) in sizes.items()
        }
        assert dict(repo.diff(c1, c1).sizes) == {}
        with pytest.raises(TypeError):
            repo.diff(c1, c2).sizes["grow"] = (0, 0)  # read-only
        made = DiffResult(frozenset(), frozenset(), frozenset())
        with pytest.raises(TypeError):
            made.sizes["k"] = (0, 0)  # read-only made by hand too

    def test_merge_base(self):
        repo, _, dev, c1, c2 = repo_with_history()
        assert repo.merge_base(c2, dev.head) == c1
        assert repo.merge_base(c1, c2) == c1
        assert repo.merge_base(c2, c2) == c2

    def test_merge_base_of_a_missing_commit_raises(self):
        repo, _, _, c1, _ = repo_with_history()
        missing = "0" * 40
        for a, b in ((missing, missing), (missing, c1), (c1, missing)):
            with pytest.raises(UnknownCommitError):
                repo.merge_base(a, b)


class TestSnapshots:
    def test_a_snapshot_is_a_read_only_mapping(self):
        repo, _, _, _, c2 = repo_with_history()
        snap = repo.snapshot(commit=c2)
        assert isinstance(snap, Snapshot)
        assert dict(snap) == {"a": 2, "b": 1}
        assert len(snap) == 2 and "b" in snap and "zzz" not in snap
        assert snap.get("zzz") is None
        assert snap.get_many("a", "zzz") == {"a": 2}
        with pytest.raises(KeyError):
            snap["zzz"]
        with pytest.raises(TypeError):
            snap["a"] = 3  # type: ignore[index]

    def test_a_snapshot_is_pinned(self):
        repo, wt, *_ = repo_with_history()
        snap = repo.snapshot(branch="main")
        wt["a"] = 100
        wt.commit()
        assert snap["a"] == 2
        assert repo.snapshot(branch="main")["a"] == 100

    def test_raw_is_the_stored_bytes(self):
        import pickle

        repo, _, _, _, c2 = repo_with_history()
        raw = repo.snapshot(commit=c2).raw
        assert raw["a"] == pickle.dumps(2)
        assert raw.get_many("a", "b") == {"a": pickle.dumps(2), "b": pickle.dumps(1)}
        assert sorted(raw) == ["a", "b"] and len(raw) == 2
        with pytest.raises(KeyError):
            raw["zzz"]

    def test_snapshot_refs_and_errors(self):
        repo, wt, *_ = repo_with_history()
        repo.tags.create("v1", wt.head)
        assert repo.snapshot(tag="v1").commit == wt.head
        with pytest.raises(ValueError, match="exactly one"):
            repo.snapshot(branch="main", tag="v1")
        with pytest.raises(UnknownBranchError):
            repo.snapshot(branch="nope")
        with pytest.raises(UnknownCommitError):
            repo.snapshot(commit="0" * 40)
        with pytest.raises(UnknownTagError):
            repo.snapshot(tag="nope")

    def test_a_tag_naming_a_missing_commit_is_unknown(self):
        repo, wt, *_ = repo_with_history()
        repo.tags.create("v1", wt.head)
        repo.store.set(BRANCH_HEAD % "refs/tags/v1", dumps("0" * 40))
        with pytest.raises(UnknownCommitError):
            repo.snapshot(tag="v1")


class TestSnapshotPointReads:
    """Reading a few keys at a commit costs the tree's depth in batched
    reads, not the whole keyset; iterating reads the keyset once."""

    class Counting(Memory):
        def __init__(self):
            super().__init__()
            self.calls = 0
            self.nodes = 0

        def get(self, key):
            self.calls += 1
            self.nodes += key.startswith("kvgit:keyset:")
            return super().get(key)

        def get_many(self, *args):
            keys = self._normalize_keys(args)
            self.calls += 1
            self.nodes += sum(k.startswith("kvgit:keyset:") for k in keys)
            return super().get_many(*args)

    def _big(self):
        store = self.Counting()
        repo = Repo(store)
        wt = repo.worktree("main", create=True)
        for i in range(5000):
            wt[f"k{i}"] = i
        wt.commit()
        total = sum(1 for k in store.keys("kvgit:keyset:"))
        store.calls = store.nodes = 0
        return store, repo, wt, total

    def test_one_key_reads_a_path_not_the_keyset(self):
        store, repo, _, total = self._big()
        snap = repo.snapshot(branch="main")
        assert snap["k4321"] == 4321
        assert store.calls <= 8
        assert store.nodes < 10 < total

    def test_many_keys_read_by_level_in_batches(self):
        store, repo, _, total = self._big()
        snap = repo.snapshot(branch="main")
        keys = [f"k{i}" for i in range(0, 5000, 100)] + ["absent"]
        found = snap.get_many(*keys)
        assert found == {k: int(k[1:]) for k in keys if k != "absent"}
        assert store.calls <= 8
        assert store.nodes < total

    def test_a_key_read_twice_is_looked_up_once(self):
        store, repo, _, _ = self._big()
        snap = repo.snapshot(branch="main")
        snap["k1"]
        before = store.calls
        assert snap["k1"] == 1 and "k1" in snap and snap.raw["k1"]
        assert store.calls - before == 2  # the blob, twice; no tree reads
        assert "nope" not in snap
        with pytest.raises(KeyError):
            snap["nope"]

    def test_point_reads_agree_with_the_whole_keyset(self):
        wt = worktree()
        rng = random.Random(7)
        for i in range(300):
            wt[f"k{i}"] = i
        wt.commit()
        for i in rng.sample(range(300), 60):
            del wt[f"k{i}"]
        wt.commit()
        repo = wt.repo
        full = dict(repo.snapshot(commit=wt.head))
        probe = [f"k{i}" for i in range(0, 320, 7)]
        lazy = repo.snapshot(commit=wt.head)
        assert {k: lazy.get(k) for k in probe} == {k: full.get(k) for k in probe}
        assert [k in lazy for k in probe] == [k in full for k in probe]
        assert lazy.get_many(*probe) == {k: full[k] for k in probe if k in full}
        assert dict(lazy) == full  # iterating after point reads
        assert {k: lazy.get(k) for k in probe} == {k: full.get(k) for k in probe}
        raw = repo.snapshot(commit=wt.head).raw
        assert set(raw.get_many(*probe)) == {k for k in probe if k in full}


class TestGc:
    def test_gc_reclaims_a_deleted_branch(self):
        repo, _, dev, *_ = repo_with_history()
        orphan = dev.head
        repo.branches.delete("dev")
        assert repo.gc() == 0  # younger than the default hour
        assert repo.gc(min_age=0) == 1
        assert repo.store.get(COMMIT_ROOT % orphan) is None

    def test_deep_scans_for_unreferenced_content(self):
        repo, *_ = repo_with_history()
        stray = "kvgit:blob:" + "0" * 64
        repo.store.set(stray, b"nothing references this")
        repo.gc(min_age=0)
        assert repo.store.get(stray) is not None
        repo.gc(min_age=0, deep=True)
        assert repo.store.get(stray) is None

    def test_wait_false_raises_while_another_sweep_runs(self):
        repo, *_ = repo_with_history()
        hold_lease(repo.store, 60.0)
        with pytest.raises(GcBusy):
            repo.gc(wait=False)


def test_open_returns_a_worktree_of_a_repo():
    wt = kvgit.open()
    assert isinstance(wt.repo, Repo)
    other = fork(wt, "other")
    assert other.repo is wt.repo


class TestReadsAHandleAlreadyHas:
    """A commit and a snapshot read nothing twice: HEAD and the GC lease
    in one round trip, and no commit root the handle already holds."""

    class Recording(Memory):
        def __init__(self):
            super().__init__()
            self.reads: list[tuple[str, ...]] = []

        def get(self, key):
            self.reads.append((key,))
            return super().get(key)

        def get_many(self, *args):
            keys = tuple(self._normalize_keys(args))
            self.reads.append(keys)
            return super().get_many(*args)

        def read(self, key):
            return sum(key in batch for batch in self.reads)

    def _repo(self):
        store = self.Recording()
        repo = Repo(store)
        wt = repo.worktree("main", create=True)
        for i in range(200):
            wt[f"k{i}"] = i
        wt.commit()
        store.reads.clear()
        return store, repo, wt

    def test_a_commit_reads_head_lease_and_root_together(self):
        from kvgit._store import BRANCH_HEAD, COMMIT_ROOT, GC_LEASE_KEY

        store, _, wt = self._repo()
        parent = wt.head
        wt["k1"] = "changed"
        wt.commit()

        head = BRANCH_HEAD % "main"
        batch = (head, GC_LEASE_KEY, COMMIT_ROOT % parent)
        assert batch in store.reads
        assert store.read(head) == 1
        assert store.read(GC_LEASE_KEY) == 1
        # The parent's root is checked in that same read, never on its own.
        assert store.read(COMMIT_ROOT % parent) == 1

    def test_back_to_back_commits_stay_that_cheap(self):
        from kvgit._store import COMMIT_ROOT

        store, _, wt = self._repo()
        for n in range(3):
            parent = wt.head
            store.reads.clear()
            wt["k1"] = n
            wt.commit()
            assert store.read(COMMIT_ROOT % parent) == 1

    def test_a_head_another_writer_moved_is_checked_as_before(self):
        from kvgit._store import COMMIT_ROOT

        store, repo, wt = self._repo()
        other = repo.worktree("main")
        other["k2"] = "theirs"
        other.commit()
        store.reads.clear()

        wt["k1"] = "ours"
        wt.commit()  # merges past the move

        assert store.read(COMMIT_ROOT % other.head) >= 1
        assert repo.snapshot(branch="main").get_many("k1", "k2") == {
            "k1": "ours",
            "k2": "theirs",
        }

    def test_a_head_whose_root_is_gone_falls_back_to_the_backup(self):
        """The handle knows its tip, but the store is the authority on
        whether it still holds that commit: a root lost under a
        long-lived handle sends the head read down the recovery tiers,
        as it would for a fresh one, rather than trusting memory."""
        from kvgit._store import COMMIT_ROOT

        store, repo, wt = self._repo()
        backup = wt.head
        wt["k1"] = "tip"
        wt.commit()
        tip = wt.head
        store.remove(COMMIT_ROOT % tip)

        assert wt._engine._resolve() == backup
        assert repo.branches["main"] == backup

    def test_a_lease_that_changed_after_the_head_read_is_read_again(self):
        """The lease rides along with HEAD, some time before the batch
        lands. A sweep that has come and gone in between leaves a
        different record: the landing write expecting the old one fails,
        and the commit reads the lease again and lands."""
        from kvgit._store import GC_LEASE_KEY
        from kvgit.encoding import dumps

        store, repo, wt = self._repo()
        real = store.get_many

        def get_many_then_sweep(*args):
            found = real(*args)
            if GC_LEASE_KEY in tuple(store._normalize_keys(args)):
                store.set(GC_LEASE_KEY, dumps({"owner": "sweep", "expires": 0}))
            return found

        store.get_many = get_many_then_sweep
        wt["k1"] = "after a sweep"
        wt.commit()
        del store.get_many

        assert repo.snapshot(branch="main")["k1"] == "after a sweep"

    def test_a_snapshot_reads_its_root_once(self):
        from kvgit._store import COMMIT_ROOT

        store, repo, wt = self._repo()
        for snap in (
            lambda: repo.snapshot(commit=wt.head),
            lambda: repo.snapshot(branch="main"),
        ):
            store.reads.clear()
            assert snap()["k7"] == 7
            assert store.read(COMMIT_ROOT % wt.head) == 1

    def test_a_snapshot_of_a_missing_commit_still_refuses_at_once(self):
        _, repo, _ = self._repo()
        with pytest.raises(UnknownCommitError):
            repo.snapshot(commit="0" * 40)


class TestNow:
    """``Repo(now=...)``: the clock commits, tags and sweeps read."""

    def test_commits_tags_and_the_root_take_its_time(self):
        clock = [1_000.5]
        repo = Repo(Memory(), now=lambda: clock[0])
        assert repo.now() == 1_000.5
        wt = repo.worktree("main", create=True)
        assert repo.get_commit(ROOT_COMMIT).time == 1_000.5
        clock[0] = 2_000.25
        wt["k"] = 1
        commit = wt.commit().commit
        assert repo.get_commit(commit).time == 2_000.25
        clock[0] = 3_000.0
        repo.tags.create("v1", commit)
        assert repo.tags.info("v1").time == 3_000.0

    def test_a_sweep_measures_min_age_by_it(self):
        clock = [1_000.0]
        repo = Repo(Memory(), now=lambda: clock[0])
        wt = repo.worktree("main", create=True)
        side = fork(wt, "side")
        side["k"] = 1
        side.commit()
        repo.branches.delete("side")
        clock[0] = 1_030.0
        assert repo.gc(min_age=60) == 0
        clock[0] = 1_100.0
        assert repo.gc(min_age=60) == 1

    def test_the_default_is_the_wall_clock(self):
        assert Repo(Memory()).now is time.time

    def test_a_falsy_clock_is_still_the_clock(self):
        class Clock:
            def __call__(self) -> float:
                return 1_234.5

            def __bool__(self) -> bool:
                return False

        repo = Repo(Memory(), now=Clock())
        assert repo.now() == 1_234.5
        repo.worktree("main", create=True)
        assert repo.get_commit(ROOT_COMMIT).time == 1_234.5
