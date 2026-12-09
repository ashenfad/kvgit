"""The GC lease and in-flight markers: what lets a sweep run beside writers.

A sweep deletes whatever its mark phase did not see, so it is only
correct if no commit it should have seen can appear while it runs. Two
mechanisms make that hold:

* Every sweep that has something to remove takes ``__gc_lease__`` by
  CAS for each piece of its removal, and every commit batch is a
  ``cas_many`` expecting the lease record its writer read after waiting
  any live lease out. No batch lands while a sweep holds the lease; a
  writer that tries waits, and lands after. Before each piece the sweep
  reads markers, heads and commits again, so what landed while it
  marked, or between pieces, is seen.
* Every batch carries an in-flight marker for its commit, removed by
  the write that publishes it. A sweep reads the markers before the
  branch heads, so a commit written before the sweep began and not yet
  published is marked live rather than taken for abandoned work.

The tests pin both halves — writers that start mid-sweep, commits held
between their batch and their publish — plus the lease's own
arithmetic: refusal, waiting, expiry, release.
"""

from __future__ import annotations

import threading
import time

import pytest
from support import (
    clean_orphans,
    deep_clean,
    entries,
    fork,
    hold_lease,
    litter,
    orphan,
    release_lease,
    root_of,
    worktree,
)

from kvgit import (
    ConcurrencyError,
    GcBusy,
    MergeConflict,
    Repo,
    _engine as engine_module,
)
from kvgit._store import (
    BRANCH_HEAD,
    CHUNK_PREFIX,
    COMMIT_ROOT,
    GC_LEASE_KEY,
    GC_WAIT_POLL,
    IN_FLIGHT_KEY,
    STORAGE_VERSION_KEY,
    _resolve_head,
    gc,
)
from kvgit.encoding import dumps, loads
from kvgit.errors import StorageVersionError, UnknownCommitError
from kvgit.kv.memory import Memory

from .test_gc_concurrency import (
    AFTER_COMMIT_ROOT_SCAN,
    ScanHookStore,
    age_commits,
    chunk_keys,
    chunky_decoder,
    chunky_encoder,
    missing_nodes,
    node_hashes,
)


def lease_is_live(store) -> bool:
    raw = store.get(GC_LEASE_KEY)
    record = loads(raw) if raw is not None else None
    expires = record.get("expires") if isinstance(record, dict) else None
    return isinstance(expires, (int, float)) and expires > time.time()


class LeaseHookStore(Memory):
    """Memory store that runs a callback the instant the lease is taken.

    Turns "a writer that starts the moment a sweep begins" into something
    with no sleep in it on the test's side: the callback fires from
    inside the acquiring CAS.
    """

    def __init__(self) -> None:
        super().__init__()
        self._on_acquire = None

    def on_acquire(self, fn) -> None:
        self._on_acquire = fn

    def cas(self, key: str, value: bytes, expected: bytes | None) -> bool:
        won = super().cas(key, value, expected)
        if won and key == GC_LEASE_KEY:
            self._acquired()
        return won

    def cas_many(self, expected, writes, removes=()):
        won = super().cas_many(expected, writes, removes)
        if won and GC_LEASE_KEY in writes:
            self._acquired()
        return won

    def _acquired(self) -> None:
        if self._on_acquire is not None:
            fn, self._on_acquire = self._on_acquire, None
            fn()


class CountingMemory(Memory):
    """Memory store that counts reads, to pin the uncontended cost."""

    def __init__(self) -> None:
        super().__init__()
        self.gets = 0

    def get(self, key: str) -> bytes | None:
        self.gets += 1
        return super().get(key)


class TestWritersUnderTheLease:
    def test_a_writer_starting_as_the_sweep_begins_keeps_its_commit(self):
        """The hazard the lease exists for, in its original shape.

        A writer commits new keys and a chunk just as a deep clean takes
        the lease. It waits the sweep out; everything it wrote must be
        there when both finish, and its commit must load.
        """
        store = LeaseHookStore()
        s = worktree(store, codec=(chunky_encoder, chunky_decoder))
        s["base"] = "base value"
        s.commit()
        age_commits(store, 10_000)
        before = set(chunk_keys(store))

        # Real garbage, so a sweep that quietly did nothing would show up
        # as a failure here rather than as a passing test.
        stray = CHUNK_PREFIX + "f" * 40
        store.set(stray, b"no commit references this")

        landed: dict[str, object] = {}

        def writer():
            other = worktree(store, codec=(chunky_encoder, chunky_decoder))
            other["late"] = "written as the sweep began"
            landed["commit"] = other.commit().commit
            landed["chunks"] = set(chunk_keys(store)) - before - {stray}
            landed["nodes"] = node_hashes(store, landed["commit"])

        writer_thread = threading.Thread(target=writer)
        store.on_acquire(writer_thread.start)
        deep_clean(store, min_age=3600)
        writer_thread.join(timeout=10)
        assert not writer_thread.is_alive(), "the writer never finished"

        assert store.get(stray) is None, "the sweep did not actually run"

        head = _resolve_head(store, "main")
        assert head == landed["commit"]
        assert not missing_nodes(store, head, landed["nodes"])  # type: ignore[arg-type]
        assert [k for k in landed["chunks"] if store.get(k) is None] == [], (  # type: ignore[union-attr]
            "the sweep took a chunk the new commit references"
        )

        reader = worktree(store, codec=(chunky_encoder, chunky_decoder))
        assert reader["late"] == "written as the sweep began"
        assert reader["base"] == "base value"

    def test_a_writer_that_wakes_mid_sweep_waits_for_the_lease(self):
        """The writer starts after the mark phase has already chosen
        what is reachable, so nothing it writes could be marked. It
        blocks on the lease instead, and its batch lands after the
        sweep."""
        store = ScanHookStore()
        s = worktree(store)
        for i in range(20):
            s[f"key{i}"] = i
        s.commit()
        age_commits(store, 10_000)

        landed: dict[str, object] = {}

        def writer():
            other = worktree(store)
            other["late"] = "queued behind the sweep"
            landed["commit"] = other.commit().commit
            landed["nodes"] = node_hashes(store, landed["commit"])

        writer_thread = threading.Thread(target=writer)
        store.arm(AFTER_COMMIT_ROOT_SCAN, writer_thread.start)
        deep_clean(store, min_age=3600)
        writer_thread.join(timeout=10)
        assert not writer_thread.is_alive(), "the writer never finished"

        head = _resolve_head(store, "main")
        assert head == landed["commit"]
        assert not missing_nodes(store, head, landed["nodes"])  # type: ignore[arg-type]
        assert worktree(store)["late"] == "queued behind the sweep"

    def test_a_writer_proceeds_once_the_lease_is_released(self):
        store = Memory()
        s = worktree(store)
        s["seed"] = 1
        s.commit()

        ours = hold_lease(store, 60.0)
        wrote = threading.Event()

        def writer():
            other = worktree(store)
            other["late"] = "after the lease"
            other.commit()
            wrote.set()

        writer_thread = threading.Thread(target=writer)
        writer_thread.start()
        try:
            assert not wrote.wait(0.3), "a writer wrote while the lease was live"
            release_lease(store, ours)
            assert wrote.wait(10), "a writer did not proceed after the release"
        finally:
            writer_thread.join(timeout=10)

        assert worktree(store)["late"] == "after the lease"

    def test_a_writer_does_not_wait_past_the_leases_expiry(self):
        """A holder that dies mid-sweep blocks writers for its term only."""
        store = Memory()
        s = worktree(store)
        hold_lease(store, 0.2)  # never released
        s["late"] = 1
        started = time.monotonic()
        s.commit()
        waited = time.monotonic() - started
        assert 0.1 < waited < 5.0, f"waited {waited:.2f}s for a 0.2s lease"


class TestLeaseArithmetic:
    def test_a_release_leaves_a_record_no_earlier_reader_matches(self):
        """Release overwrites, never deletes: a writer that read the
        lease before the sweep must not find the same bytes after."""
        store = Memory()
        before = store.get(GC_LEASE_KEY)
        litter(store)
        deep_clean(store, min_age=0)
        after = store.get(GC_LEASE_KEY)
        assert after is not None and after != before
        litter(store)
        deep_clean(store, min_age=0)
        assert store.get(GC_LEASE_KEY) not in (before, after)

    def test_a_second_deep_clean_is_refused(self):
        store = Memory()
        ours = hold_lease(store, 60.0)
        with pytest.raises(GcBusy):
            deep_clean(store, min_age=0)
        assert store.get(GC_LEASE_KEY) == ours, (
            "a refused call must leave the holder's lease alone"
        )

    def test_an_expired_lease_is_reclaimable(self):
        store = Memory()
        store.set(
            GC_LEASE_KEY,
            dumps({"owner": "a holder that died", "expires": time.time() - 1}),
        )
        assert deep_clean(store, min_age=0) == 0
        assert not lease_is_live(store)

    def test_unreadable_lease_bytes_are_not_a_lease(self):
        """Garbage under the key must not wedge maintenance forever."""
        store = Memory()
        store.set(GC_LEASE_KEY, b"not json at all")
        litter(store)
        assert deep_clean(store, min_age=0) == 0
        assert not lease_is_live(store)

    def test_the_lease_is_released_after_a_sweep(self):
        store = Memory()
        deep_clean(store, min_age=0)
        assert not lease_is_live(store)
        # The real proof it was released: the next call can take it.
        deep_clean(store, min_age=0)

    def test_the_lease_is_released_when_the_sweep_raises(self):
        class FailingScan(Memory):
            # The second scan of markers is the check before the first
            # piece, made holding the lease.
            scans = 0

            def keys(self, prefix=""):
                if prefix == "__inflight__":
                    self.scans += 1
                    if self.scans == 2:
                        raise RuntimeError("sweep exploded")
                return super().keys(prefix)

        store = FailingScan()
        litter(store)
        with pytest.raises(RuntimeError, match="sweep exploded"):
            deep_clean(store, min_age=0)
        assert store.get(GC_LEASE_KEY) is not None
        assert not lease_is_live(store)

    def test_an_overrun_lease_is_reported_not_extended(self, caplog):
        store = Memory()
        litter(store)
        with caplog.at_level("WARNING", logger="kvgit.orphans"):
            gc(store, 0, deep=True, wait=False, lease_ttl=0.0)
        assert any("past its" in r.message for r in caplog.records), (
            "a sweep that outlives its lease must say so"
        )
        assert not lease_is_live(store)

    def test_the_routine_sweep_takes_and_releases_the_lease(self):
        store = Memory()
        s = worktree(store)
        s["k"] = 1
        s.commit()
        orphan(s)
        s.repo.gc(min_age=0)
        assert store.get(GC_LEASE_KEY) is not None
        assert not lease_is_live(store)

    def test_piece_keys_splits_the_removal(self):
        def sweep(piece_keys):
            class Watching(Memory):
                batches = None

                def cas_many(self, expected, writes, removes=()):
                    removes = list(removes)
                    won = super().cas_many(expected, writes, removes)
                    if won and removes and self.batches is not None:
                        self.batches.append(len(removes))
                    return won

            store = Watching()
            s = worktree(store)
            s["k"] = 1
            s.commit()
            orphan(s)
            store.batches = []
            removed = s.repo.gc(min_age=0, piece_keys=piece_keys)
            return removed, len(list(store.keys())), store.batches

        whole, pieces = sweep(None), sweep(1)
        assert whole[:2] == pieces[:2]
        assert whole[0] == 1
        assert len(whole[2]) == 1
        assert len(pieces[2]) > 1

    def test_a_sweep_with_nothing_to_remove_leaves_the_lease_alone(self):
        store = Memory()
        s = worktree(store)
        s["k"] = 1
        s.commit()
        ours = hold_lease(store, 60.0)
        assert s.repo.gc(min_age=0) == 0
        assert store.get(GC_LEASE_KEY) == ours

    def test_the_routine_sweep_waits_for_a_busy_lease(self):
        """Meeting another sweep, the routine sweep waits it out rather
        than failing."""
        store = Memory()
        orphan(worktree(store))
        ours = hold_lease(store, 60.0)
        done = threading.Event()
        sweeper = threading.Thread(
            target=lambda: (clean_orphans(store, min_age=0), done.set())
        )
        sweeper.start()
        try:
            assert not done.wait(0.3), "swept while another sweep held the lease"
            release_lease(store, ours)
            assert done.wait(10), "never swept after the lease was released"
        finally:
            sweeper.join(timeout=10)


class PausingMemory(Memory):
    """A memory store that, once armed, holds the writer of the next
    commit batch just after the batch lands.

    A commit lands in two steps: the batch that writes its nodes, blobs,
    chunks, metadata and in-flight marker, and — later — the write that
    makes it a branch HEAD, or the three-way merge that folds it into
    one. In between it is fully written and unreachable from every head.
    Holding a writer there turns "a sweep landed in that gap" into an
    event a test can schedule.
    """

    def __init__(self) -> None:
        super().__init__()
        self._pause: tuple[threading.Event, threading.Event] | None = None

    def pause_after_batch(
        self, reached: threading.Event, release: threading.Event
    ) -> None:
        self._pause = (reached, release)

    def cas_many(self, expected, writes, removes=()):
        landed = super().cas_many(expected, writes, removes)
        is_batch = any(k.startswith("__inflight__") for k in writes)
        if landed and is_batch and self._pause is not None:
            reached, release = self._pause
            self._pause = None
            reached.set()
            assert release.wait(timeout=10), "test never released the writer"
        return landed


class TestCommitsBetweenWriteAndPublish:
    """The window between a write batch and the HEAD advance that
    publishes it. The commit's in-flight marker keeps it live through any
    sweep in that window — whatever ``min_age`` says, since ``min_age``
    is about abandoned work and this is work still in progress.
    """

    def test_an_unpublished_commit_survives_a_min_age_zero_sweep(self):
        store = PausingMemory()
        s = worktree(store, codec=(chunky_encoder, chunky_decoder))
        s["base"] = "base value"
        s.commit()
        before = set(chunk_keys(store))

        stray = CHUNK_PREFIX + "f" * 40
        store.set(stray, b"no commit references this")

        reached, release = threading.Event(), threading.Event()
        landed: dict[str, object] = {}

        def writer():
            other = worktree(store, codec=(chunky_encoder, chunky_decoder))
            other["late"] = "written before the lease, published after"
            store.pause_after_batch(reached, release)
            landed["commit"] = other.commit().commit
            landed["chunks"] = set(chunk_keys(store)) - before - {stray}
            landed["nodes"] = node_hashes(store, landed["commit"])

        writer_thread = threading.Thread(target=writer)
        writer_thread.start()
        assert reached.wait(5), "the writer never reached its HEAD advance"

        # Its batch is on disk and no head points at it. min_age=0 says
        # every unreachable commit is fair game; its marker says this one
        # is in flight.
        deep_clean(store, min_age=0)
        release.set()
        writer_thread.join(timeout=10)
        assert not writer_thread.is_alive(), "the writer never finished"

        assert store.get(stray) is None, "the sweep did not actually run"

        commit = landed["commit"]
        assert _resolve_head(store, "main") == commit
        assert store.get(COMMIT_ROOT % commit) is not None, (
            "the sweep deleted a commit whose writer had not published it yet"
        )
        assert not missing_nodes(store, commit, landed["nodes"])  # type: ignore[arg-type]
        node_hashes(store, commit)
        assert [k for k in landed["chunks"] if store.get(k) is None] == []  # type: ignore[union-attr]

        reader = worktree(store, codec=(chunky_encoder, chunky_decoder))
        assert reader["late"] == "written before the lease, published after"
        assert reader["base"] == "base value"

    def test_the_merge_paths_first_commit_survives_too(self):
        """A lost race writes a commit the three-way merge reads back.

        On the merge path the write batch is published by folding it
        into a merge commit rather than by a CAS, so the same gap opens
        — and the merge cannot be built at all if the sweep took the
        commit it is supposed to fold.
        """
        store = PausingMemory()
        s = worktree(store)
        s["base"] = "base"
        s.commit()

        reached, release = threading.Event(), threading.Event()
        # Opened before the other writer moves HEAD, so this handle's
        # base commit is stale by the time it commits — the merge path.
        mine = worktree(store)
        mine["ours"] = "merged in"

        theirs = worktree(store)
        theirs["theirs"] = "landed first"
        theirs.commit()

        result: dict[str, object] = {}
        store.pause_after_batch(reached, release)
        writer_thread = threading.Thread(
            target=lambda: result.update(merge=mine.commit())
        )
        writer_thread.start()
        assert reached.wait(5), "the writer never reached its merge"

        deep_clean(store, min_age=0)
        release.set()
        writer_thread.join(timeout=10)
        assert not writer_thread.is_alive(), "the writer never finished"

        assert result["merge"].merged, result["merge"]  # type: ignore[union-attr]

        reader = worktree(store)
        assert reader["ours"] == "merged in"
        assert reader["theirs"] == "landed first"
        assert reader["base"] == "base"


class TestInFlightMarkers:
    def test_a_batch_carries_a_marker_and_the_publish_removes_it(self):
        store = Memory()
        wt = worktree(store, codec="bytes")
        seen: list[bytes | None] = []
        real = store.cas_many

        def spy(expected, writes, removes=()):
            if any(k.startswith(COMMIT_ROOT.replace("%s", "")) for k in writes):
                marker = next(k for k in writes if k.startswith("__inflight__"))
                seen.append(marker)
            return real(expected, writes, removes)

        store.cas_many = spy  # type: ignore[method-assign]
        wt["k"] = b"v"
        commit = wt.commit().commit
        assert seen == [IN_FLIGHT_KEY % commit]
        assert store.get(IN_FLIGHT_KEY % commit) is None
        assert list(store.keys("__inflight__")) == []

    def test_an_abandoned_attempt_withdraws_its_marker(self):
        store = Memory()
        worktree(store).commit()
        first = worktree(store, codec="bytes")
        second = worktree(store, codec="bytes")
        first["k"] = b"ours"
        first.commit()
        second["k"] = b"theirs"
        with pytest.raises(MergeConflict):
            second.commit()
        assert list(store.keys("__inflight__")) == []

    def test_a_withdrawal_leaves_a_marker_another_writer_rewrote(self):
        """Another writer producing the same commit overwrites its marker
        key with a marker of its own. An abandoned attempt withdrawing
        afterwards must leave that marker: it is the other writer's
        protection until it publishes."""
        theirs = dumps(time.time() + 1234.5)
        rewritten: list[str] = []

        class RewriteBeforeWithdrawal(Memory):
            def cas_many(self, expected, writes, removes=()):
                removes = list(removes)
                marker = next(
                    (k for k in removes if k.startswith("__inflight__")), None
                )
                if marker is not None and not writes and not rewritten:
                    self.set(marker, theirs)
                    rewritten.append(marker)
                return super().cas_many(expected, writes, removes)

        store = RewriteBeforeWithdrawal()
        worktree(store).commit()
        first = worktree(store, codec="bytes")
        second = worktree(store, codec="bytes")
        first["k"] = b"ours"
        first.commit()
        second["k"] = b"theirs"
        result = second.commit(on_conflict="abandon")

        assert not result.merged
        assert rewritten, "the withdrawal never ran"
        assert list(store.keys("__inflight__")) == rewritten
        assert store.get(rewritten[0]) == theirs

    def test_a_lapsed_marker_releases_its_commit(self):
        """A writer that died before publishing leaves a marker that
        protects its commit only until it lapses; the next sweep then
        takes both."""
        store = PausingMemory()
        worktree(store).commit()
        reached, release = threading.Event(), threading.Event()
        dead = worktree(store, codec="bytes")
        dead["k"] = b"never published"
        store.pause_after_batch(reached, release)
        writer = threading.Thread(target=quietly(dead.commit))
        writer.start()
        try:
            assert reached.wait(5), "the writer never wrote its batch"
            [marker] = list(store.keys("__inflight__"))
            orphan = marker[len("__inflight__") :]

            clean_orphans(store, min_age=0)
            assert store.get(COMMIT_ROOT % orphan) is not None, (
                "a live marker was ignored"
            )

            store.set(marker, dumps(time.time() - 1))
            clean_orphans(store, min_age=0)
            assert store.get(COMMIT_ROOT % orphan) is None
            assert store.get(marker) is None
        finally:
            release.set()
            writer.join(timeout=10)


class LapsingMemory(Memory):
    """A memory store whose first commit batch's marker lapses and is
    swept as soon as it lands: a writer that took longer than
    ``IN_FLIGHT_TTL`` to publish."""

    def __init__(self) -> None:
        super().__init__()
        self.lapsed = False

    def cas_many(self, expected, writes, removes=()):
        landed = super().cas_many(expected, writes, removes)
        marker = next((k for k in writes if k.startswith("__inflight__")), None)
        if landed and marker is not None and not self.lapsed:
            self.lapsed = True
            self.set(marker, dumps(time.time() - 1))
            clean_orphans(self, min_age=0)
        return landed


class TestALapsedMarker:
    def test_a_writer_whose_marker_lapsed_fails_rather_than_dangling(self):
        store = LapsingMemory()
        worktree(store).commit()
        head_before = _resolve_head(store, "main")

        slow = worktree(store, codec="bytes")
        slow["k"] = b"too slow"
        with pytest.raises((ConcurrencyError, MergeConflict, ValueError)):
            slow.commit()

        head = _resolve_head(store, "main")
        assert head == head_before, "a head was published over a reaped commit"
        assert store.get(COMMIT_ROOT % head) is not None


class PausingScanStore(PausingMemory, ScanHookStore):
    """A pausing store with scan seams: a writer held after its batch,
    released from a point in a sweep's scans."""


class ThreadClock:
    """The ``time`` module, with one named thread's clock behind."""

    def __init__(self, thread: str, behind: float) -> None:
        self._thread = thread
        self._behind = behind

    def time(self) -> float:
        now = time.time()
        if threading.current_thread().name == self._thread:
            return now - self._behind
        return now

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


def quietly(fn, *args):
    """``fn(*args)`` for a thread, its failure expected and dropped: a
    writer the test leaves to lose."""

    def run():
        try:
            fn(*args)
        except Exception:  # noqa: BLE001 — the loss is the point
            pass

    return run


class TestPublishingUnderASweep:
    def test_a_publish_waits_for_a_running_sweep(self):
        store = PausingMemory()
        v = worktree(store, codec="bytes")
        v["base"] = b"1"
        v.commit()
        v["late"] = b"before the sweep"
        reached, release = threading.Event(), threading.Event()
        store.pause_after_batch(reached, release)
        done = threading.Event()
        landed: dict[str, str | None] = {}
        publisher = threading.Thread(
            target=lambda: (
                landed.update(commit=v.commit().commit),
                done.set(),
            )
        )
        publisher.start()
        try:
            assert reached.wait(5), "the writer never wrote its batch"
            ours = hold_lease(store, 60.0)
            release.set()
            assert not done.wait(0.3), "published while a sweep held the lease"
            release_lease(store, ours)
            assert done.wait(10), "never published after the release"
        finally:
            release.set()
            publisher.join(timeout=10)
        assert _resolve_head(store, "main") == landed["commit"]

    def test_a_lapsed_marker_cannot_publish_between_a_sweeps_scans_and_its_removals(
        self, monkeypatch
    ):
        """A sweep reads a lapsed marker as stale and the old HEAD as the
        branch's root; a publish landing after those reads and before the
        sweep deletes would install a head over a commit about to go. The
        sweep marks without the lease, so the publish may land; the check
        before its first piece then finds the head and keeps the commit.
        Either way the head names a whole commit."""
        store = PausingScanStore()
        v = worktree(store, codec="bytes")
        v["base"] = b"1"
        v.commit()
        base = v.head
        v["late"] = b"a very slow writer"
        # The writer's clock runs behind, so the marker its batch writes
        # has lapsed by the sweep's: a writer slower than its marker.
        monkeypatch.setattr(engine_module, "time", ThreadClock("slow writer", 700.0))
        reached, release = threading.Event(), threading.Event()
        store.pause_after_batch(reached, release)
        writer = threading.Thread(target=quietly(v.commit), name="slow writer")
        writer.start()
        try:
            assert reached.wait(5), "the writer never wrote its batch"
            store.arm(AFTER_COMMIT_ROOT_SCAN, release.set)
            clean_orphans(store, min_age=0)
        finally:
            release.set()
            writer.join(timeout=10)

        head = loads(store.get(BRANCH_HEAD % "main"))
        assert _resolve_head(store, "main") == head
        if head != base:
            assert worktree(store, codec="bytes")["late"] == b"a very slow writer"


class TestTagTimes:
    def test_a_tag_records_when_it_landed_not_when_it_began_waiting(self):
        store = Memory()
        v = worktree(store, codec="bytes")
        v["k"] = b"v"
        v.commit()
        ours = hold_lease(store, 60.0)
        tagger = threading.Thread(target=lambda: v.repo.tags.create("v1", v.head))
        tagger.start()
        time.sleep(0.3)
        released_at = time.time()
        release_lease(store, ours)
        tagger.join(timeout=10)
        assert v.repo.tags.info("v1").time >= released_at


class TestSweepsBesideWriters:
    def test_min_age_zero_sweeps_lose_nothing_beside_live_writers(self):
        """Writers on several threads commit to shared branches while a
        sweep at ``min_age=0`` runs over and over; afterwards every commit
        on every branch loads and every writer's count is intact."""
        store = Memory()
        branches = ["main", "b1", "b2"]
        for b in branches:
            worktree(store, b, codec="bytes")
        stop = threading.Event()
        counts: dict[tuple[int, str], int] = {}
        errors: list[BaseException] = []

        def writer(wid: int) -> None:
            try:
                repo = Repo(store, codec="bytes")
                handles = {b: repo.worktree(b) for b in branches}
                i = 0
                while not stop.is_set():
                    b = branches[i % len(branches)]
                    n = counts.get((wid, b), 0) + 1
                    try:
                        handles[b].update(
                            {
                                f"w{wid}": str(n).encode(),
                                f"w{wid}/blob{i % 5}": b"x" * (i % 7),
                            }
                        )
                        handles[b].commit()
                    except ConcurrencyError:
                        # A lost race on the merge path; what an
                        # application does is refresh and try again.
                        handles[b].refresh()
                        continue
                    counts[(wid, b)] = n
                    i += 1
            except BaseException as e:  # noqa: BLE001 — reported below
                errors.append(e)

        threads = [threading.Thread(target=writer, args=(w,)) for w in range(4)]
        for t in threads:
            t.start()
        sweeps = 0
        start = time.monotonic()
        # Sweep for at least a second, and on until the writers have
        # landed enough commits between sweeps to mean something — a slow
        # backend makes each sweep longer — within a generous cap.
        while time.monotonic() - start < 1.0 or (
            sum(counts.values()) <= 10 and time.monotonic() - start < 30.0
        ):
            clean_orphans(store, min_age=0)
            sweeps += 1
            # Writers wait while a sweep holds the lease, polling every
            # GC_WAIT_POLL seconds. A gap shorter than a poll lets through
            # only writers whose poll happens to land inside it.
            time.sleep(2 * GC_WAIT_POLL)
        stop.set()
        for t in threads:
            t.join(timeout=10)

        assert not errors, errors
        assert sweeps > 1 and sum(counts.values()) > 10
        repo = Repo(store, codec="bytes")
        for b in branches:
            for record in repo.log(branch=b):
                commit = record.hash
                root = root_of(store, commit)
                assert root is not None, f"{b}: commit {commit} lost its root"
                for entry in entries(store, commit).values():
                    assert store.get(entry.blob) is not None, f"{b}: blob gone"
            tip = repo.snapshot(branch=b)
            for (wid, wb), n in counts.items():
                if wb == b:
                    assert tip.get(f"w{wid}") == str(n).encode()


class SlowRemovalStore(LeaseHookStore):
    """Lease-hook store that dawdles just before it deletes.

    Opens a guaranteed window after the mark phase has decided what is
    garbage and before any of it is gone — the window in which a
    branch-root write that did not respect the lease would install a
    head on a commit already condemned.
    """

    def remove_many(self, *args) -> None:
        time.sleep(0.1)
        super().remove_many(*args)


class TestBranchRootWrites:
    """Every write that makes a commit reachable respects the lease.

    A head is what turns a commit into a GC root, so writing one under
    a running sweep either resurrects something already condemned or
    contradicts a mark phase that has already run. These paths check the
    target commit exists and write the head against one lease record, so
    a sweep in between sends them round again: the outcome is a head on
    a commit that loads, or a refusal, never a head naming nothing.
    """

    def test_creating_a_branch_on_an_old_orphan_never_dangles(self):
        store = SlowRemovalStore()
        s = worktree(store)
        s["live"] = "keep me"
        s.commit()

        dev = fork(s, "dev")
        dev["work"] = "abandoned"
        orphan = dev.commit().commit
        s.repo.branches.delete("dev")
        age_commits(store, 10_000)

        outcome: dict[str, object] = {}

        def creator():
            try:
                outcome["branch"] = s.repo.branches.create("revive", at=orphan)
            except UnknownCommitError as exc:
                outcome["error"] = str(exc)

        creator_thread = threading.Thread(target=creator)
        store.on_acquire(creator_thread.start)
        deep_clean(store, min_age=0)
        creator_thread.join(timeout=10)
        assert not creator_thread.is_alive(), "the branch creation never finished"

        # Two outcomes are legal and which one lands depends on
        # scheduling: the creation waits out the lease and then reports
        # the commit gone, or it beat the lease and the head it wrote
        # made the commit reachable for the mark phase. The illegal
        # third outcome is a head naming a commit the sweep collected,
        # which is what this asserts against.
        head_raw = store.get(BRANCH_HEAD % "revive")
        if head_raw is None:
            assert "error" in outcome, outcome
        else:
            resolved = _resolve_head(store, "revive")
            assert resolved == orphan, "branch 'revive' does not resolve"
            assert store.get(COMMIT_ROOT % orphan) is not None
            node_hashes(store, orphan)
        assert worktree(store)["live"] == "keep me"

    def test_reset_to_a_swept_commit_reports_it_rather_than_dangling(self):
        store = SlowRemovalStore()
        s = worktree(store)
        s["live"] = "keep me"
        s.commit()

        dev = fork(s, "dev")
        dev["work"] = "abandoned"
        orphan = dev.commit().commit
        s.repo.branches.delete("dev")
        age_commits(store, 10_000)

        outcome: dict[str, object] = {}

        def reset():
            try:
                s.reset(orphan)
                outcome["ok"] = True
            except UnknownCommitError:
                outcome["ok"] = False

        resetter = threading.Thread(target=reset)
        store.on_acquire(resetter.start)
        deep_clean(store, min_age=0)
        resetter.join(timeout=10)
        assert not resetter.is_alive()

        assert outcome["ok"] is False, "HEAD was reset onto a collected commit"
        assert _resolve_head(store, "main") is not None
        assert worktree(store)["live"] == "keep me"


class TestVersionCheckBeforeTheLease:
    def test_a_store_stamped_too_high_is_left_untouched(self):
        """A store this code must not sweep must not be written to.

        Checking after acquisition would leave an expired lease record
        in a store kvgit had no business writing to at all.
        """
        store = Memory()
        store.set(STORAGE_VERSION_KEY, dumps(99))
        with pytest.raises(StorageVersionError, match="storage version"):
            deep_clean(store, min_age=0)
        with pytest.raises(StorageVersionError, match="storage version"):
            clean_orphans(store, min_age=0)
        assert store.get(GC_LEASE_KEY) is None
        assert sorted(store.keys()) == [STORAGE_VERSION_KEY]
