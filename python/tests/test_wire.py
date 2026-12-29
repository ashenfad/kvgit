"""Commits in transit, against a fixture TypeScript checks too
(``ts/tests/wire.test.ts``): each writes the same stream for the same
history, and reads the other's.

With ``KVGIT_CORPUS_RECORD=1`` the fixture is written instead of checked.
"""

import base64
import json
import os
from typing import Any

import pytest
from corpus_runner import CORPUS

from kvgit import ExpiredCommitError, Repo
from kvgit._sync import WireCommit, apply_wire, walk_delta
from kvgit.kv.memory import Memory

FIXTURE = CORPUS.parent / "wire" / "expired.json"


def build() -> tuple[Memory, list[str]]:
    """Five commits on main 100 seconds apart; all but the second and
    the last two expired."""
    now = [1_700_006_000.25]
    store = Memory()
    repo = Repo(store, codec="bytes", now=lambda: now[0])
    wt = repo.worktree("main", create=True)
    wt["héllo/ünïcode"] = "ü".encode()
    wt["bin"] = bytes([0, 255, 1, 254])
    made = []
    for i in range(1, 6):
        wt["n"] = f"n{i}".encode()
        wt[f"own/{i}"] = f"only from {i}".encode()
        if i == 4:
            del wt["own/1"]
        wt.commit(info={"i": i, "t": 1.5, "nested": {"list": [1, "x", None]}})
        made.append(wt.head)
        now[0] += 100
    assert repo.expire(older_than=0, keep=[made[1], made[3]], min_age=0) == 2
    return store, made


def dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def written(commits: list[WireCommit]) -> list[dict[str, Any]]:
    return [
        {
            "hash": wc.hash,
            "parents": list(wc.parents),
            "parent_gens": None if wc.parent_gens is None else list(wc.parent_gens),
            "time": dumps(wc.time),
            "info": None if wc.info is None else dumps(wc.info),
            "updates": {
                k: base64.b64encode(v).decode() for k, v in sorted(wc.updates.items())
            },
            "removals": sorted(wc.removals),
            "base": wc.base,
            "expired_root": wc.expired_root,
        }
        for wc in commits
    ]


def read(commits: list[dict[str, Any]]) -> list[WireCommit]:
    return [
        WireCommit(
            hash=c["hash"],
            parents=tuple(c["parents"]),
            parent_gens=None if c["parent_gens"] is None else tuple(c["parent_gens"]),
            time=json.loads(c["time"]),
            info=None if c["info"] is None else json.loads(c["info"]),
            updates={k: base64.b64decode(v) for k, v in c["updates"].items()},
            removals=frozenset(c["removals"]),
            base=c["base"],
            expired_root=c["expired_root"],
        )
        for c in commits
    ]


def fixture() -> dict[str, Any]:
    return json.loads(FIXTURE.read_text())


@pytest.mark.skipif(
    os.environ.get("KVGIT_CORPUS_RECORD") != "1", reason="writes the fixture"
)
def test_record():
    store, made = build()
    body = {
        "description": "A history with expired commits, as sent to a store that has none of it.",
        "head": made[-1],
        "expired": [made[0], made[2]],
        "commits": written(list(walk_delta(store, made[-1]))),
    }
    FIXTURE.parent.mkdir(exist_ok=True)
    FIXTURE.write_text(json.dumps(body, indent=2, ensure_ascii=False) + "\n")


def test_the_same_history_is_sent_as_the_fixture():
    store, made = build()
    assert made[-1] == fixture()["head"]
    assert written(list(walk_delta(store, made[-1]))) == fixture()["commits"]


def test_the_fixture_is_received_and_sent_on_as_it_came():
    golden = fixture()
    sender, _ = build()
    store = Memory()
    applied = apply_wire(store, read(golden["commits"]), create_branch="main")
    assert applied.head == golden["head"]
    assert written(list(walk_delta(store, applied.head))) == golden["commits"]
    here, there = Repo(store, codec="bytes"), Repo(sender, codec="bytes")
    for commit in (c["hash"] for c in golden["commits"]):
        if commit in golden["expired"]:
            assert here.get_commit(commit).expired
            with pytest.raises(ExpiredCommitError):
                here.snapshot(commit=commit)
            continue
        assert dict(here.snapshot(commit=commit).items()) == dict(
            there.snapshot(commit=commit).items()
        )
    assert here.gc(min_age=0, deep=True) == 0
