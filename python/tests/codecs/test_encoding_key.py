"""Repository-provided sinks scope the key to a single encoder call."""

import pickle

import pytest

from kvgit import Repo
from kvgit.kv.memory import Memory


def test_current_key_tracks_each_value_and_clears_on_exit():
    seen = {}

    def encode(value, sink):
        seen[sink.current_key] = (value, sink)
        if value == "fail":
            raise ValueError("encoder failed")
        return pickle.dumps(value)

    with Repo(Memory(), codec=(encode, pickle.loads)) as repo:
        wt = repo.worktree("main", create=True)
        values = {"file/a": b"a", "cache/b": {"nested": b"b"}}
        wt.update(values)
        wt.commit()
        assert {key: value for key, (value, _) in seen.items()} == values
        assert all(sink.current_key is None for _, sink in seen.values())

        wt["bad"] = "fail"
        with pytest.raises(ValueError, match="encoder failed"):
            wt.commit()
        assert seen["bad"][1].current_key is None
