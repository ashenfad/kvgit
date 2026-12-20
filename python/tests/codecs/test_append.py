"""The append-oriented bytes codec, on its own and through a repository."""

import pickle
import random

import pytest
from support import fork, worktree

from kvgit import Repo
from kvgit._store import CHUNK_PREFIX
from kvgit.codecs import AppendBytesCodec, compose
from kvgit.kv.memory import Memory

K = 1024
BLOCK = 256 * K


class TaggedBytes(bytes):
    pass


def test_only_plain_bytes_are_claimed(dict_sink, make_reader):
    codec = AppendBytesCodec()
    encode, decode = compose(codec)
    tagged = TaggedBytes(b"x" * (2 * K))
    tagged.note = "preserve"
    values = [b"", b"x" * (K - 1), "x" * K, bytearray(K), tagged]
    # A subclass may itself pickle to a plain bytes payload.
    assert all(codec.try_externalize(obj, dict_sink) is None for obj in values)
    blob = encode(values, dict_sink)
    result = decode(blob, make_reader(dict_sink))
    assert values == result
    assert result[-1].note == "preserve"


@pytest.mark.parametrize(
    "size,blocks",
    [
        (K, [K]),
        (2 * K - 1, [K]),
        (BLOCK - 1, [K << i for i in reversed(range(8))]),
        (BLOCK, [BLOCK]),
        (2 * BLOCK + 21 * K + 256, [BLOCK, BLOCK, 16 * K, 4 * K, K]),
    ],
)
def test_v1_layout(size, blocks, dict_sink, make_reader):
    data = random.Random(43).randbytes(size)
    codec = AppendBytesCodec()
    assert codec.name == "append-bytes-v1"
    token = codec.try_externalize(data, dict_sink)
    length, refs, tail = token
    assert length == size
    assert [len(dict_sink.chunks[ref]) for ref in refs] == blocks
    assert tail == data[sum(blocks) :]
    reader = make_reader(dict_sink)
    assert codec.materialize(token, reader) == data
    assert reader.get_many_calls == 1


def test_missing_or_short_chunk_fails(dict_sink, make_reader):
    encode, decode = compose(AppendBytesCodec())
    blob = encode({"log": bytes(K)}, dict_sink)
    ref = next(iter(dict_sink.chunks))
    dict_sink.chunks[ref] = b"short"
    with pytest.raises(ValueError, match="wrong length"):
        decode(blob, make_reader(dict_sink))
    del dict_sink.chunks[ref]
    with pytest.raises(KeyError):
        decode(blob, make_reader(dict_sink))


def test_repeated_blocks_are_stored_once_but_charged_in_full_to_the_cache():
    store = Memory()
    wt = worktree(store, codec=compose(AppendBytesCodec()))
    value = {"body": b"x" * (4 * BLOCK) + b"tail"}
    wt["a"] = value
    wt["b"] = value
    wt.commit()
    assert len(list(store.keys(CHUNK_PREFIX))) == 1
    assert wt["a"] == value
    assert wt.cache.size_bytes >= len(value["body"])


def test_plain_pickle_history_survives_enabling_append_bytes():
    store = Memory()
    old = worktree(store)
    data = bytes(K)
    old["log"] = data
    old.commit()
    wt = worktree(store, codec=compose(AppendBytesCodec()))
    wt["log"] += b"line\n"
    wt.commit()
    assert wt.repo.snapshot(commit=old.head)["log"] == data
    assert wt["log"] == data + b"line\n"
    with pytest.raises(pickle.UnpicklingError):
        worktree(store)["log"]


def test_appends_share_prefix_and_history_survives_gc():
    store = Memory()
    codec = compose(AppendBytesCodec())
    wt = worktree(store, codec=codec)
    data = random.Random(34).randbytes(BLOCK + 2 * K)
    history = {}
    for i in range(9):
        value = data[: BLOCK + i * 256]
        wt["log"] = value
        wt.commit()
        history[wt.head] = value
    # One complete block, then a 1 KiB chunk, then its 2 KiB replacement.
    # The intervening versions only add inline bytes.
    live = set(store.keys(CHUNK_PREFIX))
    assert len(live) == 3
    other = fork(wt, "dev")
    other["log"] += b"!" * K
    other.commit()
    assert len(list(store.keys(CHUNK_PREFIX))) == 4
    wt.repo.branches.delete("dev")
    wt.repo.gc(min_age=0, deep=True)
    assert set(store.keys(CHUNK_PREFIX)) == live
    reopened = Repo(store, codec=codec)
    for commit, expected in history.items():
        assert reopened.snapshot(commit=commit)["log"] == expected
