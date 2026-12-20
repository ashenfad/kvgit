"""Disposable ordered index over the names at an immutable keyset root.

Pages form a copy-on-write B+ tree. Leaves are sorted keys. A branch stores
(maximum key, child digest) pairs. Only a prefix read can populate the index.
No records here participate in commit identity, transfer or reachability.
"""

from __future__ import annotations

import hashlib
import json
import logging
from bisect import bisect_left
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING

from .kv.base import KVStore, prefix_upper_bound

if TYPE_CHECKING:
    from .repo import Commit, Repo

_LOG = logging.getLogger(__name__)
_NAMESPACE = "kvgit:ordered:v1:"
_ROOT = _NAMESPACE + "root:"
_PAGE = _NAMESPACE + "page:"
_FANOUT = 128
_LOOKBACK = 8
# A fence is inclusive. The last child also takes insertions above its maximum.
_Fence = tuple[str, str]


class _Miss(Exception):
    """An absent or damaged cache record."""


def _hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _pointer(root: str, page: str) -> bytes:
    # Bind the pointer to this exact authoritative root.
    return (_hash((root + ":" + page).encode()) + ":" + page).encode()


def _get_pointer(store: KVStore, root: str) -> str | None:
    raw = store.get(_ROOT + root)
    if raw is None:
        return None
    if not raw.isascii():
        raise _Miss
    page = raw[65:].decode("ascii")
    if len(page) != 64 or raw != _pointer(root, page):
        raise _Miss
    return page


def _pages(store: KVStore, digests: Iterable[str]):
    names = [_PAGE + d for d in digests]
    found = store.get_many(names)
    for name in names:
        data = found.get(name)
        if data is None or _PAGE + _hash(data) != name:
            raise _Miss
        yield json.loads(data)


def _lookup(store: KVStore, page: str, prefixes: tuple[str, ...]) -> list[str]:
    ranges = [(p, prefix_upper_bound(p)) for p in prefixes]
    level = [page]
    result = []
    while level:
        children = []
        for branch, entries in _pages(store, level):
            if not branch:
                result.extend(k for k in entries if k.startswith(prefixes))
                continue
            previous = None
            for maximum, digest in entries:
                if any(
                    lo <= maximum and (previous is None or hi is None or previous < hi)
                    for lo, hi in ranges
                ):
                    children.append(digest)
                previous = maximum
        level = children
    return result


class _Builder:
    def __init__(self, store: KVStore) -> None:
        self.store = store
        self.writes: dict[str, bytes] = {}

    def pack(self, entries: list, *, branch: bool) -> list[_Fence]:
        # Distribute overflow evenly. Repeated insertions near the front
        # of a full page would otherwise leave a trail of singleton pages.
        if not entries:
            return []
        count = (len(entries) + _FANOUT - 1) // _FANOUT
        width = (len(entries) + count - 1) // count
        refs = []
        for start in range(0, len(entries), width):
            chunk = entries[start : start + width]
            data = json.dumps([branch, chunk], separators=(",", ":")).encode()
            digest = _hash(data)
            self.writes[_PAGE + digest] = data
            refs.append((chunk[-1][0] if branch else chunk[-1], digest))
        return refs

    def edit(self, page: str, added: frozenset[str], removed: frozenset[str]) -> str:
        if not added and not removed:
            return page
        # Route every change to a leaf. Batch the touched pages at each
        # depth and remember just the paths that need rewriting.
        changes = {page: set(added | removed)}
        levels = []
        while True:
            pages = dict(zip(changes, _pages(self.store, changes), strict=True))
            if not next(iter(pages.values()))[0]:
                break
            levels.append(pages)
            below: dict[str, set[str]] = {}
            for digest, (_, refs) in pages.items():
                maxima = [r[0] for r in refs]
                for key in changes[digest]:
                    pos = min(bisect_left(maxima, key), len(refs) - 1)
                    below.setdefault(refs[pos][1], set()).add(key)
            changes = below
        replaced = {}
        for digest, (_, keys) in pages.items():
            current = (set(keys) - removed) | (changes[digest] & added)
            replaced[digest] = self.pack(sorted(current), branch=False)
        for level in reversed(levels):
            updated = {}
            for digest, (_, refs) in level.items():
                children = []
                for maximum, child in refs:
                    children.extend(replaced.get(child, [(maximum, child)]))
                updated[digest] = self.pack(children, branch=True)
            replaced = updated
        return self.finish(replaced[page])

    def finish(self, refs: list[_Fence]) -> str:
        if not refs:
            data = b"[false,[]]"
            self.writes[_PAGE + _hash(data)] = data
            return _hash(data)
        while len(refs) > 1:
            refs = self.pack(refs, branch=True)
        return refs[0][1]

    def publish(self, root: str, page: str) -> None:
        # A missing page is a cache miss, including after an interrupted
        # write or concurrent eviction. No partial result escapes _lookup.
        self.writes[_ROOT + root] = _pointer(root, page)
        self.store.set_many(self.writes)


def _derive(repo: Repo, target: Commit, builder: _Builder) -> str | None:
    # Use the actual landed diff. Pending writes alone would be wrong for
    # partial commits, merges and writers racing to advance the same branch.
    parent = target
    for _ in range(_LOOKBACK):
        if not parent.parents:
            break
        parent = repo.get_commit(parent.parents[0])
        page = _get_pointer(builder.store, parent.root)
        if page is not None:
            diff = repo.diff(parent.hash, target.hash)
            return builder.edit(page, diff.added, diff.removed)
    return None


def select(
    repo: Repo, commit: str, prefixes: tuple[str, ...], walk: Callable[[], list[str]]
) -> list[str]:
    """Resolve only committed keys. Pending writes belong to the host."""
    if not prefixes:
        return []
    if not repo.key_index or "" in prefixes:
        return [k for k in walk() if k.startswith(prefixes)]
    target = repo.get_commit(commit)
    store = repo.store
    try:
        page = _get_pointer(store, target.root)
        if page is not None:
            return _lookup(store, page, prefixes)
        builder = _Builder(store)
        page = _derive(repo, target, builder)
        if page is not None:
            builder.publish(target.root, page)
            return _lookup(store, page, prefixes)
    except _Miss:
        pass
    except Exception:  # noqa: BLE001 - optional cache, including backend errors
        _LOG.warning("Ordered index unavailable, walking keyset", exc_info=True)
        return [k for k in walk() if k.startswith(prefixes)]

    keys = sorted(walk())
    try:
        builder = _Builder(store)
        page = builder.finish(builder.pack(keys, branch=False))
        builder.publish(target.root, page)
    except Exception:  # noqa: BLE001 - read-only stores can still answer the query
        _LOG.warning("Could not populate ordered index", exc_info=True)
    return [k for k in keys if k.startswith(prefixes)]


def clear(store: KVStore) -> None:
    """Evict derived data only. Quiesce prefix readers for a complete purge."""
    keys = list(store.keys(_NAMESPACE))
    for start in range(0, len(keys), 512):
        store.remove_many(keys[start : start + 512])
