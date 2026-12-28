"""kvgit error types.

Everything kvgit raises about the state of a store derives from
:class:`KvgitError`. Arguments that are invalid on their face — a
malformed name, two refs where one is expected — raise ``ValueError``.
"""


class KvgitError(Exception):
    """Base class for kvgit's errors."""


class ConcurrencyError(KvgitError):
    """Raised when a concurrent write wins a race this call cannot merge past.

    Another writer moved the branch between when this call read it and
    when it tried to publish. Nothing was changed; refresh and retry.
    """


class BranchMovedError(ConcurrencyError):
    """Raised by a commit made with ``on_moved="raise"`` that found its
    branch moved: the branch's head is no longer the commit the handle
    is based on. Nothing was published and pending changes are kept;
    refresh and redo the work, or give up.

    Also raised by ``branches.delete(name, expected=commit)`` for a
    branch that isn't at ``commit``; nothing was deleted.

    Attributes:
        branch: The branch.
        base: The commit the handle is based on (or the delete
            expected), which the branch no longer names.
        head: The branch's head as the call found it.
    """

    def __init__(
        self, branch: str, base: str, head: str, message: str | None = None
    ) -> None:
        self.branch = branch
        self.base = base
        self.head = head
        super().__init__(
            message
            or f"Branch '{branch}' moved from {base} to {head}; nothing was committed"
        )


class MergeConflict(KvgitError):
    """Raised when a three-way merge encounters unresolvable conflicts.

    Attributes:
        conflicting_keys: The set of keys that could not be auto-merged.
        merge_errors: Exceptions raised by merge functions, by key.
    """

    def __init__(
        self,
        conflicting_keys: set[str],
        merge_errors: dict[str, Exception] | None = None,
    ) -> None:
        self.conflicting_keys = conflicting_keys
        self.merge_errors = merge_errors or {}
        keys_str = ", ".join(sorted(conflicting_keys))
        super().__init__(f"Merge conflict on keys: {keys_str}")


class UnknownBranchError(KvgitError, KeyError):
    """Raised for a branch that does not exist — opening it, reading its
    head, deleting it, or committing to it after it was deleted.

    A ``KeyError`` too, since ``repo.branches`` is a mapping: its
    ``get()`` and ``in`` answer for a missing branch rather than raise.
    """

    __str__ = Exception.__str__  # the message, unquoted as KeyError would


class UnknownTagError(KvgitError, KeyError):
    """Raised for a tag that does not exist. A ``KeyError`` too, since
    ``repo.tags`` is a mapping."""

    __str__ = Exception.__str__


class UnknownCommitError(KvgitError):
    """Raised for a commit that is not in the store."""


class MissingContentError(KvgitError):
    """Raised for a commit that is in the store when something it held is
    not: a tree node or a value is gone. A read, listing, diff or merge
    that needs it raises this rather than answer as if it were absent,
    and no branch or tag can be put at the commit. Nothing is written."""


class ExpiredCommitError(MissingContentError):
    """Raised for a commit whose contents have expired: the store keeps
    its records, and :meth:`Repo.expire` took what it held."""


class BranchExistsError(KvgitError):
    """Raised when creating a branch under a name already taken."""


class TagExistsError(KvgitError):
    """Raised when creating a tag under a name already taken. Tags never
    move: delete the tag first to point the name elsewhere."""


class CorruptHeadError(KvgitError):
    """Raised for a branch whose HEAD is present but unusable and could
    not be recovered from its backup. ``Repo.repair_head`` is the way
    back; see the HEAD recovery notes in the API reference."""


class StorageVersionError(KvgitError):
    """Raised for a store stamped with a storage layout this code does not
    read, or one older than any it supports. Nothing is written to it."""


class IntegrityError(KvgitError):
    """Raised for a commit from another store that doesn't check out: its
    hash or its parents' generations don't match what it carries, or a
    parent it needs never came. Nothing of it is written."""


class GcBusy(KvgitError):
    """Raised when a sweep cannot take the store's GC lease because
    another sweep holds an unexpired one. ``Repo.gc(wait=False)`` raises
    it; by default ``gc`` waits instead. The lease carries an expiry, so
    a holder that dies without releasing it blocks nothing past that
    point."""
