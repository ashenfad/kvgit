"""History read with restore rules: a commit that put an earlier state
back counts as made on that one alone."""

import random
from itertools import combinations

import pytest

from kvgit import ExpiredCommitError, Repo, RestoreRule
from kvgit.kv.memory import Memory

RULES = [RestoreRule("restore_of", has={"tool": "back"})]


def _history(seed: int, store) -> tuple[Repo, dict[str, tuple[str, ...]]]:
    """A random history of a few branches that merge and go back, and
    each commit's parents as the rules read them."""
    rng = random.Random(seed)
    repo = Repo(store, codec="bytes")
    trees = [repo.worktree("b0", create=True)]
    read: dict[str, tuple[str, ...]] = {trees[0].head: ()}
    made = {0: [trees[0].head]}
    for n in range(rng.randint(8, 40)):
        i = rng.randrange(len(trees))
        wt, head = trees[i], trees[i].head
        what = rng.choice(["commit", "commit", "merge", "merge", "back", "fork"])
        if what == "fork" and len(trees) < 5:
            name = f"b{len(trees)}"
            repo.branches.create(name, rng.choice(made[i]))
            trees.append(repo.worktree(name))
            made[len(trees) - 1] = [trees[-1].head]
            continue
        if what == "merge":
            theirs = rng.choice(trees).head
            if theirs == head:
                continue
            wt.merge(commit=theirs, base=head)
            read[wt.head] = (head, theirs)
        elif what == "back":
            # Mostly the branch's own commits; now and then another's,
            # which is no ancestor.
            line = made[i] if rng.random() < 0.9 else rng.choice(list(made.values()))
            to = rng.choice(line)
            wt["k"] = str(n).encode()
            wt.commit(info={"tool": "back", "restore_of": to})
            read[wt.head] = (to,)
        else:
            wt[f"k{n}"] = str(n).encode()
            wt.commit(info={"tool": "edit", "restore_of": rng.choice(made[i])})
            read[wt.head] = (head,)
        made[i].append(wt.head)
    return repo, read


def _above(read, commit):
    """``commit`` and all it descends from, as the rules read history."""
    out, stack = set(), [commit]
    while stack:
        c = stack.pop()
        if c not in out:
            out.add(c)
            stack.extend(read[c])
    return out


def _bases(read, a, b):
    """The best common ancestors, from the definition."""
    common = _above(read, a) & _above(read, b)
    below = {x for c in common for x in _above(read, c) - {c}}
    return common - below


@pytest.mark.parametrize("generations", [True, False])
@pytest.mark.parametrize("seed", range(60))
def test_the_base_is_the_lowest_ancestor_as_the_rules_read_it(seed, generations):
    store = Memory()
    repo, read = _history(seed, store)
    if not generations:  # as written before commits stored them
        store.remove_many(*[k for k in store.keys() if k.startswith("__parent_gens__")])
        repo = Repo(store, codec="bytes")
    commits = random.Random(seed).sample(sorted(read), min(12, len(read)))
    for a, b in combinations(commits, 2):
        expected = min(_bases(read, a, b), default=None)
        assert repo.merge_base(a, b, restores=RULES) == expected


@pytest.mark.parametrize("seed", range(60))
def test_an_expiry_keeps_every_base_in_both_readings(seed):
    store = Memory()
    repo, read = _history(seed, store)
    repo.expire(older_than=0, min_age=0, restores=RULES)
    for a, b in combinations(sorted(set(repo.branches.values())), 2):
        for base in _bases(read, a, b) | {repo.merge_base(a, b)}:
            assert not repo.get_commit(base).expired


@pytest.mark.parametrize(
    "held, fits",
    [
        ({"b": [{"y": 1, "x": 2}], "a": 1}, True),
        ({"b": [{"y": 1, "x": 3}], "a": 1}, False),
        ({"b": [{"y": 1, "x": 2}]}, False),
        ({"b": [{"y": 1, "x": 2}], "a": 1, "c": 1}, False),
        ({"b": [{"y": 1, "x": 2}, 1], "a": 1}, False),
    ],
)
def test_a_rule_matches_objects_whatever_their_key_order(held, fits):
    rules = [RestoreRule("to", has={"mark": {"a": 1, "b": [{"x": 2, "y": 1}]}})]
    repo = Repo(Memory(), codec="bytes")
    wt = repo.worktree("main", create=True)
    wt["k"] = b"1"
    wt.commit()
    first = wt.head
    wt["k"] = b"2"
    wt.commit()
    later = wt.head
    wt["k"] = b"1"
    wt.commit(info={"to": first, "mark": held})
    base = repo.merge_base(wt.head, later, restores=rules)
    assert base == (first if fits else later)


def test_a_merge_from_a_named_base():
    repo = Repo(Memory(), codec="bytes")
    main = repo.worktree("main", create=True)
    main["seed"] = b"s"
    start = main.commit().commit
    repo.branches.create("side", start)
    side = repo.worktree("side")
    side["one"] = b"1"
    side.commit()
    main.merge(branch="side", fast_forward=False)
    del main["one"]
    main.commit(info={"tool": "back", "restore_of": start})
    head = main.head

    assert main.merge(branch="side").strategy == "no_op"
    base = repo.merge_base(head, side.head, restores=RULES)
    assert base == start
    result = main.merge(branch="side", base=base)
    assert result.strategy == "three_way" and result.carried_keys == ("one",)
    assert main["one"] == b"1"
    assert repo.get_commit(main.head).parents == (head, side.head)


def test_an_expired_base_fails_and_writes_nothing():
    repo = Repo(Memory(), codec="bytes")
    main = repo.worktree("main", create=True)
    for value in (b"1", b"2", b"3"):
        main["k"] = value
        main.commit()
    old = repo.get_commit(repo.get_commit(main.head).parents[0]).parents[0]
    repo.branches.create("side", main.head)
    side = repo.worktree("side")
    side["x"] = b"x"
    side.commit()
    repo.expire(older_than=0, min_age=0)
    head = main.head
    with pytest.raises(ExpiredCommitError):
        main.merge(branch="side", base=old)
    assert main.head == repo.branches["main"] == head
