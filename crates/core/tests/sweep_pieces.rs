//! A sweep marks without the lease and removes in pieces, the lease
//! given up between them: what a writer lands while the sweep marks, or
//! between two pieces, comes to hold stays, and a sweep that stops part
//! way is finished by the next one. A sweep also gives live commits
//! without an added list, as older kvgit wrote them, a list that names
//! all their trees hold beyond their first parents', a batch at a time.

mod common;

use common::{Store, op};
use kvgit_core::added::Added;
use kvgit_core::error::Error;
use kvgit_core::gc::{BACKFILL_BATCH, BACKFILL_BUDGET};
use kvgit_core::json::{Value, loads};
use kvgit_core::keyset::shape;
use kvgit_core::layout::{
    GC_LEASE_KEY, ROOT_COMMIT, added_key, blob_key, commit_root, commit_time, expired_key,
    parent_commit,
};
use kvgit_core::lease::lease_expiry;
use kvgit_core::machine::{Request, Step};
use kvgit_core::ops::{self, Op};
use std::collections::BTreeMap;

/// A sweep at `min_age` 0, removing `piece_keys` keys a piece, or as
/// many as the store's pace allows.
fn sweep(piece_keys: Option<i64>) -> Op {
    let mut args = vec![
        ("min_age".to_string(), Value::Int(0)),
        ("deep".to_string(), Value::Bool(false)),
        ("wait".to_string(), Value::Bool(true)),
        ("lease_ttl".to_string(), Value::Float(30.0)),
    ];
    if let Some(n) = piece_keys {
        args.push(("piece_keys".to_string(), Value::Int(n)));
    }
    ops::call("gc", Value::Object(args)).unwrap()
}

fn deep_sweep() -> Op {
    let args = vec![
        ("min_age".to_string(), Value::Int(0)),
        ("deep".to_string(), Value::Bool(true)),
        ("wait".to_string(), Value::Bool(true)),
        ("lease_ttl".to_string(), Value::Float(30.0)),
    ];
    ops::call("gc", Value::Object(args)).unwrap()
}

/// `main` at a live commit, with the commits of `orphans` made on it
/// first and then left behind, older than the sweep's cutoff.
fn with_orphans(orphans: &[&[(&str, &str)]]) -> (Store, Vec<String>) {
    let mut store = Store::new();
    let made = orphans.iter().map(|sets| store.commit(sets)).collect();
    store.set_head("main", ROOT_COMMIT);
    store.commit(&[("a", "live")]);
    store.clock += 10.0;
    (store, made)
}

#[test]
fn a_commit_between_pieces_keeps_what_it_shares_with_an_orphan() {
    let (mut store, orphans) = with_orphans(&[&[("x", "shared"), ("y", "orphan only")]]);
    let orphan = orphans[0].clone();
    let mut landed = None;
    let result = store.run(sweep(Some(1)), |store, r| {
        if matches!(r, Request::Wait(_)) && landed.is_none() {
            // The orphan's root went first; its content is still there.
            assert!(!store.data.contains_key(&commit_root(&orphan)));
            assert!(store.data.contains_key(&blob_key(b"shared")));
            landed = Some(store.commit(&[("z", "shared")]));
        }
    });
    assert_eq!(result, Ok(Value::Int(1)));
    let head = landed.expect("no gap between pieces");
    let values = store.read_all(&head);
    assert_eq!(values["z"], "shared");
    assert_eq!(values["a"], "live");
    assert!(!store.data.contains_key(&blob_key(b"orphan only")));
}

#[test]
fn a_head_moved_to_an_orphan_between_pieces_brings_it_back() {
    let (mut store, orphans) = with_orphans(&[&[("k1", "one"), ("k2", "two")], &[("k3", "three")]]);
    let mut back = None;
    let result = store.run(sweep(Some(1)), |store, r| {
        if matches!(r, Request::Wait(_)) && back.is_none() {
            // One orphan's root went with the first piece; a branch now
            // names the other.
            let kept = orphans
                .iter()
                .find(|c| store.data.contains_key(&commit_root(c)))
                .expect("both roots went in one piece")
                .clone();
            store.set_head("back", &kept);
            back = Some(kept);
        }
    });
    assert_eq!(result, Ok(Value::Int(1)));
    let back = back.unwrap();
    let values = store.read_all(&back);
    let mut expected = vec![("k1", "one"), ("k2", "two")];
    if back == orphans[1] {
        expected.push(("k3", "three"));
    }
    let expected: BTreeMap<String, String> = expected
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect();
    assert_eq!(values, expected);
}

#[test]
fn a_sweep_that_stops_part_way_is_finished_by_the_next() {
    let (mut store, _) = with_orphans(&[
        &[("k0", "orphan 0"), ("s", "one")],
        &[("k1", "orphan 1")],
        &[("k2", "orphan 2"), ("s", "two")],
    ]);
    let mut whole = store.clone();
    assert_eq!(whole.run(sweep(None), |_, _| {}), Ok(Value::Int(3)));

    // Three pieces take the roots; the sweep dies in the gap after the
    // fifth, with content and records left, the lease given up.
    let mut op = sweep(Some(1));
    let mut step = op.resume_at(store.clock, None);
    let mut gaps = 0;
    while let Step::Request(r) = step {
        if matches!(r, Request::Wait(_)) {
            gaps += 1;
            if gaps == 5 {
                break;
            }
        }
        let reply = store.perform(r);
        step = op.resume_at(store.clock, Some(reply));
    }
    assert_eq!(gaps, 5);
    drop(op);
    assert_ne!(store.keys(), whole.keys());

    assert_eq!(store.run(sweep(None), |_, _| {}), Ok(Value::Int(0)));
    assert_eq!(store.keys(), whole.keys());
}

/// Whether `r` is the mark phase's read of every parent record, after
/// its scans of heads and commits.
fn reading_parents(r: &Request) -> bool {
    matches!(r, Request::Items(prefix) if prefix == "__parent_commit__")
}

fn lease_held(store: &Store) -> bool {
    lease_expiry(store.data.get(GC_LEASE_KEY).map(Vec::as_slice)) > store.clock
}

#[test]
fn a_sweep_with_nothing_to_remove_never_takes_the_lease() {
    let (mut store, _) = with_orphans(&[]);
    let mut writes = 0;
    let result = store.run(sweep(None), |_, r| {
        if matches!(r, Request::Cas(_)) {
            writes += 1;
        }
    });
    assert_eq!(result, Ok(Value::Int(0)));
    assert_eq!(writes, 0);
    assert!(!store.data.contains_key(GC_LEASE_KEY));
}

#[test]
fn a_commit_while_the_sweep_marks_keeps_what_it_shares_with_an_orphan() {
    // The commit lands after the sweep scanned commits: its records read
    // as those of a commit whose root is gone, its list as one that
    // outlived its commit, until the check before the first piece.
    let (mut store, _) = with_orphans(&[&[("x", "shared"), ("y", "orphan only")]]);
    let mut landed = None;
    let result = store.run(sweep(None), |store, r| {
        if reading_parents(r) && landed.is_none() {
            assert!(!lease_held(store), "the sweep marks under the lease");
            landed = Some(store.commit(&[("z", "shared")]));
        }
    });
    assert_eq!(result, Ok(Value::Int(1)));
    let landed = landed.unwrap();
    for key in [parent_commit(&landed), commit_time(&landed)] {
        assert!(store.data.contains_key(&key), "{key} went");
    }
    let values = store.read_all(&landed);
    assert_eq!(values["z"], "shared");
    assert_eq!(values["a"], "live");
    assert!(!store.data.contains_key(&blob_key(b"orphan only")));
}

#[test]
fn a_head_moved_to_an_orphan_while_the_sweep_marks_brings_it_back() {
    let (mut store, orphans) = with_orphans(&[&[("k1", "one")], &[("k2", "two")]]);
    let tip = orphans[1].clone();
    let mut moved = false;
    let result = store.run(sweep(None), |store, r| {
        if reading_parents(r) && !moved {
            store.set_head("back", &tip);
            moved = true;
        }
    });
    assert_eq!(result, Ok(Value::Int(0)));
    let values = store.read_all(&tip);
    assert_eq!(values["k1"], "one");
    assert_eq!(values["k2"], "two");
    assert!(store.data.contains_key(&commit_root(&orphans[0])));
}

/// Forty keys, enough for a tree of more than one level.
fn forty() -> Vec<(String, String)> {
    (0..40)
        .map(|i| (format!("k{i}"), format!("v{i}")))
        .collect()
}

fn pairs(sets: &[(String, String)]) -> Vec<(&str, &str)> {
    sets.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect()
}

#[test]
fn a_sweep_gives_old_commits_the_lists_they_would_have_written() {
    let mut store = Store::new();
    store.commit(&pairs(&forty()));
    store.commit(&[("k3", "changed"), ("k17", "changed too"), ("new", "n")]);
    let head = store.head("main");
    store.change(&head, &[], &["k5", "k6", "k7", "k8", "k9"]);
    store.commit(&[("k1", "once more")]);
    let written = store.drop_lists();
    assert_eq!(written.len(), 4);

    assert_eq!(store.run(sweep(None), |_, _| {}), Ok(Value::Int(0)));
    assert_eq!(store.lists(), written);
}

#[test]
fn a_merge_gets_a_list_of_all_it_holds_beyond_its_first_parent() {
    // Written on its second parent's tree, a merge's own list need not
    // name what it took from that parent; the backfilled one must.
    let mut store = Store::new();
    let base = store.commit(&pairs(&forty()));
    store.commit(&[("k1", "ours")]);
    let merge = store.change(&base, &[("k2", "theirs"), ("k30", "theirs too")], &["k4"]);
    let parents = store.parents(&merge);
    assert_eq!(parents.len(), 2);
    store.drop_lists();

    store.run(sweep(None), |_, _| {}).unwrap();
    let list = Added::decode(&store.data[&added_key(&merge)]).unwrap();
    let (nodes, blobs) = store.contents(&merge);
    let (first_nodes, first_blobs) = store.contents(&parents[0]);
    for node in nodes {
        assert!(list.nodes.contains(&node) || first_nodes.contains(&node));
    }
    for blob in blobs {
        assert!(list.blobs.contains(&blob) || first_blobs.contains(&blob));
    }
}

#[test]
fn a_sweep_backfills_for_its_budget_and_leaves_the_rest_to_the_next() {
    let mut store = Store::new();
    for i in 0..BACKFILL_BATCH + 40 {
        let key = format!("k{i}");
        store.commit(&[(key.as_str(), "v")]);
    }
    let written = store.drop_lists();
    // Every write takes longer than the budget, so one batch is all.
    store
        .run(sweep(None), |s, r| {
            if matches!(r, Request::Cas(_)) {
                s.clock += BACKFILL_BUDGET * 2.0;
            }
        })
        .unwrap();
    assert_eq!(store.lists().len(), BACKFILL_BATCH);

    store.run(sweep(None), |_, _| {}).unwrap();
    assert_eq!(store.lists(), written);
}

#[test]
fn a_commit_missing_a_node_of_its_own_gets_no_list() {
    let mut store = Store::new();
    store.commit(&pairs(&forty()));
    let damaged = store.commit(&[("k1", "changed")]);
    let after = store.commit(&[("k2", "changed")]);
    store.drop_lists();
    let root = loads(&store.data[&commit_root(&damaged)]).unwrap();
    store
        .data
        .remove(&format!("{}{}", shape().prefix, root.as_str().unwrap()));

    store.run(sweep(None), |_, _| {}).unwrap();
    assert!(!store.data.contains_key(&added_key(&damaged)));
    // Its child's list is read against an empty tree there: more than
    // the child added, which is safe.
    assert!(store.data.contains_key(&added_key(&after)));
}

/// `main` at C over A, a commit older kvgit wrote (no list) holding
/// `x=a, y=b`, through B, which set `x=c`, and C, which set it back:
/// C's tree is A's, so C's list names A's root, while `b` is in no
/// list at all. The new commits hold `b` only through A's walk.
fn back_to_an_older_tree() -> (Store, String, String) {
    let mut store = Store::new();
    let a = store.commit(&[("x", "a"), ("y", "b")]);
    store.data.remove(&added_key(&a));
    store.commit(&[("x", "c")]);
    let c = store.commit(&[("x", "a")]);
    assert_eq!(store.data[&commit_root(&a)], store.data[&commit_root(&c)]);
    (store, a, c)
}

#[test]
fn a_deep_sweep_keeps_what_an_unlisted_commit_holds_under_a_listed_node() {
    let (mut store, _, c) = back_to_an_older_tree();
    store.run(deep_sweep(), |_, _| {}).unwrap();
    assert_eq!(store.read_all(&c)["y"], "b");
}

#[test]
fn an_orphan_listing_what_an_unlisted_commit_holds_under_a_listed_node_takes_none_of_it() {
    let (mut store, _, c) = back_to_an_older_tree();
    // An orphan that wrote `y=b` again lists `b` as its own.
    store.commit(&[("y", "b"), ("z", "orphan")]);
    store.set_head("main", &c);
    store.clock += 10.0;
    assert_eq!(store.run(sweep(None), |_, _| {}), Ok(Value::Int(1)));
    assert_eq!(store.read_all(&c)["y"], "b");
}

#[test]
fn an_orphan_whose_parents_dont_read_is_removed_all_the_same() {
    let (mut store, orphans) = with_orphans(&[&[("o", "orphaned")]]);
    store
        .data
        .insert(parent_commit(&orphans[0]), b"not a record".to_vec());
    assert_eq!(store.run(sweep(None), |_, _| {}), Ok(Value::Int(1)));
    assert!(!store.data.contains_key(&commit_root(&orphans[0])));
}

#[test]
fn a_live_commit_whose_parents_dont_read_stops_the_sweep() {
    let (mut store, _) = with_orphans(&[&[("o", "orphaned")]]);
    let head = store.head("main");
    store
        .data
        .insert(parent_commit(&head), b"not a record".to_vec());
    let before = store.keys();
    assert!(matches!(
        store.run(sweep(None), |_, _| {}),
        Err(Error::Malformed(_))
    ));
    assert_eq!(store.keys(), before);
}

/// `a`, then `b` and `c` on top of it, on `main`, `b`'s root lost.
fn a_commit_without_its_root() -> (Store, [String; 3]) {
    let mut store = Store::new();
    let a = store.commit(&[("a", "one")]);
    let b = store.commit(&[("b", "two")]);
    let c = store.commit(&[("c", "three")]);
    store.data.remove(&commit_root(&b));
    store.clock += 10.0;
    (store, [a, b, c])
}

fn all_three() -> BTreeMap<String, String> {
    [("a", "one"), ("b", "two"), ("c", "three")]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect()
}

#[test]
fn a_live_commit_without_its_root_keeps_its_records() {
    let (mut store, [_, b, c]) = a_commit_without_its_root();
    assert_eq!(store.run(sweep(None), |_, _| {}), Ok(Value::Int(0)));
    assert!(store.data.contains_key(&parent_commit(&b)));
    assert!(store.data.contains_key(&added_key(&b)));
    store.run(deep_sweep(), |_, _| {}).unwrap();
    assert_eq!(store.read_all(&c), all_three());
}

#[test]
fn a_commit_without_its_root_reached_before_a_piece_keeps_its_records() {
    let (mut store, [a, b, c]) = a_commit_without_its_root();
    store.set_head("main", &a);
    let mut moved = false;
    let result = store.run(sweep(None), |store, r| {
        if reading_parents(r) && !moved {
            store.set_head("back", &c);
            moved = true;
        }
    });
    assert_eq!(result, Ok(Value::Int(0)));
    assert!(store.data.contains_key(&parent_commit(&b)));
    assert!(store.data.contains_key(&added_key(&b)));
    store.run(deep_sweep(), |_, _| {}).unwrap();
    assert_eq!(store.read_all(&c), all_three());
}

#[test]
fn an_orphan_whose_parent_was_swept_is_kept_whole_once_a_head_names_it() {
    // Two orphans, the first old enough to go, the second not.
    let mut store = Store::new();
    let old = store.commit(&[("a", "old"), ("b", "old b")]);
    store.clock += 100.0;
    let young = store.commit(&[("c", "young")]);
    let whole = store.read_all(&young);
    store.set_head("main", ROOT_COMMIT);
    store.data.remove("__branch_head_prev__main");
    store.clock += 10.0;
    let sweep_at = |min_age| {
        let args = vec![
            ("min_age", Value::Int(min_age)),
            ("deep", Value::Bool(true)),
            ("wait", Value::Bool(true)),
            ("lease_ttl", Value::Float(30.0)),
        ];
        op("gc", args)
    };
    assert_eq!(store.run(sweep_at(50), |_, _| {}), Ok(Value::Int(1)));
    assert!(!store.data.contains_key(&commit_root(&old)));
    assert_eq!(store.read_all(&young), whole);

    // The young one's list names only what it added; the rest was marked
    // by its parent's, which is gone.
    store.set_head("main", &young);
    // (The root commit goes, no history reaching it now.)
    store.run(sweep_at(0), |_, _| {}).unwrap();
    assert_eq!(store.read_all(&young), whole);
    let next = store.commit(&[("d", "next")]);
    store.run(sweep_at(0), |_, _| {}).unwrap();
    assert_eq!(store.read_all(&next).len(), whole.len() + 1);
}

#[test]
fn a_commit_on_one_a_sweep_takes_meanwhile_is_refused() {
    // A worktree at a commit its branch was moved away from.
    let (mut store, orphans) = with_orphans(&[&[("x", "orphan's")]]);
    let args = store.change_args("main", &orphans[0], &orphans[0], &[("y", "mine")], &[]);
    let mut swept = false;
    let result = store.run(ops::commit(args), |store, r| {
        // Its tree has been read, and its nodes are about to land.
        let lands = matches!(r, Request::Cas(cas) if cas.writes.len() > 2);
        if lands && !swept {
            swept = true;
            assert_eq!(store.run(sweep(None), |_, _| {}), Ok(Value::Int(1)));
        }
    });
    let commit = orphans[0].clone();
    assert_eq!(result, Err(Error::UnknownCommit { commit }));
    assert!(swept);
    assert_eq!(store.read_all(&store.head("main"))["a"], "live");
}

#[test]
fn a_commit_on_one_a_sweep_took_before_is_refused_not_read_as_empty() {
    let mut store = Store::new();
    let first = store.commit(&[("a", "1")]);
    let gone = store.commit(&[("b", "1")]);
    let on = |store: &mut Store| store.commit_from("main", &gone, &[("c", "1")]);
    store.set_head("main", &first);
    store.clock += 10.0;
    let mut half = store.clone();
    store.run(sweep(None), |_, _| {}).unwrap();
    let refused = Err(Error::UnknownCommit {
        commit: gone.clone(),
    });
    assert_eq!(on(&mut store), refused);
    // A sweep part way: the root gone, and a record of expiry not yet.
    half.data.remove(&commit_root(&gone));
    half.data.insert(expired_key(&gone), b"1.0".to_vec());
    assert_eq!(on(&mut half), refused);
    assert_eq!(store.head("main"), first);
    assert_eq!(half.head("main"), first);
}
