//! Expiry takes the contents of old commits and leaves their records.
//! Whatever writers, other sweeps and crashes do beside it, a commit is
//! either whole or recorded as expired, every head and tag is whole, and
//! nothing is left that only a deep sweep would find.

mod common;

use common::{Store, op};
use kvgit_core::error::Error;
use kvgit_core::json::{Value, dumps, loads};
use kvgit_core::layout::{
    BRANCH_HEAD_PREFIX, BRANCH_HEAD_PREV_PREFIX, COMMIT_ROOT_PREFIX, EXPIRED_PREFIX, GC_LEASE_KEY,
    IN_FLIGHT_PREFIX, ROOT_COMMIT, STORAGE_VERSION_KEY, added_key, blob_key, branch_head,
    commit_root, commit_time, expired_key, in_flight_key, info_key, parent_commit, sync_head,
    sync_mark,
};
use kvgit_core::machine::{Cas, Reply, Request, Step};
use kvgit_core::ops::{self, Op};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

fn text(s: &str) -> Value {
    Value::Str(s.into())
}

fn sweep_args(piece_keys: Option<i64>) -> Vec<(&'static str, Value)> {
    let mut args = vec![
        ("min_age", Value::Int(0)),
        ("wait", Value::Bool(true)),
        ("lease_ttl", Value::Float(30.0)),
    ];
    args.extend(piece_keys.map(|n| ("piece_keys", Value::Int(n))));
    args
}

fn expire(older_than: f64, keep: &[&str], piece_keys: Option<i64>) -> Op {
    let mut args = sweep_args(piece_keys);
    args.push(("older_than", Value::Float(older_than)));
    args.push(("keep", Value::Array(keep.iter().map(|c| text(c)).collect())));
    op("expire", args)
}

fn gc(deep: bool, piece_keys: Option<i64>) -> Op {
    let mut args = sweep_args(piece_keys);
    args.push(("deep", Value::Bool(deep)));
    op("gc", args)
}

fn run(store: &mut Store, op: Op) -> Result<Value, Error> {
    store.run(op, |_, _| {})
}

fn expired(store: &Store, commit: &str) -> bool {
    store.data.contains_key(&expired_key(commit))
}

/// Which of `commits` have expired.
fn which(store: &Store, commits: &[String]) -> Vec<bool> {
    commits.iter().map(|c| expired(store, c)).collect()
}

/// `n` commits on `main`, ten seconds apart, each setting its own key
/// and the one key they all share, over enough keys for a tree of
/// several levels.
fn history(n: usize) -> (Store, Vec<String>) {
    let mut store = Store::new();
    let base: Vec<(String, String)> = (0..40)
        .map(|i| (format!("b{i}"), format!("base {i}")))
        .collect();
    let base: Vec<(&str, &str)> = base.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let mut made = vec![store.commit(&base)];
    for i in 1..n {
        store.clock += 10.0;
        made.push(store.commit(&[
            (&format!("k{i}"), &format!("own {i}")),
            ("s", &format!("s {i}")),
        ]));
    }
    (store, made)
}

/// Nothing a deep sweep would take is left.
fn assert_no_leftovers(store: &Store) {
    let mut deep = store.clone();
    run(&mut deep, gc(true, None)).unwrap();
    let left: Vec<_> = store.keys().difference(&deep.keys()).cloned().collect();
    assert!(left.is_empty(), "left behind: {left:?}");
}

#[test]
fn old_contents_go_and_records_stay() {
    let (mut store, c) = history(6);
    let before = store.clone();
    // Made at 0, 10, .. 50; it is 50. A state 25 seconds ago is c[2]'s,
    // made at 20 and replaced at 30.
    assert_eq!(run(&mut store, expire(25.0, &[], None)), Ok(Value::Int(2)));
    assert_eq!(which(&store, &c), [true, true, false, false, false, false]);
    for commit in &c[2..] {
        assert_eq!(store.read_all(commit), before.read_all(commit));
    }
    for commit in &c {
        for key in [
            commit_root(commit),
            parent_commit(commit),
            commit_time(commit),
        ] {
            assert_eq!(store.data[&key], before.data[&key]);
        }
    }
    // What a kept commit still holds stays, whoever made it.
    assert!(store.data.contains_key(&blob_key(b"base 3")));
    assert!(store.data.contains_key(&blob_key(b"own 1")));
    assert!(!store.data.contains_key(&blob_key(b"s 1")));
    assert_eq!(store.data[STORAGE_VERSION_KEY], b"5");
    assert_no_leftovers(&store);

    // Again: nothing new to take, so nothing is written.
    let after = store.data.clone();
    assert_eq!(run(&mut store, expire(25.0, &[], None)), Ok(Value::Int(0)));
    assert_eq!(run(&mut store, gc(false, None)), Ok(Value::Int(0)));
    assert_eq!(store.data, after);
    // A narrower window takes more, down to the head and its backup.
    store.clock += 1.0;
    assert_eq!(run(&mut store, expire(0.0, &[], None)), Ok(Value::Int(2)));
    assert_eq!(which(&store, &c), [true, true, true, true, false, false]);
    store.data.remove("__branch_head_prev__main");
    assert_eq!(run(&mut store, expire(0.0, &[], None)), Ok(Value::Int(1)));
    assert_eq!(store.read_all(&c[5]), before.read_all(&c[5]));
    assert_no_leftovers(&store);
}

#[test]
fn a_store_with_nothing_old_is_left_alone() {
    let (mut store, _) = history(4);
    let before = store.data.clone();
    assert_eq!(run(&mut store, expire(1e6, &[], None)), Ok(Value::Int(0)));
    assert_eq!(store.data, before);
}

#[test]
fn tags_the_callers_commits_and_fork_points_stay_whole() {
    let (mut store, c) = history(8);
    store
        .call(
            "create_tag",
            vec![
                ("name", text("t")),
                ("target", text(&c[1])),
                ("info", Value::Null),
            ],
        )
        .unwrap();
    store
        .call(
            "create_branch",
            vec![("name", text("side")), ("target", text(&c[4]))],
        )
        .unwrap();
    let side = store.commit_from("side", &c[4], &[("side", "1")]).unwrap();
    let side = store.commit_from("side", &side, &[("side", "2")]).unwrap();
    store.clock += 100.0;
    let before = store.clone();
    run(&mut store, expire(0.0, &[&c[2], "not a commit"], None)).unwrap();
    assert_eq!(
        which(&store, &c),
        [true, false, false, true, false, true, false, false]
    );
    for commit in [&c[1], &c[2], &c[4], &c[7], &side] {
        assert_eq!(store.read_all(commit), before.read_all(commit));
    }
    // So the two branches still merge.
    let merged = store.commit_from("main", &c[7], &[("m", "1")]).unwrap();
    store.commit_from("main", &c[7], &[("n", "1")]).unwrap();
    assert!(store.read_all(&merged).contains_key("m"));
    assert_no_leftovers(&store);
}

#[test]
fn a_commit_the_caller_keeps_stays_though_nothing_reaches_it() {
    let (mut store, c) = history(6);
    store.data.remove("__branch_head_prev__main");
    store.set_head("main", &c[2]);
    store.clock += 100.0;
    let before = store.clone();
    // What it descends from is history too, and expires as any does.
    assert_eq!(
        run(&mut store, expire(0.0, &[&c[4]], None)),
        Ok(Value::Int(3))
    );
    assert_eq!(which(&store, &c), [true, true, false, true, false, false]);
    assert_eq!(store.read_all(&c[4]), before.read_all(&c[4]));
    assert!(store.data.contains_key(&commit_root(&c[3])));
    assert!(!store.data.contains_key(&commit_root(&c[5])));
    // `gc` isn't told of it, and takes it.
    let mut swept = store.clone();
    assert_eq!(run(&mut swept, gc(false, None)), Ok(Value::Int(2)));
    store.set_head("kept", &c[4]);
    assert_no_leftovers(&store);
}

/// Expire everything old, `change` landing once the sweep has marked
/// and is about to take the lease.
fn expire_beside(store: &mut Store, change: impl FnOnce(&mut Store)) {
    run_beside(store, expire(0.0, &[], None), change);
}

fn run_beside(store: &mut Store, sweep: Op, change: impl FnOnce(&mut Store)) {
    let mut change = Some(change);
    store
        .run(sweep, |store, request| {
            if let Request::Cas(Cas { writes, .. }) = request
                && writes.iter().any(|(k, _)| k == GC_LEASE_KEY)
                && let Some(change) = change.take()
            {
                change(store);
            }
        })
        .unwrap();
    assert!(change.is_none(), "the sweep never took the lease");
}

#[test]
fn a_branch_made_meanwhile_keeps_what_it_would_merge_from() {
    let (mut store, c) = history(6);
    store
        .call(
            "create_branch",
            vec![("name", text("side")), ("target", text(&c[2]))],
        )
        .unwrap();
    let side = store.commit_from("side", &c[2], &[("side", "1")]).unwrap();
    store
        .call("delete_branch", vec![("name", text("side"))])
        .unwrap();
    store.clock += 100.0;
    let before = store.clone();
    expire_beside(&mut store, |store| store.set_head("side", &side));
    assert_eq!(which(&store, &c), [true, true, false, true, false, false]);
    for commit in [&c[2], &c[5], &side] {
        assert_eq!(store.read_all(commit), before.read_all(commit));
    }
    assert_no_leftovers(&store);
}

#[test]
fn a_branch_that_goes_back_meanwhile_keeps_what_it_would_merge_from() {
    let (mut store, c) = history(6);
    let at = vec![("name", text("side")), ("target", text(&c[4]))];
    store.call("create_branch", at).unwrap();
    store.commit_from("side", &c[4], &[("side", "1")]).unwrap();
    store.clock += 100.0;
    let before = store.clone();
    // `main` puts back the second commit, once the sweep has chosen.
    let go_back = |store: &mut Store| {
        let back = store.commit_from("main", &c[5], &[("k", "back")]).unwrap();
        let info = Value::Object(vec![("restored".into(), text(&c[1]))]);
        let info = dumps(&info, false).into_bytes();
        store.data.insert(info_key(&back), info);
    };
    let mut untold = store.clone();
    expire_beside(&mut untold, go_back);
    assert_eq!(which(&untold, &c), [true, true, true, true, false, false]);

    let mut args = sweep_args(None);
    args.push(("older_than", Value::Float(0.0)));
    args.push(("keep", Value::Array(vec![])));
    let rule = Value::Object(vec![
        ("to".into(), text("restored")),
        ("has".into(), Value::Object(vec![])),
        ("lacks".into(), Value::Array(vec![])),
    ]);
    args.push(("restores", Value::Array(vec![rule])));
    run_beside(&mut store, op("expire", args), go_back);
    assert_eq!(which(&store, &c), [true, false, true, true, false, false]);
    assert_eq!(store.read_all(&c[1]), before.read_all(&c[1]));
    assert_no_leftovers(&store);
}

#[test]
fn a_head_replaced_meanwhile_stays_as_its_branchs_backup() {
    let (mut store, c) = history(6);
    store.clock += 100.0;
    let before = store.clone();
    expire_beside(&mut store, |store| {
        for to in [&c[1], &c[5]] {
            let at = vec![("name", text("main")), ("target", text(to))];
            store.call("reset_branch", at).unwrap();
        }
    });
    assert!(!expired(&store, &c[1]));
    assert_eq!(store.read_all(&c[1]), before.read_all(&c[1]));
    assert_no_leftovers(&store);
}

#[test]
fn what_a_synced_branch_has_yet_to_send_stays_whole() {
    let (mut store, c) = history(8);
    store
        .data
        .insert(sync_head("main"), dumps(&text(&c[4]), false).into_bytes());
    store.data.insert(sync_mark("main"), b"true".to_vec());
    store.clock += 100.0;
    let mut never = store.clone();
    run(&mut store, expire(0.0, &[], None)).unwrap();
    assert_eq!(
        which(&store, &c),
        [true, true, true, true, false, false, false, false]
    );
    // One marked as syncing that never finished has all of it to send.
    never.data.remove(&sync_head("main"));
    assert_eq!(run(&mut never, expire(0.0, &[], None)), Ok(Value::Int(0)));
}

#[test]
fn nothing_can_be_put_at_or_made_on_an_expired_commit() {
    let (mut store, c) = history(6);
    store.clock += 100.0;
    run(&mut store, expire(0.0, &[], None)).unwrap();
    let old = &c[1];
    let gone = Err(Error::Expired {
        commit: old.clone(),
    });
    let at = |name: &str| vec![("name", text(name)), ("target", text(old))];
    let keys = store.keys();
    assert_eq!(store.call("create_branch", at("b")), gone);
    let mut tag = at("t");
    tag.push(("info", Value::Null));
    assert_eq!(store.call("create_tag", tag), gone);
    assert_eq!(store.call("reset_branch", at("main")), gone);
    let reference = vec![("commit", text(old)), ("recover", Value::Bool(false))];
    assert_eq!(store.call("resolve_ref", reference), gone);
    assert_eq!(
        store.call("diff", vec![("a", text(old)), ("b", text(&c[5]))]),
        gone
    );
    assert_eq!(
        store
            .call(
                "wire_walk",
                vec![("want", text(&c[5])), ("have", Value::Array(vec![]))]
            )
            .unwrap_err()
            .kind(),
        "expired"
    );
    assert_eq!(
        store
            .commit_from("main", old, &[("late", "1")])
            .unwrap_err(),
        Error::Expired {
            commit: old.clone()
        }
    );
    run(&mut store, gc(false, None)).unwrap();
    assert_eq!(store.keys(), keys);

    // Its records read as ever, and its history is still history.
    let commit = store
        .call("get_commit", vec![("commit", text(old))])
        .unwrap();
    assert_eq!(commit.get("expired"), Some(&Value::Bool(true)));
    let head = store
        .call("get_commit", vec![("commit", text(&c[5]))])
        .unwrap();
    assert_eq!(head.get("expired"), Some(&Value::Bool(false)));
    let ancestry = vec![("ancestor", text(old)), ("from", text(&c[5]))];
    assert_eq!(store.call("is_ancestor", ancestry), Ok(Value::Bool(true)));
}

#[test]
fn a_scan_for_a_lost_head_never_guesses_an_expired_commit() {
    let (mut store, c) = history(4);
    store.clock += 100.0;
    run(&mut store, expire(0.0, &[], None)).unwrap();
    for key in [
        commit_root(&c[3]),
        parent_commit(&c[3]),
        commit_root(&c[2]),
        parent_commit(&c[2]),
    ] {
        store.data.remove(&key);
    }
    store.data.remove(&branch_head("main"));
    let guess = store.call("recover_by_commit_scan", vec![("branch", text("main"))]);
    assert_eq!(guess, Ok(Value::Null));
}

#[test]
fn an_expired_orphan_goes_like_any_other() {
    let (mut store, c) = history(6);
    store.clock += 100.0;
    run(&mut store, expire(0.0, &[], None)).unwrap();
    store.data.remove("__branch_head_prev__main");
    store.set_head("main", ROOT_COMMIT);
    assert_eq!(run(&mut store, gc(false, None)), Ok(Value::Int(6)));
    for commit in &c {
        assert!(!store.data.keys().any(|k| k.contains(commit.as_str())));
    }
    assert_no_leftovers(&store);
}

#[test]
fn a_commit_without_a_list_expires_too() {
    let (mut store, c) = history(6);
    store.drop_lists();
    store.clock += 100.0;
    let before = store.clone();
    assert_eq!(run(&mut store, expire(0.0, &[], None)), Ok(Value::Int(4)));
    for commit in &c[4..] {
        assert_eq!(store.read_all(commit), before.read_all(commit));
    }
    assert!(!store.data.contains_key(&added_key(&c[1])));
    assert_no_leftovers(&store);
}

#[test]
fn an_expiry_that_stops_anywhere_is_finished_by_the_next_sweep() {
    let (store, c) = history(8);
    let mut whole = store.clone();
    whole.clock += 100.0;
    assert_eq!(
        run(&mut whole, expire(0.0, &[&c[2]], None)),
        Ok(Value::Int(5))
    );
    let stops = |keys: i64, stop: usize| {
        let mut store = store.clone();
        store.clock += 100.0;
        let mut op = expire(0.0, &[&c[2]], Some(keys));
        let mut step = op.resume_at(store.clock, None);
        let mut landed = 0;
        while let Step::Request(r) = step {
            let cas = matches!(r, Request::Cas(_));
            let reply = store.perform(r);
            landed += usize::from(cas);
            if landed == stop {
                break;
            }
            step = op.resume_at(store.clock, Some(reply));
        }
        (store, landed == stop)
    };
    for keys in [1, 7] {
        let mut stop = 1;
        loop {
            let (mut store, stopped) = stops(keys, stop);
            if !stopped {
                break;
            }
            store.clock += 60.0;
            for commit in &c {
                if !expired(&store, commit) {
                    assert_eq!(store.read_all(commit), whole_contents(&c, commit));
                }
            }
            // A plain sweep finishes what was begun, and an expiry the rest.
            run(&mut store, gc(false, None)).unwrap();
            assert_no_leftovers(&store);
            run(&mut store, expire(0.0, &[&c[2]], None)).unwrap();
            let recorded = |s: &Store| s.keys();
            assert_eq!(
                recorded(&store),
                recorded(&whole),
                "stopped after {stop} writes of {keys}"
            );
            stop += 1;
        }
        assert!(stop > 5);
    }
}

/// What `commit` of `history`'s `c` holds.
fn whole_contents(c: &[String], commit: &str) -> BTreeMap<String, String> {
    let (store, again) = history(c.len());
    assert_eq!(again, c);
    store.read_all(commit)
}

#[test]
fn a_commit_that_expired_here_is_whole_again_once_sent_in_full() {
    let (sender, c) = history(6);
    let mut store = sender.clone();
    store.clock += 100.0;
    run(&mut store, expire(0.0, &[&c[1]], None)).unwrap();
    assert_eq!(which(&store, &c), [true, false, true, true, false, false]);

    let mut sent = Vec::new();
    let mut from = sender.clone();
    let mut walk = op(
        "wire_walk",
        vec![("want", text(&c[5])), ("have", Value::Array(vec![]))],
    );
    let mut step = walk.resume_at(from.clock, None);
    while let Step::Request(r) = step {
        if let Request::Emit(Value::Array(part)) = &r {
            sent.extend(part.clone());
        }
        let reply = from.perform(r);
        step = walk.resume_at(from.clock, Some(reply));
    }
    let replay = |store: &mut Store, wc: &Value| {
        let field = |name: &str| wc.get(name).cloned().unwrap();
        let Value::Array(updates) = field("updates") else {
            panic!()
        };
        let updates = updates
            .into_iter()
            .map(|u| {
                let Value::Array(mut u) = u else { panic!() };
                let bytes = sender.data[u[1].as_str().unwrap()].clone();
                u.push(Value::Int(bytes.len() as i64));
                store.held.insert(u[1].as_str().unwrap().into(), bytes);
                Value::Array(u)
            })
            .collect();
        let json = |v: Value| {
            v.as_str()
                .map_or(Value::Null, |s| loads(s.as_bytes()).unwrap())
        };
        store.call(
            "wire_replay",
            vec![
                ("hash", field("hash")),
                ("parents", field("parents")),
                ("parent_gens", field("parent_gens")),
                ("time", json(field("time"))),
                ("info", json(field("info"))),
                ("updates", Value::Array(updates)),
                ("removals", field("removals")),
            ],
        )
    };
    // Its first parent expired too: nothing to rebuild it on.
    let of = |hash: &str| {
        sent.iter()
            .find(|w| w.get("hash") == Some(&text(hash)))
            .unwrap()
    };
    assert_eq!(replay(&mut store, of(&c[3])), Ok(text("present")));
    assert!(expired(&store, &c[3]));
    // Sent in order, each is whole when the next is built on it, even
    // while a sweep finishes with what it was.
    for i in [2, 3] {
        assert_eq!(replay(&mut store, of(&c[i])), Ok(text("applied")));
        assert!(!expired(&store, &c[i]));
        assert_eq!(store.read_all(&c[i]), sender.read_all(&c[i]));
    }
    run(&mut store, gc(false, None)).unwrap();
    assert_eq!(store.read_all(&c[3]), sender.read_all(&c[3]));
    assert_no_leftovers(&store);

    // Sent between two pieces of the sweep that expires it.
    let mut store = sender.clone();
    store.clock += 100.0;
    let mut again = false;
    store
        .run(expire(0.0, &[&c[1]], Some(1)), |store, r| {
            if matches!(r, Request::Wait(_))
                && !again
                && !store.data.contains_key(&blob_key(b"s 2"))
            {
                assert_eq!(replay(store, of(&c[2])), Ok(text("applied")));
                again = true;
            }
        })
        .unwrap();
    assert!(again);
    assert_eq!(store.read_all(&c[2]), sender.read_all(&c[2]));
    assert_no_leftovers(&store);
}

/// Draws from a fixed sequence.
struct Draw(u64);

impl Draw {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize % n
    }
}

fn hashes(store: &Store, prefix: &str) -> Vec<String> {
    let keys = store.data.range(prefix.to_string()..);
    keys.map(|(k, _)| k)
        .take_while(|k| k.starts_with(prefix))
        .map(|k| k[prefix.len()..].to_string())
        .collect()
}

/// Every commit is whole, holding what it did when it landed, or is
/// recorded as expired; and no head, tag or live marker names one that is.
fn check(store: &Store, held: &mut BTreeMap<String, BTreeMap<String, String>>) {
    for c in hashes(store, COMMIT_ROOT_PREFIX) {
        if !expired(store, &c) {
            let now = store.read_all(&c);
            assert_eq!(held.entry(c).or_insert_with(|| now.clone()), &now);
        }
    }
    for b in hashes(store, BRANCH_HEAD_PREFIX) {
        let head = store.head(&b);
        assert!(
            store.data.contains_key(&commit_root(&head)),
            "{b} names nothing"
        );
        assert!(!expired(store, &head), "{b} names an expired commit");
    }
    for c in hashes(store, IN_FLIGHT_PREFIX) {
        let marker = loads(&store.data[&in_flight_key(&c)]).unwrap();
        if matches!(marker, Value::Float(t) if t > store.clock) {
            assert!(!expired(store, &c), "{c} expired in flight");
        }
    }
}

/// What no sweep may expire as the store stands: heads and their backups,
/// and every best common ancestor of two heads, by the definition.
fn needed(store: &Store) -> BTreeSet<String> {
    let heads: Vec<String> = hashes(store, BRANCH_HEAD_PREFIX)
        .iter()
        .map(|b| store.head(b))
        .collect();
    let backups = store.data.iter();
    let backups = backups.filter(|(k, _)| k.starts_with(BRANCH_HEAD_PREV_PREFIX));
    let mut out: BTreeSet<String> = backups
        .map(|(_, v)| loads(v).unwrap().as_str().unwrap().to_string())
        .collect();
    let above = |c: &String| {
        let mut seen = BTreeSet::new();
        let mut stack = vec![c.clone()];
        while let Some(c) = stack.pop() {
            if let Some(raw) = store.data.get(&parent_commit(&c))
                && seen.insert(c)
                && let Value::Array(ps) = loads(raw).unwrap()
            {
                stack.extend(ps.iter().map(|p| p.as_str().unwrap().to_string()));
            }
        }
        seen
    };
    let all: BTreeMap<&String, BTreeSet<String>> = heads.iter().map(|h| (h, above(h))).collect();
    for (a, of_a) in &all {
        for of_b in all.iter().filter(|(b, _)| b > &a).map(|(_, s)| s) {
            let common: BTreeSet<String> = of_a.intersection(of_b).cloned().collect();
            let mut best = common.clone();
            for c in &common {
                let mut below = above(c);
                below.remove(c);
                best.retain(|b| !below.contains(b));
            }
            out.extend(best);
        }
    }
    out.extend(heads);
    out
}

/// Writers, sweeps and expiries, their requests interleaved at random,
/// one sweep at a time unless it is to be `rough`, when they run beside
/// each other and three of them die part way.
fn interleave(seed: u64, rough: bool) -> usize {
    // The commit the one expiry running was told to keep, if it was there
    // and whole when that began.
    let mut kept: Option<String> = None;
    let mut deaths = if rough { 3 } else { 0 };
    let mut draw = Draw(seed.wrapping_mul(0x9e3779b97f4a7c15) | 1);
    let mut store = Store::new();
    let mut held = BTreeMap::new();
    let mut known: Vec<String> = vec![ROOT_COMMIT.into()];
    let mut tasks: Vec<(Op, Step<_>, bool)> = Vec::new();
    let mut started = 0;
    let mut stopped = rough;
    let mut most = 0;
    while started < 45 || !tasks.is_empty() {
        if started < 45 && (tasks.is_empty() || (tasks.len() < 4 && draw.below(6) == 0)) {
            started += 1;
            let mut branches = hashes(&store, BRANCH_HEAD_PREFIX);
            branches.retain(|b| !b.starts_with("refs/tags/"));
            let branch = branches[draw.below(branches.len())].clone();
            let mut from = store.head(&branch);
            // A worktree some way behind its branch.
            for _ in 0..draw.below(8).saturating_sub(4) {
                from = store.parent(&from).unwrap_or(from);
            }
            let piece = [None, Some(1), Some(3)][draw.below(3)];
            let some = known[draw.below(known.len())].clone();
            let kind = draw.below(16);
            let (op, sweeps) = match kind {
                0..=7 => {
                    let sets: Vec<(String, String)> = (0..1 + draw.below(6))
                        .map(|_| {
                            (
                                format!("{}{}", draw.below(3), draw.below(9)),
                                format!("v{}", draw.below(12)),
                            )
                        })
                        .collect::<BTreeMap<_, _>>()
                        .into_iter()
                        .collect();
                    let sets: Vec<(&str, &str)> = sets.iter().map(|(k, v)| (&**k, &**v)).collect();
                    let args = store.change_args(&branch, &from, &from, &sets, &[]);
                    (ops::commit(args), false)
                }
                8 => {
                    let args = vec![
                        ("name", text(&format!("b{started}"))),
                        ("target", text(&some)),
                    ];
                    (op("create_branch", args), false)
                }
                9 => {
                    let name = text(&format!("t{started}"));
                    let args = vec![
                        ("name", name),
                        ("target", text(&some)),
                        ("info", Value::Null),
                    ];
                    (op("create_tag", args), false)
                }
                10 => (
                    op(
                        "reset_branch",
                        vec![("name", text(&branch)), ("target", text(&some))],
                    ),
                    false,
                ),
                11 if branch != "main" => {
                    (op("delete_branch", vec![("name", text(&branch))]), false)
                }
                12 => (gc(draw.below(3) == 0, piece), true),
                _ => (
                    expire([0.0, 2.0, 20.0][draw.below(3)], &[&some], piece),
                    true,
                ),
            };
            if sweeps && !rough && tasks.iter().any(|(_, _, sweeps)| *sweeps) {
                continue;
            }
            if sweeps {
                let there = store.data.contains_key(&commit_root(&some)) && !expired(&store, &some);
                kept = (kind > 12 && !rough && there).then_some(some);
            }
            let mut op = op;
            let step = op.resume_at(store.clock, None);
            tasks.push((op, step, sweeps));
            continue;
        }
        store.clock += 0.01 * draw.below(80) as f64;
        let i = draw.below(tasks.len());
        let (mut op, step, sweeps) = tasks.swap_remove(i);
        match step {
            Step::Done(done) => match done.result {
                Ok(_) => {
                    if sweeps && let Some(c) = kept.take() {
                        let there = store.data.contains_key(&commit_root(&c));
                        assert!(
                            there && !expired(&store, &c),
                            "seed {seed}: {c} not kept (there: {there})"
                        );
                    }
                }
                // Its lease lapsed, and a writer took it.
                Err(Error::GcBusy(_)) if sweeps => stopped = true,
                Err(e) => assert!(
                    !matches!(
                        e,
                        Error::Malformed(_)
                            | Error::Host
                            | Error::Invalid(_)
                            | Error::MissingContent(_)
                    ),
                    "seed {seed}: {e}"
                ),
            },
            Step::Request(r) => {
                let landing = matches!(&r, Request::Cas(Cas { .. }));
                let expiring: Vec<String> = match &r {
                    Request::Cas(Cas { writes, .. }) => writes
                        .iter()
                        .filter_map(|(k, _)| k.strip_prefix(EXPIRED_PREFIX))
                        .map(String::from)
                        .collect(),
                    _ => vec![],
                };
                let needed = match expiring.is_empty() {
                    true => BTreeSet::new(),
                    false => needed(&store),
                };
                let reply = store.perform(r);
                if matches!(reply, Reply::Landed(true)) {
                    for c in &expiring {
                        assert!(!needed.contains(c), "seed {seed}: {c} was needed");
                    }
                }
                if landing {
                    check(&store, &mut held);
                    known = held.keys().cloned().collect();
                    most = most.max(known.iter().filter(|c| expired(&store, c)).count());
                    if sweeps && deaths > 0 && draw.below(5) == 0 {
                        // It dies; its lease, if it holds one, lapses.
                        deaths -= 1;
                        continue;
                    }
                }
                let step = op.resume_at(store.clock, Some(reply));
                tasks.push((op, step, sweeps));
            }
        }
    }
    store.clock += 1000.0;
    run(&mut store, gc(false, None)).unwrap();
    check(&store, &mut held);
    let mut deep = store.clone();
    run(&mut deep, gc(true, None)).unwrap();
    check(&deep, &mut held);
    if !stopped {
        // What a sweep that stops part way leaves of orphans is for a
        // deep one.
        let left: Vec<_> = store.keys().difference(&deep.keys()).cloned().collect();
        assert!(left.is_empty(), "seed {seed} left {left:?}");
    }
    most
}

/// Interleave from each of `seeds` seeds, a few at a time; how many
/// commits expired in all. Every seed that fails is named. Set
/// `KVGIT_SEEDS` to a number of seeds, and `KVGIT_FROM` to how many to
/// pass over first, for a longer look, in a release build.
fn soak(first: u64, seeds: u64, rough: bool) -> usize {
    let set = |name: &str| Some(std::env::var(name).ok()?.parse::<u64>().unwrap());
    let first = first + set("KVGIT_FROM").unwrap_or(0);
    let seeds = set("KVGIT_SEEDS").unwrap_or(seeds);
    let next = AtomicU64::new(first);
    let (total, failed) = (Mutex::new(0), Mutex::new(Vec::new()));
    std::thread::scope(|threads| {
        for _ in 0..4 {
            threads.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= first + seeds {
                        return;
                    }
                    match std::panic::catch_unwind(|| interleave(seed, rough)) {
                        Ok(n) => *total.lock().unwrap() += n,
                        Err(_) => failed.lock().unwrap().push(seed),
                    }
                }
            });
        }
    });
    let failed = failed.into_inner().unwrap();
    assert!(failed.is_empty(), "seeds {failed:?} failed");
    total.into_inner().unwrap()
}

#[test]
fn writers_beside_expiry_never_lose_what_they_hold() {
    let expired = soak(0, 25, false);
    assert!(expired > 25, "only {expired} commits ever expired");
}

#[test]
fn nor_when_sweeps_meet_or_die_part_way() {
    soak(100_000, 25, true);
}
