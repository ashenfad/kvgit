//! Commits whose contents have expired, sent from one store to another:
//! what arrives is what was there, contents are never lost to a record,
//! and nothing that arrives without its contents passes for whole.

mod common;

use common::{Store, op};
use kvgit_core::error::Error;
use kvgit_core::json::{Value, loads};
use kvgit_core::keyset::shape;
use kvgit_core::layout::{
    BRANCH_HEAD_PREFIX, COMMIT_ROOT_PREFIX, EMPTY_HASH, IN_FLIGHT_PREFIX, ROOT_COMMIT,
    STORAGE_VERSION_KEY, added_key, commit_root, commit_time, expired_key, in_flight_key, info_key,
    parent_commit, parent_gens,
};
use kvgit_core::machine::{Reply, Request, Step};
use kvgit_core::merge::{Rule, Rules};
use kvgit_core::ops::{self, Op};
use kvgit_core::write::{MergeArgs, OnConflict};
use std::collections::{BTreeMap, BTreeSet};

fn text(s: &str) -> Value {
    Value::Str(s.into())
}

fn texts<S: AsRef<str>>(items: &[S]) -> Value {
    Value::Array(items.iter().map(|s| text(s.as_ref())).collect())
}

fn sweep(name: &str, piece_keys: Option<i64>, more: Vec<(&'static str, Value)>) -> Op {
    let mut args = vec![
        ("min_age", Value::Int(0)),
        ("wait", Value::Bool(true)),
        ("lease_ttl", Value::Float(30.0)),
    ];
    args.extend(piece_keys.map(|n| ("piece_keys", Value::Int(n))));
    args.extend(more);
    op(name, args)
}

fn expire(older_than: f64, keep: &[&str], piece_keys: Option<i64>) -> Op {
    let more = vec![
        ("older_than", Value::Float(older_than)),
        ("keep", texts(keep)),
    ];
    sweep("expire", piece_keys, more)
}

fn gc(deep: bool) -> Op {
    sweep("gc", None, vec![("deep", Value::Bool(deep))])
}

fn run(store: &mut Store, op: Op) -> Result<Value, Error> {
    store.run(op, |_, _| {})
}

fn expired(store: &Store, commit: &str) -> bool {
    store.data.contains_key(&expired_key(commit))
}

fn which(store: &Store, commits: &[String]) -> Vec<bool> {
    commits.iter().map(|c| expired(store, c)).collect()
}

/// A store that has nothing but its stamp.
fn empty(clock: f64) -> Store {
    let mut store = Store::new();
    store.data.retain(|k, _| k == STORAGE_VERSION_KEY);
    store.clock = clock;
    store
}

/// `n` commits on `main` ten seconds apart, each setting a key of its
/// own and one they share, over enough keys for a tree of some levels.
fn history(n: usize) -> (Store, Vec<String>) {
    let mut store = Store::new();
    let base: Vec<(String, String)> = (0..40)
        .map(|i| (format!("b{i}"), format!("base {i}")))
        .collect();
    let base: Vec<(&str, &str)> = base.iter().map(|(k, v)| (&**k, &**v)).collect();
    let mut made = vec![store.commit(&base)];
    for i in 1..n {
        store.clock += 10.0;
        made.push(store.commit(&[
            ("n", &format!("n {i}")),
            (&format!("s{i}"), &format!("s {i}")),
        ]));
    }
    (store, made)
}

fn walk(store: &mut Store, want: &str, have: &[&str]) -> Result<Vec<Value>, Error> {
    let mut sent = Vec::new();
    let args = vec![("want", text(want)), ("have", texts(have))];
    store.run(op("wire_walk", args), |_, r| {
        if let Request::Emit(Value::Array(part)) = r {
            sent.extend(part.clone());
        }
    })?;
    Ok(sent)
}

fn field(wc: &Value, name: &str) -> Value {
    wc.get(name).cloned().unwrap()
}

fn set(wc: &Value, name: &str, value: Value) -> Value {
    let Value::Object(mut fields) = wc.clone() else {
        panic!()
    };
    fields.iter_mut().find(|(k, _)| k == name).unwrap().1 = value;
    Value::Object(fields)
}

/// The replay of `wc`, `to` holding its values' bytes, from `from`.
fn replay(to: &mut Store, from: &Store, wc: &Value) -> Op {
    let Value::Array(updates) = field(wc, "updates") else {
        panic!()
    };
    let updates = updates
        .into_iter()
        .map(|u| {
            let Value::Array(mut u) = u else { panic!() };
            let blob = u[1].as_str().unwrap().to_string();
            let bytes = from.data[&blob].clone();
            u.push(Value::Int(bytes.len() as i64));
            to.held.insert(blob, bytes);
            Value::Array(u)
        })
        .collect();
    let json = |v: Value| match v.as_str() {
        Some(s) => loads(s.as_bytes()).unwrap(),
        None => Value::Null,
    };
    let mut args = vec![
        ("time", json(field(wc, "time"))),
        ("info", json(field(wc, "info"))),
        ("updates", Value::Array(updates)),
    ];
    for name in [
        "hash",
        "parents",
        "parent_gens",
        "removals",
        "base",
        "expired_root",
    ] {
        args.push((name, field(wc, name)));
    }
    op("wire_replay", args)
}

fn apply(to: &mut Store, from: &Store, wc: &Value) -> Result<Value, Error> {
    let op = replay(to, from, wc);
    run(to, op)
}

/// Send `want` to a store that has `have`, and what each commit did.
fn send(from: &mut Store, to: &mut Store, want: &str, have: &[&str]) -> Vec<Value> {
    let sent = walk(from, want, have).unwrap();
    sent.iter().map(|wc| apply(to, from, wc).unwrap()).collect()
}

fn publish(
    store: &mut Store,
    branch: &str,
    expected: Option<&str>,
    head: &str,
) -> Result<Value, Error> {
    let markers: Vec<String> = store
        .data
        .keys()
        .filter_map(|k| k.strip_prefix(IN_FLIGHT_PREFIX))
        .map(String::from)
        .collect();
    store.call(
        "publish_head",
        vec![
            ("branch", text(branch)),
            ("expected", expected.map_or(Value::Null, text)),
            ("head", text(head)),
            ("in_flight", texts(&markers)),
        ],
    )
}

fn version(store: &Store) -> &[u8] {
    &store.data[STORAGE_VERSION_KEY]
}

/// Nothing a deep sweep would find: every node and blob is a commit's.
fn assert_no_leftovers(store: &Store) {
    let mut swept = store.clone();
    run(&mut swept, gc(true)).unwrap();
    let left: Vec<_> = store.keys().difference(&swept.keys()).cloned().collect();
    assert!(left.is_empty(), "{left:?}");
}

/// Six commits, all but the second and the last two expired.
fn partly_expired() -> (Store, Store, Vec<String>) {
    let (whole, c) = history(6);
    let mut store = whole.clone();
    store.clock += 100.0;
    run(&mut store, expire(0.0, &[&c[1]], None)).unwrap();
    assert_eq!(which(&store, &c), [true, false, true, true, false, false]);
    (whole, store, c)
}

#[test]
fn a_history_with_expired_commits_arrives_as_it_was() {
    let (whole, mut from, c) = partly_expired();
    let mut to = empty(from.clock);
    send(&mut from, &mut to, &c[5], &[]);
    publish(&mut to, "main", None, &c[5]).unwrap();
    assert_eq!(which(&to, &c), which(&from, &c));
    for commit in &c {
        for key in [
            commit_root(commit),
            parent_commit(commit),
            parent_gens(commit),
            commit_time(commit),
            info_key(commit),
        ] {
            assert_eq!(to.data.get(&key), whole.data.get(&key), "{key}");
        }
        if !expired(&to, commit) {
            assert_eq!(to.read_all(commit), whole.read_all(commit));
        }
    }
    assert_eq!(version(&to), b"5");
    assert_no_leftovers(&to);

    // What came from there goes on to a third, as from the first.
    let mut third = empty(from.clock);
    let again = walk(&mut to, &c[5], &[]).unwrap();
    assert_eq!(again, walk(&mut from, &c[5], &[]).unwrap());
    for wc in &again {
        apply(&mut third, &to, wc).unwrap();
    }
    assert_eq!(third.read_all(&c[5]), whole.read_all(&c[5]));
}

#[test]
fn a_commit_made_on_an_expired_one_is_measured_from_one_sent_whole() {
    let (_, mut from, c) = partly_expired();
    let sent = walk(&mut from, &c[5], &[]).unwrap();
    let bases: Vec<Value> = sent.iter().map(|wc| field(wc, "base")).collect();
    // The root commit, then the six: the second is made on an expired
    // one with nothing whole above it but the root.
    let none = Value::Null;
    let expected = [
        none.clone(),
        none.clone(),
        text(ROOT_COMMIT),
        none.clone(),
        none.clone(),
        text(&c[1]),
        none.clone(),
    ];
    assert_eq!(bases, expected);
    let bare: Vec<bool> = sent
        .iter()
        .map(|wc| field(wc, "expired_root") != Value::Null)
        .collect();
    assert_eq!(bare, [false, true, false, true, true, false, false]);
    for wc in sent.iter().filter(|w| field(w, "expired_root") != none) {
        assert_eq!(field(wc, "updates"), Value::Array(vec![]));
        assert_eq!(field(wc, "removals"), Value::Array(vec![]));
    }
    // From the second, the fifth's changes are few.
    let Value::Array(updates) = field(&sent[5], "updates") else {
        panic!()
    };
    assert_eq!(updates.len(), 4, "{updates:?}");
}

#[test]
fn a_history_with_nothing_expired_is_sent_as_ever() {
    let (mut from, c) = history(6);
    for have in [vec![], vec![c[2].as_str()]] {
        for wc in walk(&mut from, &c[5], &have).unwrap() {
            assert_eq!(field(&wc, "base"), Value::Null);
            assert_eq!(field(&wc, "expired_root"), Value::Null);
        }
    }
    let mut to = empty(from.clock);
    send(&mut from, &mut to, &c[5], &[]);
    assert_eq!(version(&to), b"4");
    for commit in &c {
        assert_eq!(
            to.data.get(&added_key(commit)),
            from.data.get(&added_key(commit))
        );
    }
}

#[test]
fn a_record_never_replaces_contents_and_contents_fill_in_a_record() {
    let (mut whole, mut partly, c) = partly_expired();
    // The receiver has it all, on a store nothing has expired in.
    let mut to = whole.clone();
    let before = to.clone();
    let did = send(&mut partly, &mut to, &c[5], &[]);
    assert!(did.iter().all(|d| *d == text("present")), "{did:?}");
    assert_eq!(which(&to, &c), [false; 6]);
    assert_eq!(version(&to), b"4");
    for commit in &c {
        assert_eq!(to.read_all(commit), before.read_all(commit));
    }
    // It has the records, and is sent them again: they stay as they are.
    let mut to = partly.clone();
    let recorded = to.data[&expired_key(&c[0])].clone();
    to.clock += 50.0;
    send(&mut partly, &mut to, &c[5], &[]);
    assert_eq!(which(&to, &c), which(&partly, &c));
    assert_eq!(to.data[&expired_key(&c[0])], recorded);
    // It has the records, and is sent the contents.
    let mut to = empty(partly.clock);
    send(&mut partly, &mut to, &c[5], &[]);
    send(&mut whole, &mut to, &c[5], &[]);
    publish(&mut to, "main", None, &c[5]).unwrap();
    assert_eq!(which(&to, &c), [false; 6]);
    for commit in &c {
        assert_eq!(to.read_all(commit), whole.read_all(commit));
    }
    assert_no_leftovers(&to);
}

#[test]
fn nothing_can_be_put_at_a_record() {
    let (_, mut from, c) = partly_expired();
    let gone = Err(Error::Expired {
        commit: c[2].clone(),
    });
    assert_eq!(walk(&mut from, &c[2], &[]), Err(gone.clone().unwrap_err()));
    let mut to = empty(from.clock);
    send(&mut from, &mut to, &c[5], &[]);
    assert_eq!(publish(&mut to, "main", None, &c[2]), gone);
    publish(&mut to, "main", None, &c[5]).unwrap();
    for (name, args) in [
        (
            "create_branch",
            vec![("name", text("b")), ("target", text(&c[2]))],
        ),
        (
            "create_tag",
            vec![
                ("name", text("t")),
                ("target", text(&c[2])),
                ("info", Value::Null),
            ],
        ),
        (
            "reset_branch",
            vec![("name", text("main")), ("target", text(&c[2]))],
        ),
        ("diff", vec![("a", text(&c[2])), ("b", text(&c[5]))]),
    ] {
        assert_eq!(to.call(name, args), gone, "{name}");
    }
    let record = to
        .call("get_commit", vec![("commit", text(&c[2]))])
        .unwrap();
    assert_eq!(record.get("expired"), Some(&Value::Bool(true)));
}

#[test]
fn a_record_that_does_not_check_out_is_refused_unwritten() {
    let (_, mut from, c) = partly_expired();
    let sent = walk(&mut from, &c[5], &[]).unwrap();
    let mut to = empty(from.clock);
    apply(&mut to, &from, &sent[0]).unwrap();
    let before = to.data.clone();
    let update = Value::Array(vec![
        text("k"),
        text(&format!("kvgit:blob:{}", "0".repeat(64))),
    ]);
    let mut liar = from.clone();
    liar.data
        .insert(format!("kvgit:blob:{}", "0".repeat(64)), b"x".to_vec());
    for (wrong, why) in [
        (
            set(&sent[1], "expired_root", text(&"0".repeat(64))),
            "integrity",
        ),
        (set(&sent[1], "time", text("1.0")), "integrity"),
        (set(&sent[1], "info", text("{}")), "integrity"),
        (
            set(&sent[1], "parent_gens", Value::Array(vec![Value::Int(9)])),
            "parent generations",
        ),
        (
            set(&sent[1], "updates", Value::Array(vec![update])),
            "with contents",
        ),
        (set(&sent[1], "removals", texts(&["b1"])), "with contents"),
        (set(&sent[1], "base", text(ROOT_COMMIT)), "with contents"),
        // A receiver that takes it for one that changed nothing.
        (set(&sent[1], "expired_root", Value::Null), "integrity"),
        (sent[3].clone(), "sends parents first"),
        // Measured from a commit that never came.
        (set(&sent[2], "base", text(&c[5])), "sends parents first"),
    ] {
        let Err(Error::Integrity(found)) = apply(&mut to, &liar, &wrong) else {
            panic!("{why}: taken")
        };
        assert!(found.contains(why), "{found}");
        assert_eq!(to.data, before, "{why}");
    }
    let root = set(&sent[0], "expired_root", text(EMPTY_HASH.as_str()));
    let mut nothing = empty(from.clock);
    assert!(matches!(
        apply(&mut nothing, &from, &root),
        Err(Error::Integrity(_))
    ));
}

fn merge(store: &mut Store, branch: &str, theirs: &str) -> Result<String, Error> {
    let args = MergeArgs {
        branch: branch.into(),
        ours: store.head(branch),
        theirs: theirs.into(),
        from: None,
        base: None,
        fast_forward: false,
        shape: shape(),
        rules: Rules {
            default: Some(Rule::Theirs),
            ..Rules::default()
        },
        on_conflict: OnConflict::Raise,
        info: None,
        post_check: false,
        recover: false,
        stamped: true,
        roots: vec![],
        generations: vec![],
    };
    let mut op = ops::merge(args);
    let mut step = op.resume_at(store.clock, None);
    loop {
        match step {
            Step::Done(done) => {
                return done.result.map(|_| store.head(branch));
            }
            Step::Request(r) => {
                let reply = store.perform(r);
                step = op.resume_at(store.clock, Some(reply));
            }
        }
    }
}

/// A device long offline commits on what has since expired everywhere
/// else, and merges what the others made meanwhile.
#[test]
fn work_made_on_an_expired_commit_arrives_with_its_merge() {
    let (whole, mut here, c) = partly_expired();
    let mut away = whole.clone();
    away.set_head("main", &c[2]);
    away.clock += 200.0;
    let made = away.commit(&[("away", "work"), ("b3", "changed")]);
    let merged = merge(&mut away, "main", &c[5]).unwrap();
    assert_eq!(away.parents(&merged), [made.clone(), c[5].clone()]);

    let sent = walk(&mut away, &merged, &[&c[5]]).unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(field(&sent[0], "base"), text(&c[5]));
    assert_eq!(field(&sent[1], "base"), Value::Null);
    for wc in &sent {
        assert_eq!(apply(&mut here, &away, wc).unwrap(), text("applied"));
    }
    publish(&mut here, "main", Some(&c[5]), &merged).unwrap();
    for commit in [&made, &merged] {
        assert_eq!(here.read_all(commit), away.read_all(commit));
    }
    assert!(expired(&here, &c[2]));
    assert_no_leftovers(&here);
}

/// What a commit is measured from can expire while its parent stays
/// whole, so its list has to name what it shares with either.
#[test]
fn a_commit_outlives_what_it_was_measured_from() {
    let (whole, _, c) = partly_expired();
    let mut from = whole.clone();
    from.set_head("main", &c[2]);
    from.clock += 200.0;
    // The same value the other line came to hold, which so isn't sent.
    let made = from.commit(&[("away", "work"), ("s5", "s 5")]);
    let sent = walk(&mut from, &made, &[&c[5]]).unwrap();
    assert_eq!(field(&sent[0], "base"), text(&c[5]));

    let mut to = whole.clone();
    to.clock = from.clock;
    assert_eq!(apply(&mut to, &from, &sent[0]).unwrap(), text("applied"));
    publish(&mut to, "other", None, &made).unwrap();
    to.call(
        "reset_branch",
        vec![("name", text("main")), ("target", text(&c[2]))],
    )
    .unwrap();
    to.data
        .remove(&kvgit_core::layout::branch_head_prev("main"));
    to.clock += 5000.0;
    run(&mut to, gc(false)).unwrap();
    assert!(!to.data.contains_key(&commit_root(&c[5])), "swept");
    assert_eq!(to.read_all(&made), from.read_all(&made));
    assert_no_leftovers(&to);
}

/// Another writer lands the commit whole while its record is on its way.
#[test]
fn a_record_that_comes_second_changes_nothing() {
    let (mut whole, mut partly, c) = partly_expired();
    let mut to = empty(partly.clock);
    let full = walk(&mut whole, &c[0], &[]).unwrap();
    let bare = walk(&mut partly, &c[5], &[]).unwrap();
    apply(&mut to, &whole, &full[0]).unwrap();
    let landing = replay(&mut to, &partly, &bare[1]);
    let mut raced = false;
    let did = to
        .run(landing, |store, r| {
            if let Request::Cas(cas) = r
                && cas.writes.iter().any(|(k, _)| *k == expired_key(&c[0]))
                && !raced
            {
                raced = true;
                assert_eq!(apply(store, &whole, &full[1]).unwrap(), text("applied"));
            }
        })
        .unwrap();
    assert!(raced);
    assert_eq!(did, text("present"));
    assert!(!expired(&to, &c[0]));
    assert_eq!(to.read_all(&c[0]), whole.read_all(&c[0]));
}

/// A record that lands beside a sweep holds nothing, so it spares nothing:
/// here an orphan with the very tree the record names.
#[test]
fn a_record_that_lands_mid_sweep_keeps_no_content() {
    let (whole, mut partly, c) = partly_expired();
    let mut to = Store::new();
    let held = whole.read_all(&c[0]);
    let held: Vec<(&str, &str)> = held.iter().map(|(k, v)| (&**k, &**v)).collect();
    to.clock = whole.clock + 1.0;
    let orphan = to.commit(&held);
    let root = commit_root(&orphan);
    assert_eq!(to.data[&root], whole.data[&commit_root(&c[0])]);
    to.set_head("main", ROOT_COMMIT);
    to.data
        .remove(&kvgit_core::layout::branch_head_prev("main"));
    to.clock += 5000.0;
    let sent = walk(&mut partly, &c[5], &[]).unwrap();
    let mut landed = false;
    to.run(gc(false), |store, r| {
        if matches!(r, Request::Cas(_)) && !landed {
            landed = true;
            assert_eq!(apply(store, &partly, &sent[1]).unwrap(), text("applied"));
        }
    })
    .unwrap();
    assert!(landed && expired(&to, &c[0]) && !to.data.contains_key(&root));
    assert_no_leftovers(&to);
}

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

fn names(store: &Store, prefix: &str) -> Vec<String> {
    let keys = store.data.keys();
    keys.filter_map(|k| k.strip_prefix(prefix))
        .map(String::from)
        .collect()
}

type Held = BTreeMap<String, BTreeMap<String, String>>;

/// Every commit is whole and holds what it did wherever it was made, or
/// is recorded as expired; and no head is.
fn check(store: &Store, held: &mut Held) {
    for c in names(store, COMMIT_ROOT_PREFIX) {
        if !expired(store, &c) {
            let now = store.read_all(&c);
            assert_eq!(held.entry(c).or_insert_with(|| now.clone()), &now);
        }
    }
    for b in names(store, BRANCH_HEAD_PREFIX) {
        let head = store.head(&b);
        assert!(store.data.contains_key(&commit_root(&head)));
        assert!(!expired(store, &head), "{b} names an expired commit");
    }
}

/// Perform `r`, and check the store if that wrote to it.
fn land(store: &mut Store, r: Request, held: &mut Held) -> Reply {
    let wrote = matches!(r, Request::Cas(_));
    let reply = store.perform(r);
    if wrote {
        check(store, held);
    }
    reply
}

/// Send `want` while a sweep of the receiver goes on around it, their
/// requests in a random order.
fn send_beside(
    draw: &mut Draw,
    from: &mut Store,
    to: &mut Store,
    want: &str,
    have: &[&str],
    held: &mut Held,
) -> usize {
    let sent = walk(from, want, have).unwrap();
    let mut going = [None, Some(gc(false)), Some(expire(0.0, &[], Some(3)))][draw.below(3)]
        .take()
        .map(|mut op| {
            let step = op.resume_at(to.clock, None);
            (op, step)
        });
    let bare = sent
        .iter()
        .filter(|w| field(w, "expired_root") != Value::Null)
        .count();
    for wc in &sent {
        let was_whole = going.is_none() && {
            let c = field(wc, "hash").as_str().unwrap().to_string();
            to.data.contains_key(&commit_root(&c)) && !expired(to, &c)
        };
        let mut op = replay(to, from, wc);
        let mut step = op.resume_at(to.clock, None);
        loop {
            to.clock += 0.01 * draw.below(20) as f64;
            if draw.below(2) == 0
                && let Some((mut sweep, at)) = going.take()
                && let Step::Request(r) = at
            {
                let reply = land(to, r, held);
                let at = sweep.resume_at(to.clock, Some(reply));
                going = Some((sweep, at));
                continue;
            }
            match step {
                Step::Done(done) => {
                    done.result.map(|_| ()).unwrap();
                    break;
                }
                Step::Request(r) => {
                    let reply = land(to, r, held);
                    step = op.resume_at(to.clock, Some(reply));
                }
            }
        }
        // In flight, so no sweep took it: whole if it was sent whole, or
        // was whole already, with no sweep that might have chosen it.
        let c = field(wc, "hash").as_str().unwrap().to_string();
        assert!(to.data.contains_key(&in_flight_key(&c)));
        if field(wc, "expired_root") == Value::Null {
            assert!(!expired(to, &c), "{c} was sent whole");
        } else if was_whole {
            assert!(!expired(to, &c), "{c} was whole here");
        }
    }
    while let Some((mut sweep, Step::Request(r))) = going.take() {
        let reply = land(to, r, held);
        let at = sweep.resume_at(to.clock, Some(reply));
        going = Some((sweep, at));
    }
    bare
}

/// Three stores that commit, let go, sweep and send to each other, each
/// on its own schedule. A sender names only the receiver's heads.
fn mesh(seed: u64) -> usize {
    let mut draw = Draw(seed.wrapping_mul(0x9e3779b97f4a7c15) | 1);
    let mut stores = [Store::new(), Store::new(), Store::new()];
    let mut held = Held::new();
    let mut bare = 0;
    for _ in 0..70 {
        let i = draw.below(3);
        for store in &mut stores {
            store.clock += 1.0;
        }
        match draw.below(10) {
            0..=4 => {
                let sets: BTreeMap<String, String> = (0..1 + draw.below(5))
                    .map(|_| {
                        (
                            format!("{}{}", draw.below(3), draw.below(12)),
                            format!("v{}", draw.below(15)),
                        )
                    })
                    .collect();
                let sets: Vec<(&str, &str)> = sets.iter().map(|(k, v)| (&**k, &**v)).collect();
                stores[i].commit(&sets);
                check(&stores[i], &mut held);
            }
            5 => {
                run(&mut stores[i], expire([0.0, 6.0][draw.below(2)], &[], None)).unwrap();
                check(&stores[i], &mut held);
            }
            6 => {
                let deep = draw.below(2) == 0;
                run(&mut stores[i], gc(deep)).unwrap();
                check(&stores[i], &mut held);
            }
            _ => {
                let j = (i + 1 + draw.below(2)) % 3;
                let mut from = stores[i].clone();
                let to = &mut stores[j];
                let want = from.head("main");
                let heads: BTreeSet<String> = names(to, BRANCH_HEAD_PREFIX)
                    .iter()
                    .map(|b| to.head(b))
                    .collect();
                let mut have: Vec<&str> = heads.iter().map(String::as_str).collect();
                if draw.below(3) == 0 {
                    have.clear();
                }
                bare += send_beside(&mut draw, &mut from, to, &want, &have, &mut held);
                let branch = format!("from{i}");
                let at = names(to, BRANCH_HEAD_PREFIX)
                    .contains(&branch)
                    .then(|| to.head(&branch));
                assert_eq!(
                    publish(to, &branch, at.as_deref(), &want),
                    Ok(Value::Bool(true))
                );
                check(to, &mut held);
                if draw.below(3) > 0 && !to.head("main").eq(&want) {
                    // What they would merge from can have expired here
                    // before the other head was: a synced branch keeps it.
                    let done = merge(to, "main", &want);
                    assert!(
                        matches!(done, Ok(_) | Err(Error::Expired { .. })),
                        "{done:?}"
                    );
                    check(to, &mut held);
                }
                stores[i].held.extend(from.held);
            }
        }
    }
    for store in &mut stores {
        store.clock += 5000.0;
        run(store, gc(false)).unwrap();
        check(store, &mut held);
        run(store, gc(true)).unwrap();
        check(store, &mut held);
    }
    bare
}

#[test]
fn stores_that_expire_apart_keep_what_they_send_each_other() {
    let seeds = std::env::var("KVGIT_SEEDS").map_or(40, |s| s.parse().unwrap());
    let next = std::sync::atomic::AtomicU64::new(0);
    let bare = std::sync::atomic::AtomicUsize::new(0);
    let failed = std::sync::Mutex::new(Vec::new());
    let order = std::sync::atomic::Ordering::Relaxed;
    std::thread::scope(|threads| {
        for _ in 0..4 {
            threads.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, order);
                    if seed >= seeds {
                        return;
                    }
                    match std::panic::catch_unwind(|| mesh(seed)) {
                        Ok(n) => {
                            bare.fetch_add(n, order);
                        }
                        Err(_) => failed.lock().unwrap().push(seed),
                    }
                }
            });
        }
    });
    let failed = failed.into_inner().unwrap();
    assert!(failed.is_empty(), "seeds {failed:?} failed");
    let bare = bare.into_inner();
    assert!(bare > 100, "only {bare} records were ever sent");
}
