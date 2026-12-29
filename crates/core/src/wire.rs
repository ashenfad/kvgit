//! Commits as they travel between stores: the walk that sends the
//! commits one store has and another lacks, and the replay that writes
//! them, checking every hash before anything lands.
//!
//! A commit travels as its parents, its records, and its keyset's
//! changes from its first parent's: each key whose entry differs, with
//! the value's blob, and each key removed. Tree nodes never travel; the
//! replay rebuilds the keyset over the first parent's, so the commit
//! hash, recomputed from the rebuilt root and the recorded time and
//! info, checks the whole commit.
//!
//! A commit whose contents have [expired](crate::expire) travels as its
//! records alone, with its root's hash, which its own hash covers. The
//! receiver stores it as expired. What was made on one has no first
//! parent's keyset to be measured from, so it names another commit, its
//! `base`: one the receiver has whole for certain.

use crate::added::Added;
use crate::ancestry;
use crate::error::Error;
use crate::expire::{refuse_gone, unexpired_root};
use crate::history::generations;
use crate::json::Value;
use crate::keyset::{self, Entry};
use crate::layout::{
    EMPTY_HASH, EXPIRY_STORAGE_VERSION, ROOT_COMMIT, added_key, commit_root, commit_time,
    expired_key, in_flight_key, info_key, parent_commit, parent_gens,
};
use crate::lease::{IN_FLIGHT_TTL, stamp_version_at_least, try_land, under_lease, wait_for_gc};
use crate::machine::{Cas, Io, Write};
use crate::store::{dumps, dumps_str, loads_str, safe_loads};
use crate::tree;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Wire commits per emitted part.
pub const WIRE_BATCH: usize = 64;

/// A commit's time as the walk orders by it: seconds, or 0 for a time
/// that isn't a number.
fn seconds(raw: Option<&Vec<u8>>) -> f64 {
    match raw.and_then(|r| safe_loads(r)) {
        Some(Value::Float(t)) => t,
        Some(Value::Int(t)) => t as f64,
        _ => 0.0,
    }
}

fn text(raw: &[u8]) -> Value {
    Value::Str(String::from_utf8_lossy(raw).into_owned())
}

/// Emit the commits reachable from `want` and from none of `have`,
/// parents before children, in parts of [`WIRE_BATCH`]. Of the commits
/// ready to send, the oldest goes first (by time, then hash), so a
/// history always walks in the same order.
///
/// Each is `{hash, parents, parent_gens, time, info, updates, removals,
/// base, expired_root}`: `time` and `info` are the records' text, `info`
/// null when the commit has none, and `updates` is `[key, blob]` for
/// each key whose entry differs from the first parent's, or from
/// `base`'s where that isn't null.
///
/// A commit that has expired is sent as its records and its root,
/// `expired_root`, null for any other. `want` itself can't be one.
///
/// The receiver may have let go of contents this store still has, and
/// can't say so. All it has whole for certain is what this walk sends
/// whole, the commits `have` names, which must be heads there or
/// otherwise whole, and the root commit. A commit whose first parent is
/// none of those is measured from the nearest one it descends from in
/// the walk, or else from one of `have`, or from the root commit.
pub async fn walk(io: &Io, want: &str, have: &[String]) -> Result<(), Error> {
    let delta = ancestry::delta(io, want, have).await?;
    if delta.is_empty() {
        return Ok(());
    }
    let times = io
        .get(
            delta
                .iter()
                .flat_map(|(c, _)| [commit_time(c), expired_key(c)])
                .collect(),
        )
        .await?;
    let expired: HashSet<&str> = delta
        .iter()
        .map(|(c, _)| c.as_str())
        .filter(|c| times.contains_key(&expired_key(c)))
        .collect();
    if expired.contains(want) {
        return Err(Error::Expired {
            commit: want.to_string(),
        });
    }
    let parents: HashMap<&str, &[String]> = delta
        .iter()
        .map(|(c, ps)| (c.as_str(), ps.as_slice()))
        .collect();
    let age = |c: &str| (seconds(times.get(&commit_time(c))), c.to_string());

    // Kahn's algorithm, counting only parents inside the delta: the
    // rest the receiver has.
    let mut waiting: HashMap<&str, usize> = HashMap::new();
    let mut children: HashMap<&str, Vec<&str>> = HashMap::new();
    for (c, ps) in &parents {
        let inside: Vec<&String> = ps
            .iter()
            .filter(|p| parents.contains_key(p.as_str()))
            .collect();
        for p in &inside {
            children.entry(p.as_str()).or_default().push(c);
        }
        waiting.insert(c, inside.len());
    }
    let mut ready: BTreeMap<(OrderedTime, String), &str> = waiting
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(c, _)| (key(age(c)), *c))
        .collect();
    let mut order: Vec<&str> = Vec::with_capacity(parents.len());
    while let Some((_, c)) = ready.pop_first() {
        order.push(c);
        for child in children.get(c).map(Vec::as_slice).unwrap_or_default() {
            let n = waiting.get_mut(child).expect("a child in the delta");
            *n -= 1;
            if *n == 0 {
                ready.insert(key(age(child)), child);
            }
        }
    }
    if order.len() != parents.len() {
        return Err(Error::Malformed(format!(
            "the commit graph has a cycle ({} of {} commits ordered)",
            order.len(),
            parents.len()
        )));
    }

    let whole = Whole::new(io, have, &order, &parents, &expired).await?;
    for batch in order.chunks(WIRE_BATCH) {
        let mut part = Vec::with_capacity(batch.len());
        let mut keys = Vec::new();
        for c in batch {
            keys.extend([commit_root(c), info_key(c), parent_gens(c)]);
            if !expired.contains(c) {
                keys.extend(whole.base(parents[c]).map(commit_root));
            }
        }
        let records = io.get(keys).await?;
        let root = |c: &str| -> Result<String, Error> {
            match records.get(&commit_root(c)) {
                Some(raw) => Ok(loads_str(raw).unwrap_or_else(|| EMPTY_HASH.clone())),
                None if c == ROOT_COMMIT => Ok(EMPTY_HASH.clone()),
                None => Err(Error::UnknownCommit {
                    commit: c.to_string(),
                }),
            }
        };
        for c in batch {
            let ps = parents[c];
            let gone = expired.contains(c);
            let base = if gone { None } else { whole.base(ps) };
            let from = match base {
                Some(base) => root(base)?,
                None => EMPTY_HASH.clone(),
            };
            let diff = if gone {
                tree::TreeDiff::default()
            } else {
                match tree::diff_whole(io.clone(), keyset::shape(), from, root(c)?).await? {
                    Some(diff) => diff,
                    None => {
                        // Unless a sweep has taken one since it was read.
                        let read: Vec<&str> = base.into_iter().chain([*c]).collect();
                        refuse_gone(io, &read).await?;
                        return Err(Error::MissingContent(format!(
                            "what commit {c} or its parent held is missing from the store, so it can't be sent"
                        )));
                    }
                }
            };
            let changed = diff
                .added
                .into_iter()
                .chain(diff.modified.into_iter().map(|(k, _, new)| (k, new)));
            let mut updates = Vec::new();
            for (key, raw) in changed {
                let entry = Entry::decode(&raw).map_err(Error::Malformed)?;
                if !entry.chunks.is_empty() {
                    return Err(Error::Invalid(format!(
                        "'{key}' at {c} is chunked; chunked values don't transfer"
                    )));
                }
                updates.push(Value::Array(vec![Value::Str(key), Value::Str(entry.blob)]));
            }
            let removals = diff
                .removed
                .into_iter()
                .map(|(k, _)| Value::Str(k))
                .collect();
            let gens = match records.get(&parent_gens(c)).and_then(|r| safe_loads(r)) {
                Some(gens @ Value::Array(_)) => gens,
                _ => Value::Null,
            };
            part.push(Value::Object(vec![
                ("hash".into(), Value::Str(c.to_string())),
                (
                    "parents".into(),
                    Value::Array(ps.iter().map(|p| Value::Str(p.clone())).collect()),
                ),
                ("parent_gens".into(), gens),
                (
                    "time".into(),
                    times
                        .get(&commit_time(c))
                        .map_or(Value::Null, |raw| text(raw)),
                ),
                (
                    "info".into(),
                    records
                        .get(&info_key(c))
                        .map_or(Value::Null, |raw| text(raw)),
                ),
                ("updates".into(), Value::Array(updates)),
                ("removals".into(), Value::Array(removals)),
                (
                    "base".into(),
                    base.filter(|b| ps.first().is_some_and(|p| p != b))
                        .map_or(Value::Null, |b| Value::Str(b.to_string())),
                ),
                (
                    "expired_root".into(),
                    if gone {
                        Value::Str(root(c)?)
                    } else {
                        Value::Null
                    },
                ),
            ]));
        }
        io.emit(Value::Array(part)).await?;
    }
    Ok(())
}

/// The commits a receiver is certain to have whole, as a walk goes.
struct Whole<'a> {
    /// The nearest such commit at or above each commit of the walk, by
    /// first parents, while the walk lasts.
    nearest: HashMap<&'a str, &'a str>,
    /// Those of `have` that are whole here too, in the order given.
    have: Vec<&'a str>,
}

impl<'a> Whole<'a> {
    async fn new(
        io: &Io,
        have: &'a [String],
        order: &[&'a str],
        parents: &HashMap<&'a str, &'a [String]>,
        expired: &HashSet<&'a str>,
    ) -> Result<Whole<'a>, Error> {
        let found = io
            .get(
                have.iter()
                    .flat_map(|c| [commit_root(c), expired_key(c)])
                    .collect(),
            )
            .await?;
        let mut whole = Whole {
            nearest: HashMap::new(),
            have: have
                .iter()
                .map(String::as_str)
                .filter(|c| {
                    found.contains_key(&commit_root(c)) && !found.contains_key(&expired_key(c))
                })
                .collect(),
        };
        // Parents come first, so each finds its first parent's answer.
        for c in order {
            let at = if expired.contains(c) {
                parents[c].first().and_then(|p| whole.at(p))
            } else {
                Some(*c)
            };
            whole.nearest.extend(at.map(|at| (*c, at)));
        }
        Ok(whole)
    }

    /// The nearest commit whole there at or above `c`, if one is known.
    fn at(&self, c: &str) -> Option<&'a str> {
        if c == ROOT_COMMIT {
            return Some(ROOT_COMMIT);
        }
        let named = self.have.iter().find(|h| **h == c);
        self.nearest.get(c).or(named).copied()
    }

    /// What a commit with these parents is measured from: its first
    /// parent, wherever that will do. `None` for one without parents.
    fn base(&self, parents: &[String]) -> Option<&'a str> {
        let first = parents.first()?;
        let known = self
            .at(first)
            .filter(|at| *at != ROOT_COMMIT || first == at);
        Some(known.or(self.have.first().copied()).unwrap_or(ROOT_COMMIT))
    }
}

/// A time that sorts: seconds, ordered as `f64::total_cmp` orders them.
#[derive(Clone, Copy)]
struct OrderedTime(f64);

impl PartialEq for OrderedTime {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for OrderedTime {}

impl PartialOrd for OrderedTime {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedTime {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

fn key((time, hash): (f64, String)) -> (OrderedTime, String) {
    (OrderedTime(time), hash)
}

/// A commit as it arrives: its parents, its records as the sender has
/// them, and its keyset's changes from its first parent's, each update
/// a key and the blob the receiver holds its value's bytes under.
#[derive(Default)]
pub struct WireCommit {
    pub hash: String,
    pub parents: Vec<String>,
    pub parent_gens: Option<Vec<u64>>,
    pub time: f64,
    pub info: Option<Value>,
    pub updates: Vec<(String, String, u64)>,
    pub removals: Vec<String>,
    /// The commit whose keyset the changes are from, where that isn't
    /// the first parent.
    pub base: Option<String>,
    /// The root of a commit that has expired where it was sent from. It
    /// comes with no changes.
    pub expired_root: Option<String>,
}

/// What a replay did with a commit.
#[derive(Debug, PartialEq, Eq)]
pub enum Replayed {
    /// Written, marked in flight.
    Applied,
    /// Already in the store; given a fresh in-flight marker.
    Present,
}

fn refused(why: String) -> Error {
    Error::Integrity(why)
}

fn unsent(p: &str, of: &str) -> Error {
    refused(format!(
        "parent {p} of {of} is neither in the stream nor the store (a stream sends parents first)"
    ))
}

/// Write one commit of a stream that sends parents first, marked in
/// flight, so a sweep keeps it until the head that names it lands.
///
/// A commit already here is the same commit, being content-addressed,
/// but may not be reachable (an orphan of an earlier transfer), so it
/// gets a fresh marker instead. One that has expired here is written
/// again in full, if what it is measured from hasn't. Otherwise the
/// keyset is rebuilt over its base's, the commit hash recomputed from
/// it, and the parents' generations checked against the parents' own
/// records, before anything is written: a commit that fails either is
/// refused.
///
/// One sent as expired is checked the same way against the root it
/// came with, and stored as expired. It never takes the place of
/// contents that are here.
pub async fn replay(io: &Io, wc: WireCommit) -> Result<Replayed, Error> {
    let present = remark(io, &wc.hash).await?;
    if present == Some(Holds::All) {
        return Ok(Replayed::Present);
    }
    if let Some(root) = &wc.expired_root {
        if present.is_some() {
            return Ok(Replayed::Present);
        }
        return replay_expired(io, &wc, root).await;
    }
    let first = wc.parents.first();
    let from = wc.base.as_ref().or(first);
    // The base's root, as stored.
    let mut under: Option<Vec<u8>> = None;
    let mut base = EMPTY_HASH.clone();
    // The root commit's keyset is empty whether or not it is here.
    if let Some(from) = from.filter(|c| wc.base.is_none() || *c != ROOT_COMMIT) {
        match unexpired_root(io, from).await {
            Ok(Some(raw)) => {
                base = loads_str(&raw).unwrap_or_else(|| EMPTY_HASH.clone());
                under = Some(raw);
            }
            Ok(None) => return Err(unsent(from, &wc.hash)),
            Err(Error::Expired { .. }) if present.is_some() => return Ok(Replayed::Present),
            Err(e) => return Err(e),
        }
    }
    let mut writes: BTreeMap<String, Write> = BTreeMap::new();
    let mut added = Added::default();
    let mut updates = Vec::with_capacity(wc.updates.len());
    for (key, blob, size) in &wc.updates {
        writes.insert(blob.clone(), Write::Held);
        added.blobs.push(blob.clone());
        updates.push((
            key.clone(),
            Entry::new(blob.clone(), *size, vec![]).encode(),
        ));
    }
    let mut removals = wc.removals.clone();
    // A commit's added list is what it holds beyond its first parent's
    // tree. Measured from another commit, that isn't what the changes
    // name, so the tree is built from nothing and the list names it all.
    if wc.base.is_some() && first != wc.base.as_ref() && base != *EMPTY_HASH {
        let all = tree::diff_whole(io.clone(), keyset::shape(), EMPTY_HASH.clone(), base).await?;
        let Some(all) = all else {
            return Err(Error::MissingContent(format!(
                "what {} is built on is missing from the store",
                wc.hash
            )));
        };
        let mut entries: BTreeMap<String, Vec<u8>> = all.added.into_iter().collect();
        for key in removals.drain(..) {
            entries.remove(&key);
        }
        entries.extend(updates);
        for raw in entries.values() {
            let entry = Entry::decode(raw).map_err(Error::Malformed)?;
            added.blobs.push(entry.blob);
            added.chunks.extend(entry.chunks);
        }
        updates = entries.into_iter().collect();
        base = EMPTY_HASH.clone();
    }
    let updated = tree::update(
        io.clone(),
        keyset::shape(),
        base,
        updates,
        removals,
        HashMap::new(),
    )
    .await?;

    check(io, &wc, &updated.root).await?;

    // One batch, as a commit is written: blobs, nodes, records, and the
    // added list, of what the rebuild wrote and what the updated entries
    // name (chunked values don't transfer).
    added.nodes = updated.nodes.iter().map(|(hash, _)| hash.clone()).collect();
    writes.insert(added_key(&wc.hash), Write::Bytes(added.encode()));
    let prefix = keyset::shape().prefix;
    for (hash, bytes) in updated.nodes {
        writes.insert(format!("{prefix}{hash}"), Write::Bytes(bytes));
    }
    writes.extend(records(&wc, &updated.root));
    // Landed while no sweep runs, marked in flight: a commit no head
    // names yet must not be swept before one does. The base must still
    // be whole: this commit's tree is mostly its.
    let expect: Vec<_> = match (from, under) {
        (Some(from), Some(under)) => {
            vec![(expired_key(from), None), (commit_root(from), Some(under))]
        }
        _ => vec![],
    };
    loop {
        let lease = wait_for_gc(io, None).await?;
        let mut batch = writes.clone();
        batch.insert(in_flight_key(&wc.hash), marker(io));
        let cas = Cas {
            expect: expect.clone(),
            writes: batch.into_iter().collect(),
            removes: vec![expired_key(&wc.hash)],
        };
        if io.cas(under_lease(lease, cas)).await? {
            return Ok(Replayed::Applied);
        }
        if let Some(from) = from.filter(|_| !expect.is_empty())
            && unexpired_root(io, from).await?.is_none()
        {
            return Err(unsent(from, &wc.hash));
        }
    }
}

/// [`replay`] for a commit sent as expired, which the store lacks. The
/// store is stamped as one with expired commits before it lands, and it
/// lands only while the store still lacks it: another writer may have
/// written it whole meanwhile.
async fn replay_expired(io: &Io, wc: &WireCommit, root: &str) -> Result<Replayed, Error> {
    if !(wc.updates.is_empty() && wc.removals.is_empty() && wc.base.is_none()) {
        return Err(refused(format!(
            "{} was sent as expired, with contents; refusing the commit",
            wc.hash
        )));
    }
    check(io, wc, root).await?;
    stamp_version_at_least(io, i64::from(EXPIRY_STORAGE_VERSION)).await?;
    let writes = records(wc, root);
    loop {
        let lease = wait_for_gc(io, None).await?;
        let mut batch = writes.clone();
        batch.insert(in_flight_key(&wc.hash), marker(io));
        batch.insert(
            expired_key(&wc.hash),
            Write::Bytes(dumps(&Value::Float(io.wall()))),
        );
        let cas = Cas {
            expect: vec![(commit_root(&wc.hash), None)],
            writes: batch.into_iter().collect(),
            removes: vec![],
        };
        if io.cas(under_lease(lease, cas)).await? {
            return Ok(Replayed::Applied);
        }
        if remark(io, &wc.hash).await?.is_some() {
            return Ok(Replayed::Present);
        }
    }
}

/// An in-flight marker good from now.
fn marker(io: &Io) -> Write {
    Write::Bytes(dumps(&Value::Float(io.wall() + IN_FLIGHT_TTL)))
}

/// Refuse `wc` unless it is the commit its hash names, with `root` its
/// tree, and its parents are here and of the generations it says.
async fn check(io: &Io, wc: &WireCommit, root: &str) -> Result<(), Error> {
    // The root commit's hash is fixed rather than derived, so it is
    // checked by its shape: no parents, no info, an empty keyset.
    let recomputed = if wc.hash == ROOT_COMMIT {
        let empty = wc.parents.is_empty() && root == *EMPTY_HASH && wc.info.is_none();
        if empty && wc.expired_root.is_none() {
            ROOT_COMMIT.to_string()
        } else {
            "a root commit with content".to_string()
        }
    } else {
        let refs: Vec<&str> = wc.parents.iter().map(String::as_str).collect();
        crate::commit::commit_hash(&refs, root, wc.time, wc.info.as_ref())
    };
    if recomputed != wc.hash {
        return Err(refused(format!(
            "integrity check failed for {} (recomputed {recomputed}); refusing the commit",
            wc.hash
        )));
    }

    // The hash doesn't cover parent generations, so they are checked
    // against the parents' own records: commits made on this one count
    // from them.
    let expected = if wc.parents.is_empty() {
        None
    } else {
        let present = io
            .get(wc.parents.iter().map(|p| parent_commit(p)).collect())
            .await?;
        if let Some(p) = wc
            .parents
            .iter()
            .find(|p| !present.contains_key(&parent_commit(p)))
        {
            return Err(unsent(p, &wc.hash));
        }
        Some(generations(io, &wc.parents, &mut HashMap::new()).await?)
    };
    if expected != wc.parent_gens {
        let show = |g: &Option<Vec<u64>>| match g {
            None => "null".to_string(),
            Some(g) => format!("{g:?}"),
        };
        return Err(refused(format!(
            "parent generations {} for {} do not match its parents' {}; refusing the commit",
            show(&wc.parent_gens),
            wc.hash,
            show(&expected)
        )));
    }
    Ok(())
}

/// The records of `wc`, whose tree's root is `root`.
fn records(wc: &WireCommit, root: &str) -> BTreeMap<String, Write> {
    let parents = wc.parents.iter().map(|p| Value::Str(p.clone())).collect();
    let mut writes = BTreeMap::from([
        (commit_root(&wc.hash), Write::Bytes(dumps_str(root))),
        (
            parent_commit(&wc.hash),
            Write::Bytes(dumps(&Value::Array(parents))),
        ),
        (
            commit_time(&wc.hash),
            Write::Bytes(dumps(&Value::Float(wc.time))),
        ),
    ]);
    if let Some(gens) = &wc.parent_gens {
        let gens = Value::Array(gens.iter().map(|g| Value::Int(*g as i64)).collect());
        writes.insert(parent_gens(&wc.hash), Write::Bytes(dumps(&gens)));
    }
    if let Some(info) = &wc.info {
        writes.insert(info_key(&wc.hash), Write::Bytes(dumps(info)));
    }
    writes
}

/// What the store holds of a commit it has.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Holds {
    All,
    /// All but its contents, which have expired.
    Records,
}

/// Give a commit already in the store a fresh in-flight marker, while
/// no sweep runs and only while its root is still there, and say what
/// the store holds of it. `None` when the store lacks it, or a sweep
/// took it meanwhile, so the caller writes it in full.
async fn remark(io: &Io, commit: &str) -> Result<Option<Holds>, Error> {
    loop {
        let lease = wait_for_gc(io, None).await?;
        let (root_key, expired) = (commit_root(commit), expired_key(commit));
        let mut found = io.get(vec![root_key.clone(), expired.clone()]).await?;
        let Some(root) = found.remove(&root_key) else {
            return Ok(None);
        };
        let holds = if found.contains_key(&expired) {
            Holds::Records
        } else {
            Holds::All
        };
        let cas = Cas {
            expect: vec![(commit_root(commit), Some(root))],
            writes: vec![(in_flight_key(commit), marker(io))],
            removes: vec![],
        };
        if let Some(landed) = try_land(io, lease, cas).await? {
            return Ok(landed.then_some(holds));
        }
    }
}
