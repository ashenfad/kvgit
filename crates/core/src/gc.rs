//! Garbage collection: sweep what no live commit reaches.
//!
//! A commit is live if a branch head or a tag reaches it, if it is in
//! flight (written, not yet published), or if it is younger than the
//! caller's `min_age`, which is policy alone: how long abandoned work
//! lingers. Everything an orphan alone held goes with it: its records,
//! blobs, tree nodes and chunks. A deep sweep also scans the content
//! namespaces for what no commit refers to at all, the leftovers of a
//! crash or an interrupted write.
//!
//! A sweep works out what is live without the store's GC lease, and
//! takes it only to remove, in pieces, giving it up between them. No
//! commit's batch lands while the lease is held, so writers wait out a
//! piece at most, and none at all for a sweep with nothing to remove.
//! Before each piece the sweep reads again what writers may have
//! changed since it last looked: in-flight markers (every commit written
//! but not published carries one), heads, and commits. Anything those
//! reach is live, so a sweep is safe beside writers at any `min_age`, 0
//! included. The sweep renews the lease while it holds it, and its
//! removals expect the record it last wrote, so a sweep that stalled
//! past its lease, which a writer may then have released and written
//! under, removes nothing more.
//!
//! Live content is marked from the commits' added lists, walking the
//! tree only of a commit without one, and a sweep gives live commits
//! without one a list as it goes, for a bounded time, so a store older
//! kvgit wrote stops being walked over a few sweeps.

use crate::added::Added;
use crate::error::Error;
use crate::head::{Note, Notes, resolve_head};
use crate::history::decode_parents;
use crate::json::Value;
use crate::keyset::Entry;
use crate::layout::{
    ADDED_PREFIX, BLOB_PREFIX, BRANCH_HEAD_PREFIX, COMMIT_ROOT_PREFIX, EMPTY_HASH, GC_LEASE_KEY,
    IN_FLIGHT_PREFIX, PARENT_COMMIT_PREFIX, added_key, commit_root, commit_time, info_key,
    parent_commit, parent_gens,
};
use crate::lease::{GC_WAIT_POLL, lease_expiry, released, wait_for_gc};
use crate::machine::{Cas, Io, Write};
use crate::store::{dumps, loads_str, safe_loads};
use crate::tree::{Shape, beyond_many, walk_many};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Where chunks live: content a value refers to beside its blob.
pub const CHUNK_PREFIX: &str = "kvgit:chunk:";

/// A sweep to run.
#[derive(Clone, Debug)]
pub struct Gc {
    /// Seconds an orphan is kept after it was made.
    pub min_age: f64,
    /// Whether to scan the content namespaces too.
    pub deep: bool,
    /// Whether to wait out a sweep holding the lease, rather than fail.
    pub wait: bool,
    /// Seconds the lease stays live without renewal: what a sweep that
    /// dies holding it costs writers, at most. A running sweep renews it
    /// once less than half is left.
    pub lease_ttl: f64,
    /// Keys each piece of the removal takes, fixed; `None` sizes pieces
    /// by how fast the store removes.
    pub piece_keys: Option<usize>,
}

/// Keys the first piece removes, before the store's pace is known.
const FIRST_PIECE: usize = 512;
const MIN_PIECE: usize = 128;
const MAX_PIECE: usize = 16_384;
/// Seconds a piece aims to hold the lease while it removes.
const PIECE_TARGET: f64 = 0.1;
/// Seconds writers get between pieces, at least: two of their polls.
const PIECE_GAP: f64 = 2.0 * GC_WAIT_POLL;

/// Live commits without an added list given one per batch, a batch
/// read a tree level at a time.
pub const BACKFILL_BATCH: usize = 512;
/// Seconds a sweep spends at most, a batch's overrun aside, giving
/// lists to live commits without one.
pub const BACKFILL_BUDGET: f64 = 0.5;

/// A piece's size from the last one's pace: what removes in about
/// [`PIECE_TARGET`].
fn next_piece(keys: usize, took: f64) -> usize {
    if took <= 0.0 {
        return MAX_PIECE;
    }
    ((keys as f64 / took * PIECE_TARGET) as usize).clamp(MIN_PIECE, MAX_PIECE)
}

/// The lease a running sweep holds: the record it last wrote, and when
/// that record runs out.
struct Held {
    record: Vec<u8>,
    owner: Value,
    expires: f64,
    ttl: f64,
    /// Whether the sweep still holds it: false once released.
    live: bool,
    /// When it was taken.
    taken: f64,
}

impl Held {
    /// Renew the lease if less than half its TTL is left. Fails with
    /// [`Error::GcBusy`] if the record is no longer ours: the lease
    /// lapsed and a writer released it, or another sweep took it, so
    /// what this sweep decided may no longer hold.
    async fn keep(&mut self, io: &Io) -> Result<(), Error> {
        let now = io.wall();
        if self.expires - now > self.ttl / 2.0 {
            return Ok(());
        }
        let expires = now + self.ttl;
        let record = dumps(&Value::Object(vec![
            ("owner".into(), self.owner.clone()),
            ("expires".into(), Value::Float(expires)),
        ]));
        let cas = Cas {
            expect: vec![(GC_LEASE_KEY.to_string(), Some(self.record.clone()))],
            writes: vec![(GC_LEASE_KEY.to_string(), Write::Bytes(record.clone()))],
            removes: vec![],
        };
        if !io.cas(cas).await? {
            return Err(lost());
        }
        self.record = record;
        self.expires = expires;
        Ok(())
    }
}

/// A sweep whose lease was taken from it, which removes nothing more.
fn lost() -> Error {
    Error::GcBusy(
        "The sweep's GC lease lapsed and was taken from it; it removed nothing more".into(),
    )
}

/// Run a sweep, and return how many commits it removed. A sweep that
/// outlives its lease finishes, and notes it.
pub async fn gc(io: &Io, shape: Shape, args: &Gc, notes: &mut Notes) -> Result<u64, Error> {
    // Read first: a record another sweep wrote since this repository
    // last read one empties its content cache, so the mark reads the
    // store as it is. Beside a running sweep, `wait: false` fails now,
    // not after the work.
    let raw = io.get_one(GC_LEASE_KEY).await?;
    if !args.wait
        && let Some(busy) = busy(raw.as_deref(), io.wall())
    {
        return Err(busy);
    }
    // A sweep reads every live node once; leaving them in the content
    // cache would only push out what commits and reads use.
    io.pass_cache(true);
    let mut lease = None;
    let swept = sweep(io, shape, args, &mut lease, notes).await;
    io.pass_cache(false);
    let given_up = match lease.as_mut() {
        Some(held) => release(io, held, notes).await,
        None => Ok(()),
    };
    let removed = swept?;
    given_up?;
    Ok(removed)
}

/// The error for a lease record `raw` that is live at `now`, if it is.
fn busy(raw: Option<&[u8]>, now: f64) -> Option<Error> {
    let expiry = lease_expiry(raw);
    if expiry <= now {
        return None;
    }
    let owner = raw
        .and_then(safe_loads)
        .and_then(|r| r.get("owner").cloned())
        .unwrap_or(Value::Null);
    Some(Error::GcBusy(format!(
        "A sweep holds the GC lease (owner {}, expires in {:.1}s)",
        crate::json::dumps(&owner, false),
        expiry - now
    )))
}

/// Take the lease by compare-and-swap, or fail: the write expects
/// exactly the bytes the decision was made from, so two sweeps racing
/// one expired lease can't both win, and a live one is never taken.
/// Bytes that don't hold a numeric expiry read as expired, so damage
/// under the key can't wedge the store.
async fn acquire(io: &Io, ttl: f64) -> Result<Held, Error> {
    let raw = io.get_one(GC_LEASE_KEY).await?;
    let now = io.wall();
    if let Some(busy) = busy(raw.as_deref(), now) {
        return Err(busy);
    }
    let expires = now + ttl;
    let owner = Value::Str(io.owner().await?);
    let record = Value::Object(vec![
        ("owner".into(), owner.clone()),
        ("expires".into(), Value::Float(expires)),
    ]);
    let ours = dumps(&record);
    let cas = Cas {
        expect: vec![(GC_LEASE_KEY.to_string(), raw)],
        writes: vec![(GC_LEASE_KEY.to_string(), Write::Bytes(ours.clone()))],
        removes: vec![],
    };
    if !io.cas(cas).await? {
        return Err(Error::GcBusy(
            "Another sweep took the GC lease first".into(),
        ));
    }
    Ok(Held {
        record: ours,
        owner,
        expires,
        ttl,
        live: true,
        taken: now,
    })
}

/// Give up a lease this sweep took, if the store still holds it: our
/// record overwritten with itself expired, never deleted, so a writer
/// that read the lease before this sweep began can never match it
/// again. A lease that is no longer ours was released by a writer or
/// taken by another sweep, and must not be cleared.
async fn release(io: &Io, held: &mut Held, notes: &mut Notes) -> Result<(), Error> {
    if !held.live {
        return Ok(());
    }
    held.live = false;
    let overrun = io.wall() - held.expires;
    if overrun > 0.0 {
        notes.push(Note::LeaseOverrun {
            overrun,
            ttl: held.ttl,
        });
    }
    let cas = Cas {
        expect: vec![(GC_LEASE_KEY.to_string(), Some(held.record.clone()))],
        writes: vec![(
            GC_LEASE_KEY.to_string(),
            Write::Bytes(released(&held.record)),
        )],
        removes: vec![],
    };
    io.cas(cas).await?;
    Ok(())
}

/// What the mark phase found live.
#[derive(Default)]
struct Marks {
    commits: HashSet<String>,
    blobs: HashSet<String>,
    /// Every node marked live, from a list or a walk.
    nodes: HashSet<String>,
    /// The nodes a walk went through, all beneath them marked too. A
    /// node a list names is live, but what lies beneath it may be
    /// marked only by the lists of commits before, and a commit with
    /// none is walked: so a walk passes over walked nodes alone.
    walked: HashSet<String>,
    chunks: HashSet<String>,
}

impl Marks {
    /// Mark the content of the trees at `roots`, skipping subtrees
    /// already walked.
    async fn trees(
        &mut self,
        io: &Io,
        shape: &Shape,
        roots: Vec<String>,
        lease: Option<&mut Held>,
    ) -> Result<(), Error> {
        if let Some(lease) = lease {
            lease.keep(io).await?;
        }
        let walked = &self.walked;
        let (items, visited) =
            walk_many(io.clone(), shape.clone(), roots, |h| walked.contains(h)).await?;
        for (_, raw) in items {
            let entry = Entry::decode(&raw).map_err(Error::Malformed)?;
            self.chunks.extend(entry.chunks.iter().cloned());
            self.blobs.insert(entry.blob);
        }
        self.nodes.extend(visited.iter().cloned());
        self.walked.extend(visited);
        Ok(())
    }

    /// Whether a content key is one the marks hold.
    fn holds(&self, key: &str, shape: &Shape) -> bool {
        if let Some(node) = key.strip_prefix(shape.prefix.as_str()) {
            return self.nodes.contains(node);
        }
        if let Some(chunk) = key.strip_prefix(CHUNK_PREFIX) {
            return self.chunks.contains(chunk);
        }
        self.blobs.contains(key)
    }

    /// Mark what a commit's added list names; false, marking nothing,
    /// for a list that doesn't read as one, whose commit is walked.
    fn list(&mut self, raw: &[u8]) -> bool {
        let Some(added) = Added::decode(raw) else {
            return false;
        };
        self.nodes.extend(added.nodes);
        self.blobs.extend(added.blobs);
        self.chunks.extend(added.chunks);
        true
    }
}

/// Mark, without the lease, then remove under it. `lease` is the lease
/// the removal holds last, if it took one, for the caller to give up.
async fn sweep(
    io: &Io,
    shape: Shape,
    args: &Gc,
    lease: &mut Option<Held>,
    notes: &mut Notes,
) -> Result<u64, Error> {
    let cutoff = io.now().await? - args.min_age;
    let mut marks = Marks::default();

    // In-flight markers first, heads second. Publishing a commit moves
    // its head and drops its marker in one write, so a commit published
    // after its marker was read is under a head read later, and one
    // published before has no marker to miss; read the other way round,
    // a publish between the two reads would leave it under neither.
    let marker_keys = io.scan(IN_FLIGHT_PREFIX).await?;
    let markers = io.get(marker_keys.clone()).await?;
    let wall = io.wall();
    let mut stale = Vec::new();
    let mut in_flight = Vec::new();
    for key in marker_keys {
        let live = match markers.get(&key).and_then(|raw| safe_loads(raw)) {
            Some(Value::Int(n)) => n as f64 > wall,
            Some(Value::Float(x)) => x > wall,
            _ => false,
        };
        if live {
            in_flight.push(key[IN_FLIGHT_PREFIX.len()..].to_string());
        } else {
            // Never published nor withdrawn: an ordinary orphan now,
            // kept or not by `min_age`.
            stale.push(key);
        }
    }

    // Every root is a head, tags included: a tag is a head under the
    // reserved `refs/tags/` name. Heads resolve without the caller's
    // recoverer: a sweep must not decide what is live from a guess, so
    // a head that doesn't resolve marks nothing, and its commits stay
    // young orphans until `min_age` and a repair settle it. All heads
    // are read at once, here, and checked against the commit scan below.
    let head_keys = io.scan(BRANCH_HEAD_PREFIX).await?;
    let mut heads = io.get(head_keys.clone()).await?;

    // Every commit and its parents, read at once, so history is walked
    // in memory rather than a read per generation.
    let commits: Vec<String> = io
        .scan(COMMIT_ROOT_PREFIX)
        .await?
        .into_iter()
        .map(|k| k[COMMIT_ROOT_PREFIX.len()..].to_string())
        .filter(|c| !c.is_empty())
        .collect();
    let mut known: HashSet<String> = commits.iter().cloned().collect();
    let mut rootless: BTreeSet<String> = BTreeSet::new();
    let mut parents: HashMap<String, Vec<String>> = HashMap::with_capacity(commits.len());
    {
        let mut found = io.items(PARENT_COMMIT_PREFIX).await?;
        // A commit with records but no root lost it to a sweep that
        // stopped part way, or to damage; its records go now, unless
        // live history reaches it (below).
        rootless.extend(
            found
                .keys()
                .map(|k| k[PARENT_COMMIT_PREFIX.len()..].to_string())
                .filter(|c| !c.is_empty() && !known.contains(c)),
        );
        // A host's range read is trusted to save reads, never to decide
        // what is live: a record it left out is read by key.
        let missed: Vec<String> = commits
            .iter()
            .map(|c| parent_commit(c))
            .filter(|k| !found.contains_key(k))
            .collect();
        if !missed.is_empty() {
            found.extend(io.get(missed).await?);
        }
        // A record that doesn't read is an error only for a commit the
        // sweep reaches, which reads it again by key: an orphan's damage
        // mustn't keep the sweep from removing it.
        for c in &commits {
            let record = found.get(&parent_commit(c)).map(Vec::as_slice);
            if let Ok(ps) = decode_parents(record) {
                parents.insert(c.clone(), ps);
            }
        }
    }

    // A head naming a commit the scan found is usable as it stands: no
    // sweep but this one removes a commit's root. Any other head, absent
    // commit or unreadable record, resolves the full way, backup and all.
    let mut tips = Vec::new();
    for key in head_keys {
        let raw = heads.remove(&key);
        match raw.as_deref().and_then(loads_str) {
            Some(commit) if known.contains(&commit) => tips.push(commit),
            _ => {
                let branch = &key[BRANCH_HEAD_PREFIX.len()..];
                if let Some(head) = resolve_head(io, branch, false, Some(raw), notes).await? {
                    tips.push(head);
                }
            }
        }
    }

    // Live commits: what in-flight commits and heads reach. A commit the
    // scan didn't find (one with no root record) has its parents read.
    let mut stack: Vec<String> = in_flight.into_iter().chain(tips).collect();
    loop {
        let mut unknown = BTreeSet::new();
        while let Some(c) = stack.pop() {
            if marks.commits.contains(&c) {
                continue;
            }
            match parents.get(&c) {
                Some(ps) => {
                    stack.extend(ps.iter().filter(|p| !marks.commits.contains(*p)).cloned());
                    marks.commits.insert(c);
                }
                None => {
                    unknown.insert(c);
                }
            }
        }
        if unknown.is_empty() {
            break;
        }
        let found = io
            .get(unknown.iter().map(|c| parent_commit(c)).collect())
            .await?;
        for c in unknown {
            let record = found.get(&parent_commit(&c)).map(Vec::as_slice);
            parents.insert(c.clone(), decode_parents(record)?);
            stack.push(c);
        }
    }

    // A live commit that lost its root keeps its other records: its
    // parents reach its ancestors, and its list names what it holds.
    rootless.retain(|c| !marks.commits.contains(c));

    // What live commits hold: each one's added list, and for a commit
    // without one, its tree, walked past what other walks went through.
    // Since a commit's tree is its list and the tree of a parent, and
    // every parent of a live commit is live, the two together mark it
    // all.
    let lists = io.items(ADDED_PREFIX).await?;
    let listed: HashSet<String> = lists
        .keys()
        .map(|k| k[ADDED_PREFIX.len()..].to_string())
        .collect();
    let live: Vec<String> = marks.commits.iter().cloned().collect();
    let mut unlisted = Vec::new();
    for c in live {
        if !lists.get(&added_key(&c)).is_some_and(|raw| marks.list(raw)) {
            unlisted.push(c);
        }
    }
    let found = io
        .get(unlisted.iter().map(|c| commit_root(c)).collect())
        .await?;
    let unlisted: Vec<(String, String)> = unlisted
        .into_iter()
        .filter_map(|c| {
            let root = found.get(&commit_root(&c)).and_then(|r| loads_str(r))?;
            Some((c, root))
        })
        .collect();
    let roots = unlisted.iter().map(|(_, root)| root.clone()).collect();
    marks.trees(io, &shape, roots, None).await?;
    backfill(io, &shape, &unlisted, &parents).await?;

    // Unreached commits, old enough to go or young enough to keep. One
    // with no time a number can be read from is left alone.
    let candidates: Vec<String> = commits
        .into_iter()
        .filter(|c| !marks.commits.contains(c))
        .collect();
    let records = io
        .get(
            candidates
                .iter()
                .flat_map(|c| [commit_time(c), commit_root(c)])
                .collect(),
        )
        .await?;
    let mut orphans = Vec::new();
    let mut young = Vec::new();
    for c in candidates {
        let time = match records.get(&commit_time(&c)).and_then(|r| safe_loads(r)) {
            Some(Value::Int(n)) => n as f64,
            Some(Value::Float(x)) => x,
            _ => continue,
        };
        let root = records.get(&commit_root(&c)).and_then(|r| loads_str(r));
        if time < cutoff {
            orphans.push((c, root));
        } else if let Some(root) = root {
            young.push(root);
        }
    }
    // Young orphans are kept whole, so what they hold is live too.
    marks.trees(io, &shape, young, None).await?;

    // Everything an orphan alone holds. Content is keyed by what it
    // holds, so an orphan's blob or node may be one a live commit uses;
    // the mark phase saw every live commit, so unmarked is what makes a
    // key safe to take. A damaged orphan must not stall the sweep: its
    // content is left for a deep sweep, and its records still go.
    let roots: Vec<String> = orphans
        .iter()
        .filter_map(|(_, r)| r.clone())
        .filter(|r| r != EMPTY_HASH.as_str())
        .collect();
    let mut content = match orphan_content(io, &shape, roots.clone(), &marks).await {
        Ok(content) => content,
        Err(Error::Host) => return Err(Error::Host),
        Err(_) => {
            let mut content = BTreeSet::new();
            for root in roots {
                match orphan_content(io, &shape, vec![root], &marks).await {
                    Ok(found) => content.extend(found),
                    Err(Error::Host) => return Err(Error::Host),
                    Err(_) => {}
                }
            }
            content
        }
    };
    // A commit whose root is gone, and whose list outlived it: a sweep
    // that doesn't know lists took the commit and its content, or one
    // that stopped part way took the root alone. What the list names
    // that nothing live holds goes, in case it is the second.
    for c in &listed {
        if known.contains(c) || marks.commits.contains(c) {
            continue;
        }
        rootless.insert(c.clone());
        if let Some(added) = lists.get(&added_key(c)).and_then(|r| Added::decode(r)) {
            content.extend(
                added
                    .nodes
                    .into_iter()
                    .map(|n| format!("{}{n}", shape.prefix))
                    .chain(added.blobs)
                    .chain(
                        added
                            .chunks
                            .into_iter()
                            .map(|c| format!("{CHUNK_PREFIX}{c}")),
                    )
                    .filter(|k| !marks.holds(k, &shape)),
            );
        }
    }

    if args.deep {
        // What no orphan's tree points at: a crash's leftovers, an
        // interrupted write, a damaged orphan's content.
        for key in io.scan(&shape.prefix).await? {
            let node = &key[shape.prefix.len()..];
            if !node.is_empty() && !marks.nodes.contains(node) {
                content.insert(key);
            }
        }
        for key in io.scan(CHUNK_PREFIX).await? {
            let chunk = &key[CHUNK_PREFIX.len()..];
            if !chunk.is_empty() && !marks.chunks.contains(chunk) {
                content.insert(key);
            }
        }
        for key in io.scan(BLOB_PREFIX).await? {
            if !marks.blobs.contains(&key) {
                content.insert(key);
            }
        }
    }

    let mut removal = Removal {
        markers: stale,
        orphans: orphans.into_iter().collect(),
        content,
        rootless,
        removed: 0,
    };
    let mut seen = Seen {
        marks,
        known: &mut known,
        parents: &mut parents,
    };
    if removal.is_empty() {
        return Ok(0);
    }
    remove(io, &shape, &mut removal, &mut seen, lease, notes, args).await?;
    Ok(removal.removed)
}

/// What a sweep removes, and in what order. Orphans' roots go first:
/// once a commit's root is gone nothing can name it, so nothing written
/// later can come to hold what it held. Content follows, then the rest
/// of each commit's records, its list last of all with them. A sweep
/// that stops part way leaves commits whose lists outlived their roots,
/// and the next sweep takes what those lists name.
struct Removal {
    /// Stale in-flight markers.
    markers: Vec<String>,
    /// Orphans whose roots are still there, each with its tree's root.
    orphans: BTreeMap<String, Option<String>>,
    /// Keys of blobs, tree nodes and chunks.
    content: BTreeSet<String>,
    /// Commits whose roots are gone, whose other records are to go,
    /// none of them reached from a live commit.
    rootless: BTreeSet<String>,
    /// Orphans whose roots went.
    removed: u64,
}

impl Removal {
    fn is_empty(&self) -> bool {
        self.markers.is_empty()
            && self.orphans.is_empty()
            && self.content.is_empty()
            && self.rootless.is_empty()
    }

    /// Up to `size` keys to remove next, in order, a commit's records
    /// never split between two pieces.
    fn take(&mut self, size: usize, known: &mut HashSet<String>) -> Vec<String> {
        let mut keys = Vec::new();
        while keys.len() < size
            && let Some(marker) = self.markers.pop()
        {
            keys.push(marker);
        }
        while keys.len() < size
            && let Some((c, _)) = self.orphans.pop_first()
        {
            keys.push(commit_root(&c));
            // Gone from what the sweep knows, so a commit written again
            // under the same hash reads as new.
            known.remove(&c);
            self.rootless.insert(c);
            self.removed += 1;
        }
        if !self.orphans.is_empty() {
            return keys;
        }
        while keys.len() < size
            && let Some(key) = self.content.pop_first()
        {
            keys.push(key);
        }
        if !self.content.is_empty() {
            return keys;
        }
        while keys.len() < size
            && let Some(c) = self.rootless.pop_first()
        {
            keys.extend([
                parent_commit(&c),
                parent_gens(&c),
                commit_time(&c),
                info_key(&c),
                added_key(&c),
            ]);
        }
        keys
    }
}

/// What the sweep has seen live, and of history.
struct Seen<'a> {
    marks: Marks,
    known: &'a mut HashSet<String>,
    parents: &'a mut HashMap<String, Vec<String>>,
}

/// Remove in pieces, each under the lease, which is given up between
/// them so writers can land. Before each piece, what was written since
/// the sweep last looked is checked: an orphan a head, marker or new
/// commit now reaches is live again, and content a new commit holds
/// stays. A piece after the first that can't take the lease back,
/// another sweep having it, stops the removal there, for that sweep to
/// finish.
async fn remove(
    io: &Io,
    shape: &Shape,
    removal: &mut Removal,
    seen: &mut Seen<'_>,
    lease: &mut Option<Held>,
    notes: &mut Notes,
    args: &Gc,
) -> Result<(), Error> {
    let mut size = args.piece_keys.unwrap_or(FIRST_PIECE);
    loop {
        let held = match lease.as_mut() {
            None => {
                let taken = loop {
                    if args.wait {
                        wait_for_gc(io, None).await?;
                    }
                    match acquire(io, args.lease_ttl).await {
                        Err(Error::GcBusy(_)) if args.wait => continue,
                        taken => break taken?,
                    }
                };
                lease.insert(taken)
            }
            Some(last) => {
                // Writers get as long as the lease was held, so a sweep
                // holds it half the time at most.
                let held_for = io.wall() - last.taken;
                release(io, last, notes).await?;
                io.wait(held_for.max(PIECE_GAP)).await?;
                match acquire(io, args.lease_ttl).await {
                    Ok(taken) => {
                        *last = taken;
                        last
                    }
                    Err(Error::GcBusy(_)) => return Ok(()),
                    Err(e) => return Err(e),
                }
            }
        };
        recheck(io, shape, removal, seen, held).await?;
        let keys = removal.take(size, seen.known);
        if keys.is_empty() {
            return Ok(());
        }
        // Only under the lease as last renewed: a writer that released
        // a lapsed lease may have written what these removals would take.
        held.keep(io).await?;
        let started = io.wall();
        let count = keys.len();
        let cas = Cas {
            expect: vec![(GC_LEASE_KEY.to_string(), Some(held.record.clone()))],
            writes: vec![],
            removes: keys,
        };
        if !io.cas(cas).await? {
            return Err(lost());
        }
        if args.piece_keys.is_none() {
            size = next_piece(count, io.wall() - started);
        }
        if removal.is_empty() {
            return Ok(());
        }
    }
}

/// What was written while the lease was given up, against what is left
/// to remove. In-flight markers first, heads second, as in the mark
/// phase. Every commit written meanwhile is live; so is any orphan that
/// a head, a marker or one of those commits reaches, which only comes
/// about while its root is still there, before any content has gone.
async fn recheck(
    io: &Io,
    shape: &Shape,
    removal: &mut Removal,
    seen: &mut Seen<'_>,
    lease: &mut Held,
) -> Result<(), Error> {
    let marker_keys = io.scan(IN_FLIGHT_PREFIX).await?;
    let markers = io.get(marker_keys.clone()).await?;
    let wall = io.wall();
    let mut tips = Vec::new();
    let mut fresh_markers = HashSet::new();
    for key in marker_keys {
        let live = match markers.get(&key).and_then(|raw| safe_loads(raw)) {
            Some(Value::Int(n)) => n as f64 > wall,
            Some(Value::Float(x)) => x > wall,
            _ => false,
        };
        if live {
            tips.push(key[IN_FLIGHT_PREFIX.len()..].to_string());
            fresh_markers.insert(key);
        }
    }
    // A marker written again since it was found stale protects again.
    removal.markers.retain(|k| !fresh_markers.contains(k));
    let head_keys = io.scan(BRANCH_HEAD_PREFIX).await?;
    let heads = io.get(head_keys).await?;
    tips.extend(heads.values().filter_map(|raw| loads_str(raw)));

    lease.keep(io).await?;
    let fresh: Vec<String> = io
        .scan(COMMIT_ROOT_PREFIX)
        .await?
        .into_iter()
        .map(|k| k[COMMIT_ROOT_PREFIX.len()..].to_string())
        .filter(|c| !c.is_empty() && !seen.known.contains(c))
        .collect();
    let mut walk = Vec::new();
    if !fresh.is_empty() {
        let found = io
            .get(
                fresh
                    .iter()
                    .flat_map(|c| [commit_root(c), parent_commit(c), added_key(c)])
                    .collect(),
            )
            .await?;
        for c in &fresh {
            let record = found.get(&parent_commit(c)).map(Vec::as_slice);
            seen.parents.insert(c.clone(), decode_parents(record)?);
            seen.known.insert(c.clone());
            // Written again: its records stay.
            removal.rootless.remove(c);
            let listed = found
                .get(&added_key(c))
                .is_some_and(|raw| seen.marks.list(raw));
            if !listed && let Some(root) = found.get(&commit_root(c)).and_then(|r| loads_str(r)) {
                walk.push(root);
            }
        }
        tips.extend(fresh.iter().cloned());
    }

    // Walk back from every tip to what was live already, bringing back
    // the orphans on the way, whose trees are then walked like those of
    // new commits without lists.
    let mut stack = tips;
    let mut visited = HashSet::new();
    let mut rootless = Vec::new();
    while let Some(c) = stack.pop() {
        if !visited.insert(c.clone()) {
            continue;
        }
        if let Some(root) = removal.orphans.remove(&c) {
            seen.marks.commits.insert(c.clone());
            walk.extend(root);
        } else if seen.marks.commits.contains(&c) {
            // Live from the start, and so is all it descends from.
            continue;
        } else if removal.rootless.remove(&c) {
            // Without its root, reached now: its records stay, and its
            // list, all that can be marked of it, is read below.
            seen.marks.commits.insert(c.clone());
            rootless.push(c.clone());
        }
        // A record that didn't read in bulk is read again now the commit
        // is reached, and is an error if it still doesn't.
        let ps = match seen.parents.get(&c) {
            Some(ps) => ps.clone(),
            None => {
                let raw = io.get_one(&parent_commit(&c)).await?;
                let ps = decode_parents(raw.as_deref())?;
                seen.parents.insert(c.clone(), ps.clone());
                ps
            }
        };
        stack.extend(ps);
    }
    if !rootless.is_empty() {
        let lists = io
            .get(rootless.iter().map(|c| added_key(c)).collect())
            .await?;
        for raw in lists.values() {
            seen.marks.list(raw);
        }
    }
    seen.marks.commits.extend(fresh);
    seen.marks.trees(io, shape, walk, Some(lease)).await?;
    removal.content.retain(|k| !seen.marks.holds(k, shape));
    Ok(())
}

/// Give live commits that have no added list one, as many as
/// [`BACKFILL_BUDGET`] allows, so later sweeps mark them from lists
/// rather than walking their trees. A commit's list is what its tree
/// holds beyond its first parent's, which is live whenever it is: the
/// sweep's own walk, which skips what any live commit holds, would name
/// too little once that commit went. A list adds marks and is the same
/// bytes whoever writes it, so no lease is needed; one written for a
/// commit another sweep removes meanwhile is removed by the next. A
/// commit with an empty tree, the root commit among them, costs nothing
/// to walk and gets none. `unlisted` pairs each commit with its root.
async fn backfill(
    io: &Io,
    shape: &Shape,
    unlisted: &[(String, String)],
    parents: &HashMap<String, Vec<String>>,
) -> Result<(), Error> {
    let started = io.wall();
    let todo: Vec<&(String, String)> = unlisted
        .iter()
        .filter(|(_, root)| root != EMPTY_HASH.as_str())
        .collect();
    for batch in todo.chunks(BACKFILL_BATCH) {
        if io.wall() - started >= BACKFILL_BUDGET {
            break;
        }
        let first = |c: &String| parents.get(c).and_then(|ps| ps.first());
        let found = io
            .get(
                batch
                    .iter()
                    .filter_map(|(c, _)| first(c).map(|p| commit_root(p)))
                    .collect(),
            )
            .await?;
        let mut whose = Vec::new();
        let mut pairs = Vec::new();
        for (c, tree) in batch.iter().copied() {
            let base = first(c)
                .and_then(|p| found.get(&commit_root(p)))
                .and_then(|r| loads_str(r))
                .unwrap_or_else(|| EMPTY_HASH.clone());
            whose.push(c);
            pairs.push((base, tree.clone()));
        }
        let beyond = beyond_many(io.clone(), shape.clone(), pairs).await?;
        let mut writes = Vec::new();
        for (c, beyond) in whose.into_iter().zip(beyond) {
            // A commit missing a node of its own keeps being walked.
            let Some((nodes, entries)) = beyond else {
                continue;
            };
            let mut added = Added {
                nodes,
                ..Added::default()
            };
            for (_, raw) in entries {
                let entry = Entry::decode(&raw).map_err(Error::Malformed)?;
                added.blobs.push(entry.blob);
                added.chunks.extend(entry.chunks);
            }
            writes.push((added_key(c), Write::Bytes(added.encode())));
        }
        if !writes.is_empty() {
            io.cas(Cas {
                expect: vec![],
                writes,
                removes: vec![],
            })
            .await?;
        }
    }
    Ok(())
}

/// The keys of what the trees at `roots` hold that nothing live does.
async fn orphan_content(
    io: &Io,
    shape: &Shape,
    roots: Vec<String>,
    marks: &Marks,
) -> Result<BTreeSet<String>, Error> {
    let nodes = &marks.nodes;
    let (items, visited) =
        walk_many(io.clone(), shape.clone(), roots, |h| nodes.contains(h)).await?;
    let mut out = BTreeSet::new();
    for (_, raw) in items {
        let entry = Entry::decode(&raw).map_err(Error::Malformed)?;
        if !marks.blobs.contains(&entry.blob) {
            out.insert(entry.blob);
        }
        for chunk in entry.chunks {
            if !marks.chunks.contains(&chunk) {
                out.insert(format!("{CHUNK_PREFIX}{chunk}"));
            }
        }
    }
    out.extend(visited.into_iter().map(|n| format!("{}{n}", shape.prefix)));
    Ok(out)
}
