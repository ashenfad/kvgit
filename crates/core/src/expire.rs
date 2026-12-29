//! Expiry: the contents of old commits go, and their records stay.
//!
//! A commit's hash covers its parents, its root, its time and its info,
//! not the tree's bytes, so a history whose old trees are gone is still
//! the same history: it logs, its ancestry is searched, and every hash
//! stays valid. What an expired commit held can't be read, diffed or
//! merged from again, unless another store sends it. It is sent on as its
//! records alone ([`crate::wire`]).
//!
//! A commit that has expired carries a record under
//! [`crate::layout::expired_key`], written before anything it held is
//! removed. Everything that puts a head at a commit or builds a tree on
//! one's requires that it has no such record, in the write that lands,
//! or in a read fenced by the GC lease that write expects. So once a
//! sweep has written the records it means to, nothing new can come to
//! need what those commits alone held, and what landed before is found
//! by the sweep's look at the store before each piece it removes.
//!
//! This module decides which live commits stay whole; [`crate::gc`]
//! removes the rest of what is held.

use crate::error::Error;
use crate::json::Value;
use crate::layout::{
    BRANCH_HEAD_PREFIX, BRANCH_HEAD_PREV_PREFIX, EMPTY_HASH, ROOT_COMMIT, TAG_BRANCH_PREFIX,
    commit_root, commit_time, expired_key, sync_head, sync_heads_of, sync_mark,
};
use crate::machine::Io;
use crate::restore::Restore;
use crate::store::{loads_str, safe_loads};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

/// What a sweep that expires is asked for.
#[derive(Clone, Debug)]
pub struct Expire {
    /// Seconds a commit keeps what it holds after a later one replaced it.
    pub older_than: f64,
    /// Commits that keep it whatever their age, whether or not anything
    /// reaches them: the sweep takes them for tips.
    pub keep: Vec<String>,
    /// How the caller's info marks commits that restored another. A
    /// commit two tips would merge from stays whole in either reading of
    /// history: the store's, and the one [`crate::restore`] describes.
    pub restores: Vec<Restore>,
}

type Parents = HashMap<String, Vec<String>>;

/// `parents` with each commit in `back` made on the one it restored, for
/// those whose restored commit is live as well.
fn read_back(parents: &Parents, back: &HashMap<String, String>, live: &HashSet<String>) -> Parents {
    let mut out = parents.clone();
    for (c, to) in back.iter().filter(|(_, to)| live.contains(*to)) {
        out.insert(c.clone(), vec![to.clone()]);
    }
    out
}

/// Every commit two of `tips` would merge from, in the store's reading
/// of history and in the caller's, `back` being what each commit that
/// restored one restored.
pub fn bases(
    tips: &[String],
    live: &HashSet<String>,
    parents: &Parents,
    back: &HashMap<String, String>,
) -> HashSet<String> {
    let mut out = merge_bases(tips, live, parents);
    if !back.is_empty() {
        out.extend(merge_bases(tips, live, &read_back(parents, back, live)));
    }
    out
}

/// The live commits to expire, each with its tree's root. A commit stays
/// whole while it was the latest at some moment in the last
/// `older_than` seconds, which is until that long after the first
/// commit made on it: the state a branch was in a week ago is there for
/// a week, however long before that it was made. The `tips` stay whole
/// at any age (heads, tags, commits in flight and those the caller
/// keeps), as do every commit two of them would merge from and those
/// [`set_aside`]. A commit that holds nothing never expires.
#[allow(clippy::too_many_arguments)]
pub async fn choose(
    io: &Io,
    args: &Expire,
    now: f64,
    tips: &[String],
    live: &HashSet<String>,
    parents: &Parents,
    back: &HashMap<String, String>,
    expired: &HashSet<String>,
) -> Result<BTreeMap<String, String>, Error> {
    let all: Vec<String> = live.iter().cloned().collect();
    let mut keep = recent(io, &all, now - args.older_than, parents).await?;
    keep.extend(tips.iter().cloned());
    keep.extend(bases(tips, live, parents, back));
    keep.extend(set_aside(io, parents).await?);
    let old: Vec<String> = all
        .into_iter()
        .filter(|c| !keep.contains(c) && !expired.contains(c))
        .collect();
    let roots = io.get(old.iter().map(|c| commit_root(c)).collect()).await?;
    Ok(old
        .into_iter()
        .filter_map(|c| {
            let root = loads_str(roots.get(&commit_root(&c))?)?;
            (root != *EMPTY_HASH).then_some((c, root))
        })
        .collect())
}

/// Those of `commits` made at or after `cutoff`, and what they were made
/// on.
pub async fn recent(
    io: &Io,
    commits: &[String],
    cutoff: f64,
    parents: &Parents,
) -> Result<HashSet<String>, Error> {
    let mut out = made_since(io, commits, cutoff).await?;
    let on: Vec<String> = out
        .iter()
        .filter_map(|c| parents.get(c))
        .flatten()
        .cloned()
        .collect();
    out.extend(on);
    Ok(out)
}

/// The commits the store's records of its branches need whole beside
/// the heads: each head's backup, and what a branch that syncs has yet
/// to send.
pub async fn set_aside(io: &Io, parents: &Parents) -> Result<HashSet<String>, Error> {
    let mut out = unsent(io, parents).await?;
    let backups = io.scan(BRANCH_HEAD_PREV_PREFIX).await?;
    out.extend(io.get(backups).await?.values().filter_map(|r| loads_str(r)));
    Ok(out)
}

/// Every commit that is a best common ancestor of two of `tips`: one
/// both descend from, with no child both descend from too. Merging any
/// two of them reads its tree. A commit's parents are those `parents`
/// gives, which need not be the ones it records.
///
/// Each commit's set of the tips that descend from it is the union of
/// its children's, found children first; most commits have one child,
/// and share its set.
pub fn merge_bases(tips: &[String], live: &HashSet<String>, parents: &Parents) -> HashSet<String> {
    let mut bit: HashMap<&str, usize> = HashMap::new();
    for tip in tips {
        let next = bit.len();
        bit.entry(tip).or_insert(next);
    }
    let words = bit.len().div_ceil(64);
    let no_parents = Vec::new();
    let of = |c: &str| parents.get(c).unwrap_or(&no_parents);
    let mut waiting: HashMap<&str, usize> = live.iter().map(|c| (c.as_str(), 0)).collect();
    for c in live {
        for p in of(c).iter().collect::<HashSet<_>>() {
            if let Some(n) = waiting.get_mut(p.as_str()) {
                *n += 1;
            }
        }
    }
    let mut ready: VecDeque<&str> = waiting
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(c, _)| *c)
        .collect();
    let mut below: HashMap<&str, Vec<Arc<Vec<u64>>>> = HashMap::new();
    let mut out = HashSet::new();
    let mut done = HashSet::new();
    while let Some(c) = ready.pop_front() {
        done.insert(c);
        let sets = below.remove(c).unwrap_or_default();
        let own = bit.get(c);
        let mut all = vec![0u64; words];
        for set in &sets {
            for (a, b) in all.iter_mut().zip(set.iter()) {
                *a |= b;
            }
        }
        let covering = sets.iter().find(|s| ***s == all).cloned();
        let set = match (covering, own) {
            (Some(set), None) => set,
            (covering, _) => {
                if covering.is_none() && own.is_none() && uncovered(&sets, &all) {
                    out.insert(c.to_string());
                }
                if let Some(i) = own {
                    all[i / 64] |= 1 << (i % 64);
                }
                Arc::new(all)
            }
        };
        for p in of(c).iter().collect::<HashSet<_>>() {
            let Some((p, n)) = waiting.get_key_value(p.as_str()).map(|(p, n)| (*p, *n)) else {
                continue;
            };
            let sets = below.entry(p).or_default();
            if !sets.iter().any(|s| Arc::ptr_eq(s, &set)) {
                sets.push(set.clone());
            }
            waiting.insert(p, n - 1);
            if n == 1 {
                ready.push_back(p);
            }
        }
    }
    // A cycle, which only damage makes, is never ready: kept.
    out.extend(live.iter().filter(|c| !done.contains(c.as_str())).cloned());
    out
}

/// Whether some two members of `all` are in none of `sets` together.
fn uncovered(sets: &[Arc<Vec<u64>>], all: &[u64]) -> bool {
    let has = |set: &[u64], i: usize| set[i / 64] >> (i % 64) & 1 == 1;
    (0..all.len() * 64).filter(|i| has(all, *i)).any(|i| {
        let mut with = vec![0u64; all.len()];
        for set in sets.iter().filter(|s| has(s, i)) {
            for (a, b) in with.iter_mut().zip(set.iter()) {
                *a |= b;
            }
        }
        with != all
    })
}

/// What pushing each branch that syncs reads: the commits made since it
/// last synced, each one's first parent, which its changes are taken
/// from, and the head it synced to. A branch marked as syncing with no
/// such head is being sent whole.
async fn unsent(io: &Io, parents: &Parents) -> Result<HashSet<String>, Error> {
    let mut out = HashSet::new();
    let keys = io.scan(BRANCH_HEAD_PREFIX).await?;
    let heads = io.get(keys).await?;
    for (key, raw) in heads {
        let branch = &key[BRANCH_HEAD_PREFIX.len()..];
        let Some(head) = loads_str(&raw) else {
            continue;
        };
        if branch.starts_with(TAG_BRANCH_PREFIX) {
            continue;
        }
        let mut records = io.scan(&sync_heads_of(branch)).await?;
        records.extend([sync_head(branch), sync_mark(branch)]);
        let mut found = io.get(records).await?;
        let marked = found.remove(&sync_mark(branch)).is_some();
        let synced: Vec<String> = found.values().filter_map(|r| loads_str(r)).collect();
        if !marked && synced.is_empty() {
            continue;
        }
        let from = if synced.is_empty() {
            vec![None]
        } else {
            synced.iter().map(Some).collect()
        };
        for at in from {
            let sent = at.map(|at| ancestors(at, parents, &HashSet::new()));
            for c in ancestors(&head, parents, &sent.unwrap_or_default()) {
                out.extend(parents.get(&c).and_then(|ps| ps.first()).cloned());
                out.insert(c);
            }
            out.extend(at.cloned());
        }
    }
    Ok(out)
}

/// `from` and all it descends from, stopping at any of `but`.
fn ancestors(from: &str, parents: &Parents, but: &HashSet<String>) -> HashSet<String> {
    let mut out = HashSet::new();
    let mut stack = vec![from.to_string()];
    while let Some(c) = stack.pop() {
        if but.contains(&c) || !out.insert(c.clone()) {
            continue;
        }
        stack.extend(parents.get(&c).into_iter().flatten().cloned());
    }
    out
}

/// Those of `commits` made at or after `cutoff`, or at no time a number
/// can be read from.
async fn made_since(io: &Io, commits: &[String], cutoff: f64) -> Result<HashSet<String>, Error> {
    let times = io
        .get(commits.iter().map(|c| commit_time(c)).collect())
        .await?;
    Ok(commits
        .iter()
        .filter(
            |c| match times.get(&commit_time(c)).and_then(|r| safe_loads(r)) {
                Some(Value::Int(n)) => n as f64 >= cutoff,
                Some(Value::Float(x)) => x >= cutoff,
                _ => true,
            },
        )
        .cloned()
        .collect())
}

/// A commit's root as stored, `None` if the store lacks the commit;
/// fails for one that has expired. One read.
pub async fn unexpired_root(io: &Io, commit: &str) -> Result<Option<Vec<u8>>, Error> {
    let (root, expired) = (commit_root(commit), expired_key(commit));
    let mut found = io.get(vec![root.clone(), expired.clone()]).await?;
    let raw = found.remove(&root);
    if raw.is_some() && found.contains_key(&expired) {
        return Err(Error::Expired {
            commit: commit.to_string(),
        });
    }
    Ok(raw)
}

/// Fail for the first of `commits` that has expired or isn't in the
/// store: what a sweep took from under a read, which says more than the
/// name of the node the read missed.
pub async fn refuse_gone(io: &Io, commits: &[&str]) -> Result<(), Error> {
    let keys = commits
        .iter()
        .flat_map(|c| [commit_root(c), expired_key(c)])
        .collect();
    let found = io.get(keys).await?;
    for commit in commits.iter().filter(|c| **c != ROOT_COMMIT) {
        let commit = commit.to_string();
        if !found.contains_key(&commit_root(&commit)) {
            return Err(Error::UnknownCommit { commit });
        }
        if found.contains_key(&expired_key(&commit)) {
            return Err(Error::Expired { commit });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `merge_bases` against the definition, on histories drawn at
    /// random: each commit's parents are among those made before it.
    #[test]
    fn merge_bases_are_the_best_common_ancestors_of_every_pair() {
        let mut seed = 7u64;
        let mut draw = |n: usize| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as usize % n
        };
        let mut found_some = 0;
        for _ in 0..400 {
            let n = 3 + draw(14);
            let name = |i: usize| format!("c{i}");
            let mut parents = Parents::new();
            parents.insert(name(0), vec![]);
            for i in 1..n {
                let mut ps = vec![name(draw(i))];
                if draw(3) == 0 {
                    ps.push(name(draw(i)));
                }
                parents.insert(name(i), ps);
            }
            let tips: Vec<String> = (0..1 + draw(5)).map(|_| name(draw(n))).collect();
            let up: HashMap<String, HashSet<String>> = parents
                .keys()
                .map(|c| (c.clone(), ancestors(c, &parents, &HashSet::new())))
                .collect();
            let live: HashSet<String> = tips.iter().flat_map(|t| up[t].clone()).collect();
            let mut want = HashSet::new();
            for a in &tips {
                for b in &tips {
                    let common: Vec<&String> = up[a].intersection(&up[b]).collect();
                    for c in &common {
                        if !common.iter().any(|d| d != c && up[*d].contains(*c)) {
                            want.insert((*c).clone());
                        }
                    }
                }
            }
            let mut got = merge_bases(&tips, &live, &parents);
            found_some += got.len();
            // Of two tips one of which descends from the other, the base
            // is a tip.
            got.extend(tips.iter().cloned());
            assert_eq!(got, want, "{parents:?} {tips:?}");
        }
        assert!(found_some > 100);
    }
}
