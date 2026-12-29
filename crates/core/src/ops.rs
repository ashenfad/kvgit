//! Operations by name, for hosts: each takes its arguments as one JSON
//! object and answers with a JSON value, so a host binds them all
//! through one class rather than one per operation. A commit answers
//! with what it committed instead.

use crate::ancestry;
use crate::base64;
use crate::error::Error;
use crate::expire::{Expire, unexpired_root};
use crate::gc::{self, Gc};
use crate::head::{self, Notes, Resolved};
use crate::history;
use crate::json::Value;
use crate::keyset;
use crate::layout::commit_root;
use crate::machine::{Io, Machine};
use crate::merge::{self, Change, Merged, Resolution, Rules};
use crate::refs::{self, Ref};
use crate::restore::Restore;
use crate::store::{dumps_str, loads_str};
use crate::synced::{self, Owner, PullPlan, PushPlan};
use crate::version;
use crate::wire;
use crate::worktree;
use crate::write::{self, CommitArgs, Committed, Done, MergeArgs};
use std::collections::{BTreeMap, HashMap};

/// What an operation answers with.
#[derive(Debug)]
pub enum Out {
    Value(Value),
    Committed(Box<Committed>),
}

/// An operation in progress.
pub type Op = Machine<Done<Out>>;

/// The operations [`call`] knows, each with the arguments it takes:
///
/// - `resolve_head {branch, recover}`: `{commit, root}`, or null.
/// - `head_of {branch, recover}`: `{commit, root}` of a branch that
///   must exist and resolve.
/// - `repair_head {branch, recover}`: the commit the head now names, or
///   null.
/// - `heal_head {branch, commit}`: whether a damaged head was replaced.
/// - `recover_by_commit_scan {branch}`: the guess, or null.
/// - `branches {}`: the names, sorted.
/// - `branch_exists {name}`, `create_branch {name, target}`,
///   `delete_branch {name}`.
/// - `latest_head {branch, base, recover}`: the commit the branch's head
///   resolves to, or null; one read when it is still `base`.
/// - `resolve_tag {name}`: the commit, or null.
/// - `tags {}`: `[name, commit]` pairs, sorted by name.
/// - `tag_info {name}`: `{name, commit, time, info, dangling}`, or null.
/// - `create_tag {name, target, info}`, `delete_tag {name}`.
/// - `resolve_ref {commit | branch | tag, recover}`: `{commit, root}` of
///   a commit that must be in the store, with a root that is a string.
/// - `get_commit {commit}`: `{hash, parents, time, info, root}`.
/// - `log {start, limit, first_parent}`: emits lists of records, newest
///   first; answers null.
/// - `diff {a, b}`: `{added, removed, modified}`, each a sorted list of
///   keys, between two commits in the store.
/// - `merge_base {a, b, check, restores?}`: `{base, generations}`, the
///   base or null and `[commit, generation]` pairs worked out on the
///   way; with `check`, both commits must be in the store. `restores`,
///   a list of `{to, has, lacks}`, says which commits read as made
///   on the one they restored ([`crate::restore`]).
/// - `ancestry_delta {want, have}`: `[commit, parents]` for each commit
///   reachable from `want` and from none of `have`, a list; `want`'s
///   side must be in the store.
/// - `is_ancestor {ancestor, from}`: whether `ancestor` is `from` or in
///   its history; false for a commit the store lacks.
/// - `ancestors_above {have, floor}`: the commits reachable from `have`
///   of generation `floor` and above, sorted; on history without
///   generations, all of them.
/// - `sync_head {branch, remote}`, `claim_sync_head {branch, remote}`:
///   the head the branch last synced to, or null. `remote` is null for
///   no remote named, else `{id}`, the id null for a remote without one.
/// - `set_sync_head {branch, commit, remote}`,
///   `clear_sync_head {branch, remote}`, `mark_syncing {branch}`: null.
/// - `has_sync_head {branch}`: whether the branch syncs somewhere.
/// - `delete_branch_unless_synced {name}`: whether the branch went.
/// - `publish_head {branch, expected, head, in_flight}`: whether the
///   branch moved from `expected` (null: was created) to `head`, a
///   commit that must be in the store.
/// - `pull_plan {branch, remote, remote_head}`: `{local_head, status,
///   have}`, with `status` null when the pull fetches against `have`.
/// - `pull_finish {branch, remote, remote_head, local_head, in_flight}`:
///   `{status, local_head}` once the fetch has landed.
/// - `push_start {branch, remote}`: `{local_head, sync_head}` of a
///   branch that must exist, marked syncing.
/// - `push_plan {branch, remote, local_head, sync_head, remote_head}`:
///   `{status, expected, have}`, with `status` null when the push sends
///   against `have`, moving the remote's ref from `expected`.
/// - `wire_walk {want, have}`: emits the commits reachable from `want`
///   and from none of `have`, parents first, each as `{hash, parents,
///   parent_gens, time, info, updates, removals, base, expired_root}`
///   (see [`wire::walk`]); answers null.
/// - `wire_replay {hash, parents, parent_gens, time, info, updates,
///   removals, base?, expired_root?}`: write one commit of such a
///   stream, `updates` as `[key, blob, size]`, the blobs' bytes held by
///   the host; `"applied"`, or `"present"` for one already in the store.
/// - `check_version {stamp}`: refuse a store of another storage layout;
///   with `stamp`, stamp a fresh one. Null.
/// - `gc {min_age, deep, wait, lease_ttl, piece_keys?}`: the number of commits swept,
///   after the same check, which stamps nothing.
/// - `expire {older_than, keep, restores?, min_age, wait, lease_ttl, piece_keys?}`:
///   the number of commits whose contents expired, after the same check.
/// - `reset_branch {name, target}`: whether the branch moved; false when
///   `target` isn't in the store.
///
/// On the worktree the operation is given:
///
/// - `wt_lookup {keys}`: `[key, entry]` for each of the keys it holds,
///   each entry `[blob, size, chunks]`.
/// - `wt_contains {key}`: whether it holds the key.
/// - `wt_keys {}`: every key, sorted.
/// - `wt_keys_with_prefix {prefixes}`: sorted union of prefix ranges.
/// - `wt_move {root}`: move it to a root it didn't write; null.
/// - `wt_checkout {commit}`: move it to a commit, reading the commit's
///   root and records in one read; `{root, generation}`, either null
///   when the store holds none.
pub const NAMES: &[&str] = &[
    "resolve_head",
    "head_of",
    "repair_head",
    "heal_head",
    "recover_by_commit_scan",
    "branches",
    "branch_exists",
    "create_branch",
    "delete_branch",
    "resolve_tag",
    "tags",
    "tag_info",
    "create_tag",
    "delete_tag",
    "resolve_ref",
    "get_commit",
    "log",
    "diff",
    "merge_base",
    "ancestry_delta",
    "is_ancestor",
    "ancestors_above",
    "sync_head",
    "claim_sync_head",
    "set_sync_head",
    "clear_sync_head",
    "mark_syncing",
    "has_sync_head",
    "delete_branch_unless_synced",
    "publish_head",
    "pull_plan",
    "pull_finish",
    "push_start",
    "push_plan",
    "wire_walk",
    "wire_replay",
    "check_version",
    "gc",
    "expire",
    "reset_branch",
    "wt_lookup",
    "wt_contains",
    "wt_keys",
    "wt_keys_with_prefix",
    "wt_move",
    "wt_checkout",
    "latest_head",
];

/// Start operation `name` on `args`, an object.
pub fn call(name: &str, args: Value) -> Result<Op, Error> {
    if !NAMES.contains(&name) {
        return Err(Error::Invalid(format!("no operation is named {name:?}")));
    }
    let name = name.to_string();
    Ok(Machine::new(move |io| async move {
        let mut notes = Notes::new();
        let result = run(&io, &name, &args, &mut notes).await.map(Out::Value);
        Done { result, notes }
    }))
}

/// Start a commit. Given a worktree, one that lands moves it.
pub fn commit(args: CommitArgs) -> Op {
    Machine::new(move |io| async move {
        let tree = io.tree();
        let done = write::commit(io, args).await;
        landed(tree, done)
    })
}

/// Move a worktree to what a commit or merge landed.
fn landed(tree: Option<worktree::Shared>, done: Done<Committed>) -> Done<Out> {
    if let (Some(tree), Ok(c)) = (tree, &done.result)
        && c.merged
        && let Some(commit) = &c.commit
        && let Some((_, root)) = c.roots.iter().find(|(r, _)| r == commit)
    {
        tree.lock().unwrap().landed(root.clone(), &c.changes);
    }
    Done {
        result: done.result.map(|c| Out::Committed(Box::new(c))),
        notes: done.notes,
    }
}

/// Start a merge or an apply. Given a worktree, one that lands moves it.
pub fn merge(args: MergeArgs) -> Op {
    Machine::new(move |io| async move {
        let tree = io.tree();
        let done = write::merge(io, args).await;
        landed(tree, done)
    })
}

/// Resolve a three-way merge over values the host names: each side's
/// changes from a base it chose, every value a blob whose bytes the host
/// holds. It answers with the resolution and writes nothing:
/// `{updates, removals, merged, made, auto_merged, carried}`, where
/// `updates` and `merged` name blobs (`[key, blob]`), `made` gives the
/// text merge's bytes (`[key, base64]`), and the rest are keys.
pub fn resolve(
    ours: BTreeMap<String, Change>,
    theirs: BTreeMap<String, Change>,
    rules: Rules,
) -> Op {
    Machine::new(move |io| async move {
        let result = merge::resolve(&io, &ours, &theirs, &rules)
            .await
            .map(|r| Out::Value(resolution(r)));
        Done {
            result,
            notes: Notes::new(),
        }
    })
}

fn resolution(r: Resolution) -> Value {
    let pairs = |items: Vec<(String, String)>| {
        Value::Array(
            items
                .into_iter()
                .map(|(k, v)| Value::Array(vec![Value::Str(k), Value::Str(v)]))
                .collect(),
        )
    };
    let mut merged = Vec::new();
    let mut made = Vec::new();
    for (key, value) in r.merged {
        match value {
            Merged::Held { blob, .. } => merged.push((key, blob)),
            Merged::Made(bytes) => made.push((key, base64::encode(&bytes))),
        }
    }
    Value::Object(vec![
        (
            "updates".into(),
            pairs(r.updates.into_iter().map(|(k, e)| (k, e.blob)).collect()),
        ),
        ("removals".into(), strings(r.removals.into_iter().collect())),
        ("merged".into(), pairs(merged)),
        ("made".into(), pairs(made)),
        ("auto_merged".into(), strings(r.auto_merged)),
        ("carried".into(), strings(r.carried)),
    ])
}

fn arg<'a>(args: &'a Value, name: &str) -> Result<&'a Value, Error> {
    args.get(name)
        .ok_or_else(|| Error::Invalid(format!("the arguments lack {name:?}")))
}

fn text<'a>(args: &'a Value, name: &str) -> Result<&'a str, Error> {
    arg(args, name)?
        .as_str()
        .ok_or_else(|| Error::Invalid(format!("{name:?} isn't a string")))
}

fn flag(args: &Value, name: &str) -> Result<bool, Error> {
    match arg(args, name)? {
        Value::Bool(b) => Ok(*b),
        _ => Err(Error::Invalid(format!("{name:?} isn't true or false"))),
    }
}

fn number(args: &Value, name: &str) -> Result<Option<u64>, Error> {
    match arg(args, name)? {
        Value::Null => Ok(None),
        Value::Int(n) if *n >= 0 => Ok(Some(*n as u64)),
        _ => Err(Error::Invalid(format!("{name:?} isn't a count"))),
    }
}

/// How the caller's info marks commits that restored another: a list of
/// `{to, has, lacks}`, none when absent.
fn restores(args: &Value) -> Result<Vec<Restore>, Error> {
    let invalid = || Error::Invalid("\"restores\" isn't a list of rules".into());
    let rules = match args.get("restores") {
        None | Some(Value::Null) => return Ok(vec![]),
        Some(Value::Array(rules)) => rules,
        Some(_) => return Err(invalid()),
    };
    rules
        .iter()
        .map(|rule| {
            let has = match arg(rule, "has")? {
                Value::Object(fields) => fields.clone(),
                _ => return Err(invalid()),
            };
            Ok(Restore {
                to: text(rule, "to")?.to_string(),
                has,
                lacks: texts(rule, "lacks")?,
            })
        })
        .collect()
}

/// The keyset root of a commit that must be in the store, unexpired.
async fn root_of(io: &Io, commit: &str) -> Result<String, Error> {
    match unexpired_root(io, commit).await? {
        Some(raw) => Ok(loads_str(&raw).unwrap_or_else(|| crate::layout::EMPTY_HASH.clone())),
        None => Err(Error::UnknownCommit {
            commit: commit.to_string(),
        }),
    }
}

fn seconds(args: &Value, name: &str) -> Result<f64, Error> {
    match arg(args, name)? {
        Value::Int(n) => Ok(*n as f64),
        Value::Float(x) => Ok(*x),
        _ => Err(Error::Invalid(format!("{name:?} isn't a number"))),
    }
}

fn opt_str(s: Option<String>) -> Value {
    s.map_or(Value::Null, Value::Str)
}

fn resolved(r: Resolved) -> Value {
    Value::Object(vec![
        ("commit".into(), Value::Str(r.commit)),
        ("root".into(), opt_str(r.root)),
    ])
}

/// A string argument that may be null.
fn opt_text<'a>(args: &'a Value, name: &str) -> Result<Option<&'a str>, Error> {
    match arg(args, name)? {
        Value::Null => Ok(None),
        _ => text(args, name).map(Some),
    }
}

fn texts(args: &Value, name: &str) -> Result<Vec<String>, Error> {
    let invalid = || Error::Invalid(format!("{name:?} isn't a list of strings"));
    match arg(args, name)? {
        Value::Array(items) => items
            .iter()
            .map(|v| v.as_str().map(str::to_string).ok_or_else(invalid))
            .collect(),
        _ => Err(invalid()),
    }
}

/// A commit as `wire_replay` takes it.
fn wire_commit(args: &Value) -> Result<wire::WireCommit, Error> {
    let invalid = |what: &str| Error::Invalid(format!("a wire commit's {what} is malformed"));
    let parent_gens = match arg(args, "parent_gens")? {
        Value::Null => None,
        Value::Array(items) => Some(
            items
                .iter()
                .map(|g| match g {
                    Value::Int(n) if *n >= 0 => Ok(*n as u64),
                    _ => Err(invalid("parent generations")),
                })
                .collect::<Result<_, _>>()?,
        ),
        _ => return Err(invalid("parent generations")),
    };
    let updates = match arg(args, "updates")? {
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Array(parts) => match parts.as_slice() {
                    [Value::Str(key), Value::Str(blob), Value::Int(size)] if *size >= 0 => {
                        Ok((key.clone(), blob.clone(), *size as u64))
                    }
                    _ => Err(invalid("updates")),
                },
                _ => Err(invalid("updates")),
            })
            .collect::<Result<_, _>>()?,
        _ => return Err(invalid("updates")),
    };
    let optional = |name: &str| -> Result<Option<String>, Error> {
        match args.get(name) {
            None => Ok(None),
            Some(_) => Ok(opt_text(args, name)?.map(str::to_string)),
        }
    };
    Ok(wire::WireCommit {
        hash: text(args, "hash")?.to_string(),
        parents: texts(args, "parents")?,
        parent_gens,
        time: seconds(args, "time")?,
        info: match arg(args, "info")? {
            Value::Null => None,
            info => Some(info.clone()),
        },
        updates,
        removals: texts(args, "removals")?,
        base: optional("base")?,
        expired_root: optional("expired_root")?,
    })
}

/// The remote a sync head belongs to: null for none named, else `{id}`.
fn owner<'a>(args: &'a Value, name: &str) -> Result<Owner<'a>, Error> {
    match arg(args, name)? {
        Value::Null => Ok(Owner::Any),
        remote @ Value::Object(_) => match remote.get("id") {
            None | Some(Value::Null) => Ok(Owner::Shared),
            Some(Value::Str(id)) => Ok(Owner::Remote(id)),
            Some(_) => Err(Error::Invalid(format!("{name:?}'s id isn't a string"))),
        },
        _ => Err(Error::Invalid(format!("{name:?} isn't a remote"))),
    }
}

/// The stored size an entry records, `null` for no entry or one that
/// records none (written before sizes were kept) or no count.
fn stored_size(entry: Option<&keyset::Entry>) -> Value {
    match entry.map(|e| &e.size) {
        Some(Value::Int(n)) if *n >= 0 => Value::Int(*n),
        _ => Value::Null,
    }
}

fn strings(items: Vec<String>) -> Value {
    Value::Array(items.into_iter().map(Value::Str).collect())
}

async fn run(io: &Io, name: &str, args: &Value, notes: &mut Notes) -> Result<Value, Error> {
    Ok(match name {
        "resolve_head" => {
            let found = head::resolve(
                io,
                text(args, "branch")?,
                flag(args, "recover")?,
                None,
                notes,
            )
            .await?;
            found.map_or(Value::Null, resolved)
        }
        "head_of" => {
            resolved(head::head_of(io, text(args, "branch")?, flag(args, "recover")?, notes).await?)
        }
        "repair_head" => opt_str(
            head::repair_head(io, text(args, "branch")?, flag(args, "recover")?, notes).await?,
        ),
        "heal_head" => {
            let recovered = dumps_str(text(args, "commit")?);
            Value::Bool(head::heal_head(io, text(args, "branch")?, &recovered, notes).await?)
        }
        "recover_by_commit_scan" => {
            opt_str(head::recover_by_commit_scan(io, text(args, "branch")?).await?)
        }
        "branches" => strings(refs::branches(io).await?),
        "branch_exists" => Value::Bool(refs::branch_exists(io, text(args, "name")?).await?),
        "create_branch" => {
            refs::create_branch(io, text(args, "name")?, text(args, "target")?).await?;
            Value::Null
        }
        "delete_branch" => {
            let expected = match args.get("expected") {
                None | Some(Value::Null) => None,
                Some(Value::Str(commit)) => Some(commit.as_str()),
                Some(_) => return Err(Error::Invalid("\"expected\" isn't a string".into())),
            };
            refs::delete_branch(io, text(args, "name")?, expected).await?;
            Value::Null
        }
        "resolve_tag" => opt_str(refs::resolve_tag(io, text(args, "name")?).await?),
        "tags" => Value::Array(
            refs::tags(io)
                .await?
                .into_iter()
                .map(|(name, commit)| Value::Array(vec![Value::Str(name), Value::Str(commit)]))
                .collect(),
        ),
        "tag_info" => match refs::tag_info(io, text(args, "name")?).await? {
            None => Value::Null,
            Some(t) => Value::Object(vec![
                ("name".into(), Value::Str(t.name)),
                ("commit".into(), Value::Str(t.commit)),
                ("time".into(), t.time.map_or(Value::Null, Value::Float)),
                ("info".into(), t.info.unwrap_or(Value::Null)),
                ("dangling".into(), Value::Bool(t.dangling)),
            ]),
        },
        "create_tag" => {
            let info = match arg(args, "info")? {
                Value::Null => None,
                info @ Value::Object(_) => Some(info.clone()),
                _ => return Err(Error::Invalid("a tag's info must be an object".into())),
            };
            refs::create_tag(io, text(args, "name")?, text(args, "target")?, info).await?;
            Value::Null
        }
        "delete_tag" => {
            refs::delete_tag(io, text(args, "name")?).await?;
            Value::Null
        }
        "resolve_ref" => {
            let given: Vec<Ref> = [
                ("commit", Ref::Commit as fn(String) -> Ref),
                ("branch", Ref::Branch),
                ("tag", Ref::Tag),
            ]
            .into_iter()
            .filter_map(|(name, make)| args.get(name)?.as_str().map(|s| make(s.to_string())))
            .collect();
            let [r] = given.as_slice() else {
                return Err(Error::Invalid(
                    "name exactly one of commit, branch or tag".into(),
                ));
            };
            let (commit, root) = refs::resolve_ref(io, r, flag(args, "recover")?, notes).await?;
            Value::Object(vec![
                ("commit".into(), Value::Str(commit)),
                ("root".into(), Value::Str(root)),
            ])
        }
        "get_commit" => history::get_commit(io, text(args, "commit")?)
            .await?
            .to_value(),
        "log" => {
            let (start, limit) = (text(args, "start")?, number(args, "limit")?);
            history::log(io, start, limit, flag(args, "first_parent")?).await?;
            Value::Null
        }
        "diff" => {
            let (a, b) = (
                root_of(io, text(args, "a")?).await?,
                root_of(io, text(args, "b")?).await?,
            );
            let mut added = Vec::new();
            let mut removed = Vec::new();
            let mut modified = Vec::new();
            let mut sizes = Vec::new();
            for (key, change) in history::changes(io, keyset::shape(), a, b).await? {
                sizes.push(Value::Array(vec![
                    Value::Str(key.clone()),
                    stored_size(change.old.as_ref()),
                    stored_size(change.new.as_ref()),
                ]));
                match (change.old, change.new) {
                    (None, _) => added.push(key),
                    (_, None) => removed.push(key),
                    _ => modified.push(key),
                }
            }
            Value::Object(vec![
                ("added".into(), strings(added)),
                ("removed".into(), strings(removed)),
                ("modified".into(), strings(modified)),
                ("sizes".into(), Value::Array(sizes)),
            ])
        }
        "merge_base" => {
            let (a, b) = (text(args, "a")?, text(args, "b")?);
            if flag(args, "check")? {
                for commit in [a, b] {
                    if io.get_one(&commit_root(commit)).await?.is_none() {
                        return Err(Error::UnknownCommit {
                            commit: commit.to_string(),
                        });
                    }
                }
            }
            let mut known = HashMap::new();
            let base = history::merge_base(io, a, b, &restores(args)?, &mut known).await?;
            let mut generations: Vec<(String, u64)> = known.into_iter().collect();
            generations.sort();
            Value::Object(vec![
                ("base".into(), opt_str(base)),
                (
                    "generations".into(),
                    Value::Array(
                        generations
                            .into_iter()
                            .map(|(c, g)| Value::Array(vec![Value::Str(c), Value::Int(g as i64)]))
                            .collect(),
                    ),
                ),
            ])
        }
        "reset_branch" => {
            Value::Bool(refs::reset_branch(io, text(args, "name")?, text(args, "target")?).await?)
        }
        "wt_lookup"
        | "wt_contains"
        | "wt_keys"
        | "wt_keys_with_prefix"
        | "wt_move"
        | "wt_checkout" => {
            let tree = io
                .tree()
                .ok_or_else(|| Error::Invalid(format!("{name} needs a worktree")))?;
            let shape = keyset::shape();
            match name {
                "wt_lookup" => {
                    let keys = match arg(args, "keys")? {
                        Value::Array(keys) => keys
                            .iter()
                            .map(|k| {
                                k.as_str()
                                    .map(String::from)
                                    .ok_or_else(|| Error::Invalid("a key isn't a string".into()))
                            })
                            .collect::<Result<Vec<_>, _>>()?,
                        _ => return Err(Error::Invalid("\"keys\" isn't a list".into())),
                    };
                    let found = worktree::lookup(io, shape, &tree, keys).await?;
                    Value::Array(
                        found
                            .into_iter()
                            .map(|(k, e)| {
                                let chunks = strings(e.chunks.clone());
                                Value::Array(vec![
                                    Value::Str(k),
                                    Value::Array(vec![Value::Str(e.blob), e.size, chunks]),
                                ])
                            })
                            .collect(),
                    )
                }
                "wt_contains" => {
                    Value::Bool(worktree::contains(io, shape, &tree, text(args, "key")?).await?)
                }
                "wt_keys" => strings(worktree::keys(io, shape, &tree).await?),
                "wt_keys_with_prefix" => strings(
                    worktree::keys_with_prefix(io, shape, &tree, texts(args, "prefixes")?).await?,
                ),
                "wt_checkout" => {
                    let found = worktree::checkout(io, shape, &tree, text(args, "commit")?).await?;
                    Value::Object(vec![
                        ("root".into(), found.root.map_or(Value::Null, Value::Str)),
                        (
                            "generation".into(),
                            found
                                .generation
                                .map_or(Value::Null, |g| Value::Int(g as i64)),
                        ),
                    ])
                }
                _ => {
                    let root = text(args, "root")?.to_string();
                    worktree::move_to(io, shape, &tree, root).await?;
                    Value::Null
                }
            }
        }
        "latest_head" => opt_str(
            head::latest_head(
                io,
                text(args, "branch")?,
                text(args, "base")?,
                flag(args, "recover")?,
                vec![],
                notes,
            )
            .await?
            .head,
        ),
        "ancestry_delta" => Value::Array(
            ancestry::delta(io, text(args, "want")?, &texts(args, "have")?)
                .await?
                .into_iter()
                .map(|(commit, parents)| Value::Array(vec![Value::Str(commit), strings(parents)]))
                .collect(),
        ),
        "is_ancestor" => Value::Bool(
            ancestry::is_ancestor(io, text(args, "ancestor")?, text(args, "from")?).await?,
        ),
        "ancestors_above" => {
            let floor = number(args, "floor")?.unwrap_or(0);
            let mut found: Vec<String> = ancestry::above(io, &texts(args, "have")?, floor)
                .await?
                .into_iter()
                .collect();
            found.sort();
            strings(found)
        }
        "sync_head" => {
            opt_str(synced::sync_head_of(io, text(args, "branch")?, owner(args, "remote")?).await?)
        }
        "claim_sync_head" => opt_str(
            synced::claim_sync_head(io, text(args, "branch")?, owner(args, "remote")?).await?,
        ),
        "set_sync_head" => {
            let (branch, commit) = (text(args, "branch")?, text(args, "commit")?);
            synced::set_sync_head(io, branch, commit, owner(args, "remote")?).await?;
            Value::Null
        }
        "clear_sync_head" => {
            synced::clear_sync_head(io, text(args, "branch")?, owner(args, "remote")?).await?;
            Value::Null
        }
        "mark_syncing" => {
            synced::mark_syncing(io, text(args, "branch")?).await?;
            Value::Null
        }
        "has_sync_head" => Value::Bool(synced::has_sync_head(io, text(args, "branch")?).await?),
        "delete_branch_unless_synced" => {
            Value::Bool(synced::delete_branch_unless_synced(io, text(args, "name")?).await?)
        }
        "publish_head" => {
            let expected = opt_text(args, "expected")?;
            Value::Bool(
                synced::publish_head(
                    io,
                    text(args, "branch")?,
                    expected,
                    text(args, "head")?,
                    &texts(args, "in_flight")?,
                )
                .await?,
            )
        }
        "pull_plan" => {
            let remote_head = opt_text(args, "remote_head")?;
            let branch = text(args, "branch")?;
            let (local, plan) =
                synced::pull_plan(io, branch, owner(args, "remote")?, remote_head).await?;
            let (status, have) = match plan {
                PullPlan::Done(status) => (Value::Str(status.into()), vec![]),
                PullPlan::Fetch { have } => (Value::Null, have),
            };
            Value::Object(vec![
                ("local_head".into(), opt_str(local)),
                ("status".into(), status),
                ("have".into(), strings(have)),
            ])
        }
        "pull_finish" => {
            let (status, local) = synced::pull_finish(
                io,
                text(args, "branch")?,
                owner(args, "remote")?,
                text(args, "remote_head")?,
                opt_text(args, "local_head")?,
                &texts(args, "in_flight")?,
            )
            .await?;
            Value::Object(vec![
                ("status".into(), Value::Str(status.into())),
                ("local_head".into(), opt_str(local)),
            ])
        }
        "push_start" => {
            let (local, synced) =
                synced::push_start(io, text(args, "branch")?, owner(args, "remote")?).await?;
            Value::Object(vec![
                ("local_head".into(), Value::Str(local)),
                ("sync_head".into(), opt_str(synced)),
            ])
        }
        "push_plan" => {
            let plan = synced::push_plan(
                io,
                text(args, "branch")?,
                owner(args, "remote")?,
                text(args, "local_head")?,
                opt_text(args, "sync_head")?,
                opt_text(args, "remote_head")?,
            )
            .await?;
            let (status, expected, have) = match plan {
                PushPlan::Done(status) => (Value::Str(status.into()), None, vec![]),
                PushPlan::Send { expected, have } => (Value::Null, expected, have),
            };
            Value::Object(vec![
                ("status".into(), status),
                ("expected".into(), opt_str(expected)),
                ("have".into(), strings(have)),
            ])
        }
        "wire_walk" => {
            wire::walk(io, text(args, "want")?, &texts(args, "have")?).await?;
            Value::Null
        }
        "wire_replay" => {
            let replayed = wire::replay(io, wire_commit(args)?).await?;
            Value::Str(
                match replayed {
                    wire::Replayed::Applied => "applied",
                    wire::Replayed::Present => "present",
                }
                .into(),
            )
        }
        "check_version" => {
            version::check(io, flag(args, "stamp")?).await?;
            Value::Null
        }
        "gc" | "expire" => {
            // Before the lease, not after: a store this code must not
            // touch comes out of the call untouched, where taking the
            // lease and then failing would leave a record behind.
            version::check(io, false).await?;
            let sweep = Gc {
                min_age: seconds(args, "min_age")?,
                deep: name == "gc" && flag(args, "deep")?,
                expire: if name == "gc" {
                    None
                } else {
                    Some(Expire {
                        older_than: seconds(args, "older_than")?,
                        keep: texts(args, "keep")?,
                        restores: restores(args)?,
                    })
                },
                wait: flag(args, "wait")?,
                lease_ttl: seconds(args, "lease_ttl")?,
                piece_keys: match args.get("piece_keys") {
                    None => None,
                    Some(_) => number(args, "piece_keys")?.map(|n| n.max(1) as usize),
                },
            };
            let swept = gc::gc(io, keyset::shape(), &sweep, notes).await?;
            Value::Int(if name == "gc" {
                swept.removed
            } else {
                swept.expired
            } as i64)
        }
        _ => unreachable!("checked against NAMES"),
    })
}
