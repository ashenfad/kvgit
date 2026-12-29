//! Commits that put an earlier state back.
//!
//! A reset moves a branch back and leaves what came after behind. A
//! caller that wants to keep that history writes the earlier commit's
//! state as a new commit instead, and the store goes on counting
//! whatever was merged in between as merged. A caller that says
//! how its info marks such a commit can have history read as git reads
//! it after a reset: the commit counts as made on the one it restored
//! and on nothing else, so what it stepped off isn't behind it.
//!
//! This is a way to read history, not a record of it: no commit, hash or
//! generation differs for it. A restored commit should be one of the
//! restoring commit's ancestors, so whatever keeps the one keeps the
//! other. One that isn't is read the same way, but a sweep goes by
//! history as stored, and takes it once nothing else reaches it.

use crate::error::Error;
use crate::history::load_records;
use crate::json::Value;
use crate::layout::{info_key, parent_commit};
use crate::machine::Io;
use crate::store::safe_loads;
use std::collections::HashMap;

/// How a caller's info marks a commit that restored another.
#[derive(Clone, Debug, PartialEq)]
pub struct Restore {
    /// The field that names the commit restored.
    pub to: String,
    /// Fields the info must hold, each with this value.
    pub has: Vec<(String, Value)>,
    /// Fields it must not hold.
    pub lacks: Vec<String>,
}

impl Restore {
    fn target<'v>(&self, info: &'v Value) -> Option<&'v str> {
        let marked = self
            .has
            .iter()
            .all(|(k, v)| info.get(k).is_some_and(|held| same(held, v)))
            && self.lacks.iter().all(|k| info.get(k).is_none());
        if marked {
            info.get(&self.to)?.as_str()
        } else {
            None
        }
    }
}

/// Whether two values are the same JSON, whatever order their objects'
/// keys were written in.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| b.get(k).is_some_and(|w| same(v, w)))
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(v, w)| same(v, w))
        }
        _ => a == b,
    }
}

/// Those of `commits` that restored another commit, and which. The
/// first of `restores` a commit's info fits decides. One naming a commit
/// the store lacks restored nothing that can be read.
pub async fn restored(
    io: &Io,
    commits: &[String],
    restores: &[Restore],
) -> Result<HashMap<String, String>, Error> {
    if restores.is_empty() || commits.is_empty() {
        return Ok(HashMap::new());
    }
    let infos = io
        .get(commits.iter().map(|c| info_key(c)).collect())
        .await?;
    let mut out: HashMap<String, String> = commits
        .iter()
        .filter_map(|c| {
            let info = safe_loads(infos.get(&info_key(c))?)?;
            let to = restores.iter().find_map(|r| r.target(&info))?;
            (to != c).then(|| (c.clone(), to.to_string()))
        })
        .collect();
    if !out.is_empty() {
        let held = io
            .get(out.values().map(|to| parent_commit(to)).collect())
            .await?;
        out.retain(|_, to| held.contains_key(&parent_commit(to)));
    }
    Ok(out)
}

/// The generation of each commit in `restored`'s values; `None` for one
/// that stores none.
pub async fn target_generations(
    io: &Io,
    restored: &HashMap<String, String>,
) -> Result<HashMap<String, Option<u64>>, Error> {
    if restored.is_empty() {
        return Ok(HashMap::new());
    }
    let targets: Vec<String> = restored.values().cloned().collect();
    let records = load_records(io, &targets).await?;
    Ok(records
        .into_iter()
        .map(|(c, r)| (c, r.generation()))
        .collect())
}
