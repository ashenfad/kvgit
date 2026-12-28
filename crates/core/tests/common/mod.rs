//! A store in memory that performs what operations ask of it, shared by
//! the tests that act as writers beside a sweep.
#![allow(dead_code)]

use kvgit_core::error::Error;
use kvgit_core::json::{Value, dumps, loads};
use kvgit_core::keyset::{Entry, shape};
use kvgit_core::layout::{
    ADDED_PREFIX, EMPTY_HASH, GC_LEASE_KEY, ROOT_COMMIT, STORAGE_VERSION_KEY, blob_key,
    branch_head, commit_root, commit_time, parent_commit,
};
use kvgit_core::machine::{Cas, Machine, Reply, Request, Step, Write};
use kvgit_core::merge::Rules;
use kvgit_core::ops::{self, Op, Out};
use kvgit_core::write::{CommitArgs, OnConflict, OnMoved, commit};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub const T0: f64 = 1_700_000_000.5;

#[derive(Clone)]
pub struct Store {
    pub data: BTreeMap<String, Vec<u8>>,
    pub clock: f64,
    /// Every value any writer holds, by blob key.
    pub held: HashMap<String, Vec<u8>>,
    /// Lease owners handed out, each one new.
    pub owners: u32,
}

impl Store {
    /// A store with `main` at the root commit.
    pub fn new() -> Store {
        let mut data = BTreeMap::new();
        let mut put = |k: String, v: &Value| data.insert(k, dumps(v, false).into_bytes());
        put(STORAGE_VERSION_KEY.into(), &Value::Int(4));
        put(commit_root(ROOT_COMMIT), &Value::Str(EMPTY_HASH.clone()));
        put(parent_commit(ROOT_COMMIT), &Value::Array(vec![]));
        put(commit_time(ROOT_COMMIT), &Value::Float(T0));
        put(branch_head("main"), &Value::Str(ROOT_COMMIT.into()));
        Store {
            data,
            clock: T0,
            held: HashMap::new(),
            owners: 0,
        }
    }

    pub fn perform(&mut self, request: Request) -> Reply {
        match request {
            Request::Get(keys) => Reply::Values(
                keys.into_iter()
                    .filter_map(|k| self.data.get(&k).map(|v| (k, v.clone())))
                    .collect(),
            ),
            Request::Items(prefix) => Reply::Values(
                self.data
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            ),
            Request::Scan(prefix) => Reply::Keys(
                self.data
                    .keys()
                    .filter(|k| k.starts_with(&prefix))
                    .cloned()
                    .collect(),
            ),
            Request::Cas(Cas {
                expect,
                writes,
                removes,
            }) => {
                if expect.iter().any(|(k, v)| self.data.get(k) != v.as_ref()) {
                    return Reply::Landed(false);
                }
                for (key, write) in writes {
                    let bytes = match write {
                        Write::Bytes(bytes) => bytes,
                        Write::Held => self.held[&key].clone(),
                    };
                    self.data.insert(key, bytes);
                }
                for key in removes {
                    self.data.remove(&key);
                }
                Reply::Landed(true)
            }
            Request::Wait(seconds) => {
                self.clock += seconds;
                Reply::Waited
            }
            Request::Owner => {
                self.owners += 1;
                Reply::Owner(format!("sweep-{}", self.owners))
            }
            Request::Now => Reply::Now(self.clock),
            Request::Recover(_) => Reply::Recovered(None),
            Request::Emit(_) => Reply::Next,
            Request::Check(_) => Reply::Refused(vec![]),
            Request::Merge(_) => panic!("no merges here"),
        }
    }

    pub fn head(&self, branch: &str) -> String {
        loads(&self.data[&branch_head(branch)])
            .unwrap()
            .as_str()
            .unwrap()
            .into()
    }

    /// Point `branch` at `commit`, as a reset that landed would.
    pub fn set_head(&mut self, branch: &str, commit: &str) {
        self.data.insert(
            branch_head(branch),
            dumps(&Value::Str(commit.into()), false).into_bytes(),
        );
    }

    /// Commit `sets` on `main` from its head; the new head.
    pub fn commit(&mut self, sets: &[(&str, &str)]) -> String {
        let head = self.head("main");
        self.change(&head, sets, &[])
    }

    /// Commit `sets` and `removals` on `main` as a worktree at `base`
    /// would: a merge with the head, if the head has moved on.
    pub fn change(&mut self, base: &str, sets: &[(&str, &str)], removals: &[&str]) -> String {
        let current = self.head("main");
        let args = self.change_args("main", base, &current, sets, removals);
        self.commit_with(args).unwrap()
    }

    /// Commit `sets` on `branch` as a worktree last at `at` would.
    pub fn commit_from(
        &mut self,
        branch: &str,
        at: &str,
        sets: &[(&str, &str)],
    ) -> Result<String, Error> {
        let args = self.change_args(branch, at, at, sets, &[]);
        self.commit_with(args)
    }

    /// The arguments of a commit, whose values this store then holds.
    pub fn change_args(
        &mut self,
        branch: &str,
        base: &str,
        current: &str,
        sets: &[(&str, &str)],
        removals: &[&str],
    ) -> CommitArgs {
        let updates = sets
            .iter()
            .map(|(k, v)| {
                let blob = blob_key(v.as_bytes());
                self.held.insert(blob.clone(), v.as_bytes().to_vec());
                (k.to_string(), Entry::new(blob, v.len() as u64, vec![]))
            })
            .collect();
        CommitArgs {
            branch: branch.into(),
            base: base.into(),
            current: current.into(),
            shape: shape(),
            updates,
            removals: removals.iter().map(|k| k.to_string()).collect(),
            chunks: vec![],
            info: None,
            on_moved: OnMoved::Merge,
            on_conflict: OnConflict::Raise,
            rules: Rules::default(),
            recover: false,
            stamped: true,
            roots: vec![],
            generations: vec![],
        }
    }

    fn commit_with(&mut self, args: CommitArgs) -> Result<String, Error> {
        let mut machine = Machine::new(move |io| commit(io, args));
        let mut step = machine.resume_at(self.clock, None);
        loop {
            match step {
                Step::Done(done) => return done.result.map(|c| c.commit.unwrap()),
                Step::Request(r) => {
                    let reply = self.perform(r);
                    step = machine.resume_at(self.clock, Some(reply));
                }
            }
        }
    }

    /// Every key of `commit`'s tree and its value, failing on a node or
    /// blob the store lacks (a missing node would read as empty).
    pub fn read_all(&self, commit: &str) -> BTreeMap<String, String> {
        let root = loads(&self.data[&commit_root(commit)])
            .unwrap()
            .as_str()
            .unwrap()
            .to_string();
        let data = &self.data;
        let missing = RefCell::new(Vec::new());
        let (items, _) =
            Machine::new(|io| kvgit_core::tree::walk_many(io, shape(), vec![root], |_| false))
                .run(|keys| {
                    keys.iter()
                        .filter_map(|k| match data.get(k) {
                            Some(v) => Some((k.clone(), v.clone())),
                            None => {
                                missing.borrow_mut().push(k.clone());
                                None
                            }
                        })
                        .collect()
                })
                .unwrap();
        assert!(
            missing.borrow().is_empty(),
            "{commit}'s tree lacks {:?}",
            missing.borrow()
        );
        items
            .into_iter()
            .map(|(k, raw)| {
                let blob = Entry::decode(&raw).unwrap().blob;
                let value = data
                    .get(&blob)
                    .unwrap_or_else(|| panic!("the value of {k} is missing"));
                (k, String::from_utf8(value.clone()).unwrap())
            })
            .collect()
    }

    /// Run `op`, calling `before` with each request before performing
    /// it, so a test can act as a writer at that point.
    pub fn run(
        &mut self,
        mut op: Op,
        mut before: impl FnMut(&mut Store, &Request),
    ) -> Result<Value, Error> {
        let mut step = op.resume_at(self.clock, None);
        loop {
            match step {
                Step::Done(done) => {
                    return done.result.map(|out| match out {
                        Out::Value(v) => v,
                        Out::Committed(_) => panic!("committed"),
                    });
                }
                Step::Request(r) => {
                    before(self, &r);
                    let reply = self.perform(r);
                    step = op.resume_at(self.clock, Some(reply));
                }
            }
        }
    }

    /// Run the operation `name` on `args`.
    pub fn call(&mut self, name: &str, args: Vec<(&str, Value)>) -> Result<Value, Error> {
        self.run(op(name, args), |_, _| {})
    }

    /// Take every added list out of the store, as if older kvgit had
    /// written its commits; the lists taken.
    pub fn drop_lists(&mut self) -> BTreeMap<String, Vec<u8>> {
        let lists = self.lists();
        for key in lists.keys() {
            self.data.remove(key);
        }
        lists
    }

    pub fn lists(&self) -> BTreeMap<String, Vec<u8>> {
        self.data
            .iter()
            .filter(|(k, _)| k.starts_with(ADDED_PREFIX))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn parents(&self, commit: &str) -> Vec<String> {
        let Value::Array(parents) = loads(&self.data[&parent_commit(commit)]).unwrap() else {
            panic!("parents")
        };
        parents
            .into_iter()
            .map(|p| p.as_str().unwrap().to_string())
            .collect()
    }

    /// `commit`'s first parent, if it has one and its record is there: a
    /// sweep can take an orphan and leave a younger one made on it.
    pub fn parent(&self, commit: &str) -> Option<String> {
        self.data.get(&parent_commit(commit))?;
        self.parents(commit).into_iter().next()
    }

    /// The nodes and blobs of `commit`'s tree.
    pub fn contents(&self, commit: &str) -> (BTreeSet<String>, BTreeSet<String>) {
        let root = loads(&self.data[&commit_root(commit)])
            .unwrap()
            .as_str()
            .unwrap()
            .to_string();
        let data = &self.data;
        let (items, nodes) =
            Machine::new(|io| kvgit_core::tree::walk_many(io, shape(), vec![root], |_| false))
                .run(|keys| {
                    keys.iter()
                        .filter_map(|k| data.get(k).map(|v| (k.clone(), v.clone())))
                        .collect()
                })
                .unwrap();
        let blobs = items
            .into_iter()
            .map(|(_, raw)| Entry::decode(&raw).unwrap().blob)
            .collect();
        (nodes.into_iter().collect(), blobs)
    }

    /// The store's keys, the lease aside.
    pub fn keys(&self) -> BTreeSet<String> {
        self.data
            .keys()
            .filter(|k| k.as_str() != GC_LEASE_KEY)
            .cloned()
            .collect()
    }
}

/// The operation `name` on `args`.
pub fn op(name: &str, args: Vec<(&str, Value)>) -> Op {
    let args = args.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    ops::call(name, Value::Object(args)).unwrap()
}
