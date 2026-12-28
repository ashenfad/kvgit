//! A tree with a node the store lacks: what needs the node fails, what
//! doesn't is unaffected, and only a sweep's walks go on without it.

use kvgit_core::layout::EMPTY_HASH;
use kvgit_core::machine::Machine;
use kvgit_core::tree::{
    Shape, TreeError, beyond_many, diff, diff_whole, get_many, keys, update, walk, walk_many,
};
use std::collections::{BTreeMap, HashMap};

type Store = HashMap<String, Vec<u8>>;

fn shape() -> Shape {
    Shape {
        prefix: "t:".into(),
        bucket_max: 2,
        memo: None,
    }
}

fn run<T: 'static>(store: &Store, machine: Machine<T>) -> T {
    machine.run(|keys| {
        keys.iter()
            .filter_map(|k| store.get(k).map(|v| (k.clone(), v.clone())))
            .collect()
    })
}

fn put(store: &Store, root: &str, sets: &[(&str, &str)], gone: &[&str]) -> Result<Made, TreeError> {
    let sets = sets
        .iter()
        .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
        .collect();
    let gone = gone.iter().map(|k| k.to_string()).collect();
    let root = root.to_string();
    run(
        store,
        Machine::new(move |io| update(io, shape(), root, sets, gone, HashMap::new())),
    )
    .map(|u| (u.root, u.nodes))
}

type Made = (String, Vec<(String, Vec<u8>)>);

fn land(store: &mut Store, (root, nodes): Made) -> String {
    for (hash, raw) in nodes {
        store.insert(format!("t:{hash}"), raw);
    }
    root
}

/// A tree of forty keys, and a child of its root taken out of the store,
/// with a key that was under it and one that wasn't.
struct Holed {
    store: Store,
    root: String,
    hole: String,
    under: String,
    beside: String,
}

fn holed() -> Holed {
    let mut store = Store::new();
    let names: Vec<String> = (0..40).map(|i| format!("key/{i}")).collect();
    let sets: Vec<(&str, &str)> = names.iter().map(|k| (k.as_str(), "v")).collect();
    let made = put(&store, &EMPTY_HASH, &sets, &[]).unwrap();
    let root = land(&mut store, made);
    let text = String::from_utf8(store[&format!("t:{root}")].clone()).unwrap();
    let hole = text.split('"').find(|s| s.len() == 64).unwrap().to_string();
    let at = hole.clone();
    let (held, _) = run(
        &store,
        Machine::new(move |io| walk(io, shape(), at, |_| false)),
    )
    .unwrap();
    let held: BTreeMap<_, _> = held.into_iter().collect();
    let under = held.keys().next().unwrap().clone();
    let beside = names.iter().find(|k| !held.contains_key(*k)).unwrap();
    let beside = beside.clone();
    store.remove(&format!("t:{hole}"));
    Holed {
        store,
        root,
        hole,
        under,
        beside,
    }
}

#[test]
fn what_needs_the_node_fails_and_names_it() {
    let h = holed();
    let missing = TreeError::Missing {
        hash: h.hole.clone(),
    };
    let get = |key: &str| {
        let (root, key) = (h.root.clone(), key.to_string());
        run(
            &h.store,
            Machine::new(move |io| get_many(io, shape(), root, vec![key])),
        )
    };
    assert_eq!(get(&h.under), Err(missing.clone()));
    assert_eq!(get(&h.beside).unwrap().len(), 1);

    let root = h.root.clone();
    let listed = run(&h.store, Machine::new(move |io| keys(io, shape(), root)));
    assert_eq!(listed, Err(missing.clone()));
    let root = h.root.clone();
    let walked = run(
        &h.store,
        Machine::new(move |io| walk(io, shape(), root, |_| false)),
    );
    assert_eq!(walked, Err(missing.clone()));

    for (a, b) in [(&h.root, &*EMPTY_HASH), (&*EMPTY_HASH, &h.root)] {
        let (a, b) = (a.clone(), b.clone());
        let d = run(&h.store, Machine::new(move |io| diff(io, shape(), a, b)));
        assert_eq!(d, Err(missing.clone()));
    }

    assert_eq!(
        put(&h.store, &h.root, &[(&h.under, "w")], &[]),
        Err(missing.clone())
    );
    assert_eq!(put(&h.store, &h.root, &[], &[&h.under]), Err(missing));
}

#[test]
fn a_change_beside_the_node_leaves_it_alone() {
    let mut h = holed();
    let made = put(&h.store, &h.root, &[(&h.beside, "w")], &[]).unwrap();
    let to = land(&mut h.store, made);
    // The two share the missing node, so the diff never reaches it.
    let from = h.root.clone();
    let d = run(
        &h.store,
        Machine::new(move |io| diff(io, shape(), from, to)),
    )
    .unwrap();
    assert_eq!(d.modified.len(), 1);
    assert!(put(&h.store, &h.root, &[], &[&h.beside]).is_ok());
}

/// Whether a branch left with two children becomes one leaf depends on
/// what the missing one held, so the tree a removal makes isn't known.
#[test]
fn a_removal_that_could_collapse_the_branch_fails() {
    let mut store = Store::new();
    let sets: Vec<(String, String)> = (0..3).map(|i| (format!("k{i}"), "v".into())).collect();
    let sets: Vec<(&str, &str)> = sets.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let made = put(&store, &EMPTY_HASH, &sets, &[]).unwrap();
    let root = land(&mut store, made);
    let mut failed = 0;
    let nodes: Vec<String> = store
        .keys()
        .filter(|k| !k.ends_with(&root))
        .cloned()
        .collect();
    for node in nodes {
        let raw = store.remove(&node).unwrap();
        for (key, _) in &sets {
            // Either refused, or the tree there would be with the node.
            match put(&store, &root, &[], &[key]) {
                Err(TreeError::Missing { .. }) => failed += 1,
                Err(e) => panic!("{e}"),
                Ok(made) => {
                    let mut whole = store.clone();
                    whole.insert(node.clone(), raw.clone());
                    assert_eq!(made.0, put(&whole, &root, &[], &[key]).unwrap().0);
                }
            }
        }
        store.insert(node, raw);
    }
    assert!(failed > 0);
}

#[test]
fn a_sweeps_walks_go_on_without_it() {
    let h = holed();
    let root = h.root.clone();
    let (items, nodes) = run(
        &h.store,
        Machine::new(move |io| walk_many(io, shape(), vec![root], |_| false)),
    )
    .unwrap();
    assert!(!items.is_empty() && items.iter().all(|(k, _)| *k != h.under));
    assert!(!nodes.contains(&h.hole));
    let pair = (EMPTY_HASH.clone(), h.root.clone());
    let beyond = run(
        &h.store,
        Machine::new(move |io| beyond_many(io, shape(), vec![pair])),
    );
    assert_eq!(beyond, Ok(vec![None]));
    let (a, b) = (EMPTY_HASH.clone(), h.root.clone());
    let whole = run(
        &h.store,
        Machine::new(move |io| diff_whole(io, shape(), a, b)),
    );
    assert_eq!(whole, Ok(None));
}
