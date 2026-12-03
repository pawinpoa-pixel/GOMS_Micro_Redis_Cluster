//! Experiment: when a storage node is added or removed, what fraction of the
//! keys has to move? The ideal is about 1/N: the newcomer's fair share when
//! adding, the leaver's keys when removing. The naive alternative, `hash
//! mod N`, is shown alongside.
//!
//! It uses the cluster's own `Ring` at its default of 100 virtual nodes per
//! storage node, a million keys named like real ones, and 20 sets of node
//! addresses per row (the ring depends on them), reporting the average. It
//! also checks the property that makes consistent hashing worth having:
//! every key that moves goes to the new node (adding), or comes from the
//! removed one (removing).
//!
//! Last, it predicts exactly how many keys the live cluster started by
//! `scripts/start-cluster.sh` will move, for the 200,000 keys
//! `known:0`..`known:199999`, so that can be checked against what
//! `cluster-ctl` reports.
//!
//! ```text
//! cargo run --release --example movement > docs/experiments/movement.csv
//! ```

use micro_redis_cluster::ring::{Ring, key_position};

const KEYS: usize = 1_000_000;
const VNODES: u32 = 100;
const TRIALS: usize = 20;

fn addresses(nodes: usize, trial: usize) -> Vec<String> {
    (0..nodes)
        .map(|i| format!("127.0.0.1:{}", 7401 + 100 * trial + i))
        .collect()
}

/// The fraction of `positions` whose owner differs between `before` and
/// `after`, and how many of those break the rule that only keys to `added`
/// or from `removed` may move.
fn moved(
    before: &Ring,
    after: &Ring,
    positions: &[u64],
    added: Option<&str>,
    removed: Option<&str>,
) -> (f64, usize) {
    let (mut moved, mut stray) = (0, 0);
    for &position in positions {
        let (from, to) = (before.owner_at(position), after.owner_at(position));
        if from != to {
            moved += 1;
            if added.is_some_and(|a| to != Some(a)) || removed.is_some_and(|r| from != Some(r)) {
                stray += 1;
            }
        }
    }
    (moved as f64 / positions.len() as f64, stray)
}

/// The fraction that moves under `hash mod nodes`, going from `before` nodes
/// to `after` nodes. (Which node leaves doesn't change the answer much: the
/// remaining nodes are renumbered either way.)
fn moved_mod(positions: &[u64], before: u64, after: u64) -> f64 {
    let moved = positions
        .iter()
        .filter(|&&p| p % before != p % after)
        .count();
    moved as f64 / positions.len() as f64
}

fn main() {
    let positions: Vec<u64> = (0..KEYS)
        .map(|i| key_position(format!("key:{i}").as_bytes()))
        .collect();

    println!("change,nodes_before,ring,ideal,mod_n");
    eprintln!(
        "{KEYS} keys, {VNODES} virtual nodes, {TRIALS} sets of addresses per row\n\
         change        nodes   ring     ideal    hash mod N"
    );
    let mut strays = 0;
    for nodes in 2..=10usize {
        let mut adding = 0.0;
        let mut removing = 0.0;
        for trial in 0..TRIALS {
            let names = addresses(nodes + 1, trial);
            let (newcomer, old) = names.split_last().unwrap();
            let ring = Ring::new(old, VNODES);
            let (fraction, stray) = moved(
                &ring,
                &ring.with_node(newcomer),
                &positions,
                Some(newcomer),
                None,
            );
            adding += fraction;
            strays += stray;

            let leaver = &old[trial % nodes];
            let (fraction, stray) = moved(
                &ring,
                &ring.without_node(leaver),
                &positions,
                None,
                Some(leaver),
            );
            removing += fraction;
            strays += stray;
        }
        let (adding, removing) = (adding / TRIALS as f64, removing / TRIALS as f64);
        let n = nodes as u64;
        let rows = [
            (
                "add",
                adding,
                1.0 / (n + 1) as f64,
                moved_mod(&positions, n, n + 1),
            ),
            (
                "remove",
                removing,
                1.0 / n as f64,
                moved_mod(&positions, n, n - 1),
            ),
        ];
        for (change, ring, ideal, naive) in rows {
            println!("{change},{nodes},{ring:.4},{ideal:.4},{naive:.4}");
            eprintln!(
                "{change:<12}  {nodes:>3}   {:>5.1}%   {:>5.1}%    {:>5.1}%",
                ring * 100.0,
                ideal * 100.0,
                naive * 100.0
            );
        }
    }
    eprintln!("keys that moved anywhere but to the new node / from the removed one: {strays}");

    // The live cluster: start-cluster.sh's three nodes, then start-node.sh's
    // first node added, then 7401 removed.
    let known: Vec<u64> = (0..200_000)
        .map(|i| key_position(format!("known:{i}").as_bytes()))
        .collect();
    let start = Ring::new(
        ["127.0.0.1:7401", "127.0.0.1:7402", "127.0.0.1:7403"],
        VNODES,
    );
    let added = start.with_node("127.0.0.1:7411");
    let removed = added.without_node("127.0.0.1:7401");
    let count = |a: &Ring, b: &Ring| {
        known
            .iter()
            .filter(|&&p| a.owner_at(p) != b.owner_at(p))
            .count()
    };
    eprintln!(
        "live cluster prediction (known:0..199999): add-node 127.0.0.1:7411 moves {} keys, \
         then remove-node 127.0.0.1:7401 moves {} keys",
        count(&start, &added),
        count(&added, &removed)
    );
}
