//! Experiment: how evenly are keys spread across storage nodes, as the
//! number of virtual nodes per storage node grows?
//!
//! It uses the cluster's own `Ring` (the same code the coordinator, routers
//! and nodes run) and a million keys named like real ones (`key:0`,
//! `key:1`, ...). How a ring falls depends on the nodes' addresses, which
//! are hashed to place their points, so each setting is tried with 20
//! different sets of addresses, and both the average and the worst case are
//! reported.
//!
//! The figure of merit is the fullest node's share divided by the average
//! share (1.0 is perfect; 2.0 means one node holds twice its fair share).
//!
//! ```text
//! cargo run --release --example balance > docs/experiments/balance.csv
//! ```
//!
//! The CSV goes to stdout; a readable table goes to stderr.

use micro_redis_cluster::ring::{Ring, key_position};
use std::collections::HashMap;

const KEYS: usize = 1_000_000;
const NODE_COUNTS: [usize; 3] = [3, 5, 10];
const VNODES: [u32; 4] = [1, 10, 100, 1000];
const TRIALS: usize = 20;

/// The storage nodes' addresses in trial `trial`: ports in a block of its own.
fn addresses(nodes: usize, trial: usize) -> Vec<String> {
    (0..nodes)
        .map(|i| format!("127.0.0.1:{}", 7401 + 100 * trial + i))
        .collect()
}

/// How many of `positions` each node of `ring` owns.
fn counts(ring: &Ring, nodes: &[String], positions: &[u64]) -> Vec<usize> {
    let index: HashMap<&str, usize> = nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.as_str(), i))
        .collect();
    let mut counts = vec![0; nodes.len()];
    for &position in positions {
        counts[index[ring.owner_at(position).unwrap()]] += 1;
    }
    counts
}

fn main() {
    let positions: Vec<u64> = (0..KEYS)
        .map(|i| key_position(format!("key:{i}").as_bytes()))
        .collect();

    println!(
        "nodes,vnodes,max_over_avg_mean,max_over_avg_worst,min_over_avg_mean,min_over_avg_worst,stddev_over_avg_mean"
    );
    eprintln!(
        "{KEYS} keys, {TRIALS} sets of addresses per row\n\
         nodes  vnodes   fullest/average      emptiest/average   stddev/average\n\
         \x20                mean    worst        mean    worst        mean"
    );
    for nodes in NODE_COUNTS {
        for vnodes in VNODES {
            let (mut max, mut min, mut spread) = (Vec::new(), Vec::new(), Vec::new());
            for trial in 0..TRIALS {
                let names = addresses(nodes, trial);
                let ring = Ring::new(&names, vnodes);
                let counts = counts(&ring, &names, &positions);
                let average = KEYS as f64 / nodes as f64;
                let variance = counts
                    .iter()
                    .map(|&c| (c as f64 - average).powi(2))
                    .sum::<f64>()
                    / nodes as f64;
                max.push(*counts.iter().max().unwrap() as f64 / average);
                min.push(*counts.iter().min().unwrap() as f64 / average);
                spread.push(variance.sqrt() / average);
            }
            let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len() as f64;
            let worst_max = max.iter().cloned().fold(f64::MIN, f64::max);
            let worst_min = min.iter().cloned().fold(f64::MAX, f64::min);
            println!(
                "{nodes},{vnodes},{:.4},{:.4},{:.4},{:.4},{:.4}",
                mean(&max),
                worst_max,
                mean(&min),
                worst_min,
                mean(&spread)
            );
            eprintln!(
                "{nodes:>5}  {vnodes:>6}   {:>6.2}  {:>6.2}      {:>6.2}  {:>6.2}      {:>6.3}",
                mean(&max),
                worst_max,
                mean(&min),
                worst_min,
                mean(&spread)
            );
        }
    }
}
