//! Experiment: what do p50 and p99 latencies look like, for keys that are
//! moving and keys that aren't, while a storage node is being added?
//!
//! Needs a running cluster and a fresh storage node that isn't part of it
//! yet (`docs/experiments/live.sh` sets both up). It
//!
//! 1. loads `lat:0`..`lat:N` through a router;
//! 2. works out from the coordinator's ring which of those keys will move to
//!    the new node, and which will stay where they are;
//! 3. runs closed-loop clients through the router (half on moving keys, half
//!    on staying keys; each one GET or SET at a time, half and half), timing
//!    every command;
//! 4. part way through, asks the coordinator to add the new node, as
//!    `cluster-ctl add-node` does, and notes when that starts and finishes.
//!
//! On stdout, a summary CSV: latency percentiles per phase (before, during,
//! after the change) and per class of key. With `--timeline FILE`, the same
//! in 10 ms slices, for the chart.
//!
//! ```text
//! cargo run --release --example latency -- --new-node 127.0.0.1:7411 > latency.csv
//! ```

use clap::Parser;
use micro_redis_cluster::client::Client;
use micro_redis_cluster::frame::Frame;
use micro_redis_cluster::internal::Internal;
use micro_redis_cluster::view;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[derive(Parser)]
struct Args {
    /// The router the clients talk to.
    #[arg(long, default_value = "127.0.0.1:6379")]
    router: String,
    #[arg(long, default_value = "127.0.0.1:7400")]
    coordinator: String,
    /// A started, empty storage node to add (from scripts/start-node.sh).
    #[arg(long)]
    new_node: String,
    /// How many keys to load before measuring.
    #[arg(long, default_value_t = 500_000)]
    keys: usize,
    /// Clients on moving keys; as many again run on staying keys.
    #[arg(long, default_value_t = 8)]
    clients: usize,
    /// Seconds of load before the change, and again after it.
    #[arg(long, default_value_t = 2.0)]
    settle: f64,
    /// Where to write the 10 ms timeline CSV.
    #[arg(long)]
    timeline: Option<String>,
}

const SLICE: Duration = Duration::from_millis(10);

/// One timed command: when it started (since the run began), and how long it took.
#[derive(Clone, Copy)]
struct Sample {
    at: Duration,
    took_us: u32,
}

fn key(i: usize) -> String {
    format!("lat:{i}")
}

/// A tiny pseudo-random generator (xorshift), so the example needs no crates.
struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

async fn load(router: &str, keys: usize) -> Result<(), String> {
    let workers = 64;
    let mut tasks = Vec::new();
    for w in 0..workers {
        let router = router.to_string();
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(&router).await.map_err(|e| e.to_string())?;
            for i in (w..keys).step_by(workers) {
                let reply = client
                    .call(["SET", &key(i), "0123456789abcdef"])
                    .await
                    .map_err(|e| e.to_string())?;
                if reply != Frame::Simple("OK".into()) {
                    return Err(format!("SET {} got {reply:?}", key(i)));
                }
            }
            Ok::<_, String>(())
        }));
    }
    for task in tasks {
        task.await.unwrap()?;
    }
    Ok(())
}

/// Runs commands on `keys` until `stop` is set, timing each one.
async fn work(
    router: String,
    keys: Arc<Vec<usize>>,
    seed: u64,
    start: Instant,
    stop: Arc<AtomicBool>,
) -> Result<Vec<Sample>, String> {
    let mut client = Client::connect(&router).await.map_err(|e| e.to_string())?;
    let mut rng = Rng(seed | 1);
    let mut samples = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        let name = key(keys[rng.below(keys.len())]);
        let begun = Instant::now();
        let reply = if rng.below(2) == 0 {
            client.call(["GET", &name]).await
        } else {
            client.call(["SET", &name, "0123456789abcdef"]).await
        }
        .map_err(|e| e.to_string())?;
        let took = begun.elapsed();
        match reply {
            Frame::Bulk(_) | Frame::Simple(_) => {}
            other => return Err(format!("{name} got {other:?}")),
        }
        samples.push(Sample {
            at: begun - start,
            took_us: took.as_micros().min(u32::MAX as u128) as u32,
        });
    }
    Ok(samples)
}

/// The `q` quantile (0..=1) of sorted latencies, in microseconds.
fn quantile(sorted: &[u32], q: f64) -> u32 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((q * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

fn sorted(samples: impl Iterator<Item = Sample>) -> Vec<u32> {
    let mut v: Vec<u32> = samples.map(|s| s.took_us).collect();
    v.sort_unstable();
    v
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let args = Args::parse();

    eprintln!("loading {} keys through {}...", args.keys, args.router);
    load(&args.router, args.keys).await?;

    let now = view::fetch(&args.coordinator)
        .await
        .map_err(|e| format!("cannot get the view from {}: {e}", args.coordinator))?;
    let after = now.ring.with_node(&args.new_node);
    let (moving, staying): (Vec<usize>, Vec<usize>) = (0..args.keys)
        .partition(|&i| after.owner(key(i).as_bytes()) == Some(args.new_node.as_str()));
    eprintln!(
        "{} of them will move to {}, {} will stay",
        moving.len(),
        args.new_node,
        staying.len()
    );

    let start = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();
    for (class, keys) in [("moving", moving), ("staying", staying)] {
        let keys = Arc::new(keys);
        for c in 0..args.clients {
            let task = work(
                args.router.clone(),
                keys.clone(),
                0x9e37_79b9_7f4a_7c15 ^ (c as u64 * 7919 + class.len() as u64),
                start,
                stop.clone(),
            );
            workers.push((class, tokio::spawn(task)));
        }
    }

    let settle = Duration::from_secs_f64(args.settle);
    tokio::time::sleep(settle).await;
    let change_began = start.elapsed();
    let mut coordinator = Client::connect(&args.coordinator)
        .await
        .map_err(|e| e.to_string())?;
    let reply = coordinator
        .call(Internal::AddNode(args.new_node.clone()).to_words())
        .await
        .map_err(|e| e.to_string())?;
    let change_ended = start.elapsed();
    let Frame::Integer(moved) = reply else {
        return Err(format!("add-node failed: {reply:?}"));
    };
    eprintln!(
        "added {}: {moved} keys moved in {:.1?}",
        args.new_node,
        change_ended - change_began
    );
    tokio::time::sleep(settle).await;
    stop.store(true, Ordering::Relaxed);

    let mut all: Vec<(&str, Sample)> = Vec::new();
    for (class, task) in workers {
        all.extend(task.await.unwrap()?.into_iter().map(|s| (class, s)));
    }
    let phase = |at: Duration| {
        if at < change_began {
            "before"
        } else if at < change_ended {
            "during"
        } else {
            "after"
        }
    };

    println!("phase,class,ops,p50_us,p99_us,p999_us,max_us");
    eprintln!("phase   class      ops       p50      p99     p99.9      max   (microseconds)");
    for p in ["before", "during", "after"] {
        for class in ["moving", "staying"] {
            let v = sorted(
                all.iter()
                    .filter(|(c, s)| *c == class && phase(s.at) == p)
                    .map(|(_, s)| *s),
            );
            let (p50, p99, p999) = (quantile(&v, 0.5), quantile(&v, 0.99), quantile(&v, 0.999));
            let max = v.last().copied().unwrap_or(0);
            println!("{p},{class},{},{p50},{p99},{p999},{max}", v.len());
            eprintln!(
                "{p:<7} {class:<8} {:>7} {p50:>9} {p99:>8} {p999:>9} {max:>8}",
                v.len()
            );
        }
    }
    eprintln!(
        "the change ran from {:.3}s to {:.3}s",
        change_began.as_secs_f64(),
        change_ended.as_secs_f64()
    );

    if let Some(path) = args.timeline {
        let end = all.iter().map(|(_, s)| s.at).max().unwrap_or_default();
        let slices = (end.as_micros() / SLICE.as_micros()) as usize + 1;
        let mut buckets = vec![[Vec::new(), Vec::new()]; slices];
        for (class, s) in &all {
            let slot = (s.at.as_micros() / SLICE.as_micros()) as usize;
            buckets[slot][usize::from(*class == "staying")].push(s.took_us);
        }
        let mut csv = String::from(
            "ms,phase,moving_ops,moving_p50_us,moving_p99_us,staying_ops,staying_p50_us,staying_p99_us\n",
        );
        for (slot, [moving, staying]) in buckets.iter_mut().enumerate() {
            moving.sort_unstable();
            staying.sort_unstable();
            let at = SLICE * slot as u32;
            // A slice is "during" if any of it overlaps the change.
            let p = if at + SLICE > change_began && at < change_ended {
                "during"
            } else {
                phase(at)
            };
            writeln!(
                csv,
                "{},{p},{},{},{},{},{},{}",
                at.as_millis(),
                moving.len(),
                quantile(moving, 0.5),
                quantile(moving, 0.99),
                staying.len(),
                quantile(staying, 0.5),
                quantile(staying, 0.99)
            )
            .unwrap();
        }
        std::fs::write(&path, csv).map_err(|e| format!("cannot write {path}: {e}"))?;
        eprintln!("wrote {path}");
    }
    Ok(())
}
