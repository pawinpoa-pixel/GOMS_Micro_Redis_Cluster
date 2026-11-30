//! A storage node: holds part of the cluster's data, and serves only the
//! keys that its view of the ring says it owns.

use clap::Parser;
use micro_redis_cluster::db::Budget;
use micro_redis_cluster::node::{self, Node};
use micro_redis_cluster::{net, server};
use std::process::ExitCode;
use tokio::net::TcpListener;

/// A Micro-Redis storage node.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// Address to listen on (host:port). This is also the node's name in the cluster.
    #[arg(long, default_value = "127.0.0.1:7401")]
    addr: String,

    /// When handing keys to another node, send at most this many per batch.
    /// Smaller batches stall other commands for less time; bigger ones move
    /// keys faster.
    #[arg(long, default_value_t = node::BATCH.keys as u64, value_parser = clap::value_parser!(u64).range(1..))]
    batch_keys: u64,
}

#[tokio::main]
async fn main() -> ExitCode {
    // Report startup failures as a plain sentence, not Rust's debug output.
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("storage node: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> std::io::Result<()> {
    net::raise_open_file_limit();

    let listener = TcpListener::bind(&args.addr).await?;
    println!("storage node listening on {}", args.addr);

    // It owns no keys until the coordinator sends it a view.
    let batch = Budget {
        keys: args.batch_keys as usize,
        ..node::BATCH
    };
    server::run(listener, Node::with_batch(args.addr, batch)).await;
    Ok(())
}
