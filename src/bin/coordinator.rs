//! The coordinator: keeps the authoritative view of the cluster (its epoch
//! and ring) and hands it to routers.

use clap::Parser;
use micro_redis_cluster::coordinator::{self, Coordinator};
use micro_redis_cluster::{net, ring::Ring, view::View};
use std::process::ExitCode;
use tokio::net::TcpListener;

/// The Micro-Redis cluster coordinator.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// Address to listen on for routers and cluster-ctl (host:port).
    #[arg(long, default_value = "127.0.0.1:7000")]
    addr: String,

    /// A storage node in the cluster at the start, by the address it was
    /// started with (host:port). Repeat for each node.
    #[arg(long = "node")]
    nodes: Vec<String>,

    /// How many virtual nodes each storage node gets on the ring.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..))]
    vnodes: u32,
}

#[tokio::main]
async fn main() -> ExitCode {
    // Report startup failures as a plain sentence, not Rust's debug output.
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("coordinator: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> std::io::Result<()> {
    net::raise_open_file_limit();

    // Bind first, so a port that's already taken is reported straight away.
    // Routers that connect meanwhile simply wait until we start answering.
    let listener = TcpListener::bind(&args.addr).await?;
    let view = View {
        epoch: 1,
        ring: Ring::new(&args.nodes, args.vnodes),
    };
    let coordinator = Coordinator::start(view).await?;
    println!(
        "coordinator listening on {} (epoch 1, {} storage nodes, {} vnodes each)",
        args.addr,
        args.nodes.len(),
        args.vnodes
    );

    coordinator::run(listener, coordinator).await;
    Ok(())
}
