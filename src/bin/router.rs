//! A router: clients connect here, and it forwards each command to the
//! storage node that owns the command's key.

use clap::Parser;
use micro_redis_cluster::{net, ring::Ring, router};
use tokio::net::TcpListener;

/// A Micro-Redis cluster router.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// Address to listen on for clients (host:port).
    #[arg(long, default_value = "127.0.0.1:6379")]
    addr: String,

    /// A storage node's address (host:port). Repeat for each node.
    #[arg(long = "node", required = true)]
    nodes: Vec<String>,

    /// How many virtual nodes each storage node gets on the ring.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..))]
    vnodes: u32,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let ring = Ring::new(&args.nodes, args.vnodes);
    net::raise_open_file_limit();

    let listener = TcpListener::bind(&args.addr).await?;
    println!("router listening on {}", args.addr);

    router::run(listener, ring).await;
    Ok(())
}
