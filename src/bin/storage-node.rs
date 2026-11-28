//! A storage node: holds part of the cluster's data.

use clap::Parser;
use micro_redis_cluster::{net, server};
use tokio::net::TcpListener;

/// A Micro-Redis storage node.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// Address to listen on (host:port). This is also the node's name in the cluster.
    #[arg(long, default_value = "127.0.0.1:7001")]
    addr: String,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    net::raise_open_file_limit();

    let listener = TcpListener::bind(&args.addr).await?;
    println!("storage node listening on {}", args.addr);

    server::run(listener).await;
    Ok(())
}
