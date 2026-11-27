mod cli;

use clap::Parser;
use micro_redis_cluster::server;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = cli::Args::parse();
    let address = format!("127.0.0.1:{}", args.port);

    let listener = TcpListener::bind(&address).await?;
    println!("listening on {address}");

    server::run(listener).await
}
