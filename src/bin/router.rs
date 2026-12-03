//! A router: clients connect here, and it forwards each command to the
//! storage node that owns the command's key.

use clap::Parser;
use micro_redis_cluster::{net, router, view};
use std::process::ExitCode;
use std::time::Duration;
use tokio::net::TcpListener;

/// A Micro-Redis cluster router.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// Address to listen on for clients (host:port).
    #[arg(long, default_value = "127.0.0.1:6379")]
    addr: String,

    /// The coordinator's address (host:port). The router gets the ring from it.
    #[arg(long, default_value = "127.0.0.1:7400")]
    coordinator: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    // Report startup failures as a plain sentence, not Rust's debug output.
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("router: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> std::io::Result<()> {
    net::raise_open_file_limit();

    let listener = TcpListener::bind(&args.addr).await?;
    // The coordinator may still be starting, so keep asking for a while.
    let view = net::patiently(Duration::from_secs(10), || view::fetch(&args.coordinator))
        .await
        .map_err(|e| {
            let coordinator = &args.coordinator;
            std::io::Error::new(
                e.kind(),
                format!("cannot reach the coordinator at {coordinator}: {e}"),
            )
        })?;
    println!(
        "router listening on {} (epoch {}, {} storage nodes)",
        args.addr,
        view.epoch,
        view.ring.nodes().count()
    );

    // Tell the coordinator we exist, so `cluster-ctl watch` can show us.
    // Routing doesn't depend on it, so a failure is only a warning.
    if let Err(e) = router::announce(&args.coordinator, &args.addr).await {
        eprintln!("could not announce this router to the coordinator: {e}");
    }

    router::run(listener, router::Routes::new(view, args.coordinator)).await;
    Ok(())
}
