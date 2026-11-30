//! cluster-ctl: the operator's tool. It talks to the coordinator.

use clap::{Parser, Subcommand};
use micro_redis_cluster::client::Client;
use micro_redis_cluster::frame::Frame;
use micro_redis_cluster::internal::Internal;
use micro_redis_cluster::status::Status;
use std::process::ExitCode;
use std::time::Duration;

/// Controls a Micro-Redis cluster through its coordinator.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// The coordinator's address (host:port).
    #[arg(long, default_value = "127.0.0.1:7400")]
    coordinator: String,

    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand, Debug)]
enum Action {
    /// Show the epoch, each storage node with how many keys it holds, and
    /// any membership change underway.
    Status,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    // Exit with 1 and a plain sentence on any failure, so scripts can tell.
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("cluster-ctl: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<(), String> {
    let coordinator = &args.coordinator;
    let mut client = Client::connect(coordinator)
        .await
        .map_err(|e| format!("cannot reach the coordinator at {coordinator}: {e}"))?;

    match args.action {
        Action::Status => {
            // The coordinator asks every node, giving each a few seconds.
            let reply = client
                .call_within(Duration::from_secs(10), Internal::Status.to_words())
                .await
                .map_err(|e| {
                    format!("no status from {coordinator}: {e} (is that really the coordinator?)")
                })?;
            if let Frame::Error(message) = reply {
                return Err(message);
            }
            println!("{}", Status::from_frame(&reply)?);
        }
    }
    Ok(())
}
