//! cluster-ctl: the operator's tool. It talks to the coordinator.
//!
//! It exits with status 0 once what it was asked to do has been done, and
//! with 1 (and a sentence on stderr) otherwise, so scripts can rely on it.
//! mrc-check, for example, runs `cluster-ctl ... add-node <addr>` and waits
//! for it to exit 0 before it counts the change as finished.

use clap::{Parser, Subcommand};
use micro_redis_cluster::client::Client;
use micro_redis_cluster::frame::Frame;
use micro_redis_cluster::internal::Internal;
use micro_redis_cluster::status::Status;
use std::process::ExitCode;
use std::time::{Duration, Instant};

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
    /// the progress of any membership change underway.
    Status,
    /// Add a running, empty storage node to the cluster. Returns once every
    /// key is where it now belongs.
    AddNode {
        /// The node's address (host:port), exactly as it was started with.
        addr: String,
    },
    /// Move every key off a storage node and take it out of the cluster.
    /// Returns once the node serves nothing, so it can be shut down.
    RemoveNode {
        /// The node's address (host:port), as the cluster knows it.
        addr: String,
    },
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
    let not_answering =
        |e| format!("no answer from {coordinator}: {e} (is that really the coordinator?)");

    match args.action {
        Action::Status => {
            // The coordinator asks every node, giving each a few seconds.
            let reply = client
                .call_within(Duration::from_secs(10), Internal::Status.to_words())
                .await
                .map_err(not_answering)?;
            println!("{}", Status::from_frame(&reply)?);
        }
        Action::AddNode { addr } => {
            let (moved, took) = change(&mut client, Internal::AddNode(addr.clone())).await?;
            println!("added {addr}: {moved} keys moved to it in {took:.1?}");
        }
        Action::RemoveNode { addr } => {
            let (moved, took) = change(&mut client, Internal::RemoveNode(addr.clone())).await?;
            println!(
                "removed {addr}: {moved} keys moved off it in {took:.1?}; it can be shut down now"
            );
        }
    }
    Ok(())
}

/// Asks the coordinator for a membership change and waits for it to finish.
/// There is no time limit: moving keys takes as long as there are keys to
/// move (`cluster-ctl status`, from another terminal, shows how far it is).
/// Returns how many keys moved, and how long it took.
async fn change(client: &mut Client, command: Internal) -> Result<(i64, Duration), String> {
    let started = Instant::now();
    let reply = client
        .call(command.to_words())
        .await
        .map_err(|e| format!("lost the coordinator while waiting: {e}"))?;
    match reply {
        Frame::Integer(moved) => Ok((moved, started.elapsed())),
        Frame::Error(message) => Err(message),
        other => Err(format!("unexpected reply {other:?}")),
    }
}
