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
use micro_redis_cluster::watch::{self, Watcher};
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
    /// Turn this terminal into a live view of the cluster: storage nodes,
    /// routers, any change underway, and the latest events and commands.
    /// Ctrl-C to quit.
    Watch {
        /// How often to redraw, in milliseconds.
        #[arg(long, default_value_t = 250)]
        interval: u64,
        /// Draw the screen once and exit (also what happens when the output
        /// isn't a terminal).
        #[arg(long)]
        once: bool,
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
    if let Action::Watch { interval, once } = args.action {
        return watch(
            &args.coordinator,
            Duration::from_millis(interval.max(50)),
            once,
        )
        .await;
    }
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
        Action::Watch { .. } => unreachable!("handled above"),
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

/// `cluster-ctl watch`: redraws the live view until Ctrl-C.
async fn watch(coordinator: &str, interval: Duration, once: bool) -> Result<(), String> {
    use std::io::{IsTerminal, Write};

    let mut watcher = Watcher::new(coordinator);
    let terminal = std::io::stdout().is_terminal();
    // The usual conventions: NO_COLOR turns colour off, CLICOLOR_FORCE on.
    let colour = (terminal || std::env::var_os("CLICOLOR_FORCE").is_some())
        && std::env::var_os("NO_COLOR").is_none();
    let size = watch::screen_size;

    if once || !terminal {
        // Wait until everyone has answered, and long enough for rates.
        let started = Instant::now();
        loop {
            watcher.tick().await;
            let waited = started.elapsed();
            if (watcher.settled() && waited >= Duration::from_millis(1200))
                || waited >= Duration::from_secs(4)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if let Some(problem) = watcher.coordinator_problem() {
            return Err(format!(
                "cannot reach the coordinator at {coordinator}: {problem}"
            ));
        }
        let (width, height) = size();
        println!("{}", watcher.draw(width, height, colour, false));
        return Ok(());
    }

    let mut out = std::io::stdout();
    // The alternate screen (like `top` and `less`), without a cursor, so
    // quitting gives back the terminal as it was.
    let _ = write!(out, "\x1b[?1049h\x1b[?25l");
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    loop {
        watcher.tick().await;
        let (width, height) = size();
        let screen = watcher.draw(width, height, colour, true);
        // Draw over the old screen in place, clearing each line's end,
        // rather than clearing everything first (which flickers).
        let screen = screen.replace('\n', "\x1b[K\n");
        let _ = write!(out, "\x1b[H{screen}\x1b[K\x1b[J");
        let _ = out.flush();
        tokio::select! {
            _ = &mut ctrl_c => break,
            _ = tokio::time::sleep(interval) => {}
        }
    }
    let _ = write!(out, "\x1b[?25h\x1b[?1049l");
    let _ = out.flush();
    Ok(())
}
