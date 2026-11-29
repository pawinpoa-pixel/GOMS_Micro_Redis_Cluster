//! Small networking helpers shared by every process in the cluster.

use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};

/// Waits for the next client and returns its socket.
///
/// `accept` can fail for reasons that have nothing to do with us shutting
/// down: the process ran out of file descriptors for a moment, or a client
/// gave up before we took its connection. Neither is a reason to stop
/// serving everyone else, so we log it, pause briefly (so a lack of file
/// descriptors doesn't turn into a busy loop), and keep going.
pub async fn accept(listener: &TcpListener) -> (TcpStream, SocketAddr) {
    loop {
        match listener.accept().await {
            Ok((socket, addr)) => {
                // Send small replies straight away instead of letting the OS
                // hold them back to batch them (Nagle's algorithm). This is only
                // an optimisation, so ignore failure: it fails (EINVAL on macOS)
                // when the client has already hung up, and the first read will
                // notice that anyway.
                let _ = socket.set_nodelay(true);
                return (socket, addr);
            }
            Err(e) => {
                eprintln!("accept failed, continuing: {e}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

/// Lets this process open as many files (sockets included) as the system allows.
///
/// macOS starts programs with a soft limit of only 256. A router keeps one
/// socket per client plus one per (client, storage node) pair, so 64 clients
/// over 3 nodes would already use all 256. Raising our own soft limit up to
/// the hard limit is allowed without special permissions, and real Redis does
/// the same at startup.
pub fn raise_open_file_limit() {
    match rlimit::increase_nofile_limit(u64::MAX) {
        Ok(limit) => println!("open file limit: {limit}"),
        Err(e) => eprintln!("could not raise the open file limit: {e}"),
    }
}

/// Runs `attempt` until it succeeds, pausing briefly between tries, and gives
/// up with the last error once `patience` has passed.
///
/// For startup, when the process we need may not be listening yet. (Start
/// scripts launch everything at once, and a freshly built binary can take a
/// moment to start on macOS while it's being checked.)
pub async fn patiently<T, F, Fut>(patience: Duration, mut attempt: F) -> io::Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = io::Result<T>>,
{
    let deadline = Instant::now() + patience;
    loop {
        match attempt().await {
            Ok(value) => return Ok(value),
            Err(e) if Instant::now() >= deadline => return Err(e),
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}
