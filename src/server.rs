//! The server itself: accepts clients and answers their commands.
//! (main.rs only reads the port and starts it.)

use crate::command::Command;
use crate::connection::Connection;
use crate::db::Db;
use crate::execute::execute;
use tokio::net::{TcpListener, TcpStream};

/// Accepts clients on `listener` forever.
pub async fn run(listener: TcpListener) -> std::io::Result<()> {
    // One store for the whole server, shared by every client.
    let db = Db::new();

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("client connected: {addr}");

        // One task per client, so a slow client never blocks the others.
        let db = db.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, db).await {
                eprintln!("client {addr} error: {e}");
            }
            println!("client disconnected: {addr}");
        });
    }
}

/// Reads commands one at a time and answers each one.
async fn handle_client(socket: TcpStream, db: Db) -> std::io::Result<()> {
    let mut connection = Connection::new(socket);

    while let Some(frame) = connection.read_frame().await? {
        let reply = match Command::from_frame(frame) {
            Ok(command) => execute(command, &db),
            // A bad command gets an error reply, but the client stays connected.
            Err(e) => e.into_frame(),
        };
        connection.write_frame(&reply).await?;
    }
    Ok(())
}

/// A few tests that start a real server and talk to it over TCP, like redis-cli would.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::Frame;
    use std::{net::SocketAddr, time::Duration};

    /// Starts a server on a free port (port 0 means "any free port").
    async fn start_server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(run(listener));
        address
    }

    /// A test client is just a `Connection`, the same type the server uses.
    async fn connect(address: SocketAddr) -> Connection {
        Connection::new(TcpStream::connect(address).await.unwrap())
    }

    /// Sends a command and reads its reply. Fails after 10 seconds instead of hanging forever.
    async fn call(client: &mut Connection, words: &[&str]) -> Frame {
        let command = Frame::Array(words.iter().map(|w| bulk(w)).collect());
        client.write_frame(&command).await.unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(10), client.read_frame()).await;
        reply
            .expect("no reply in time")
            .unwrap()
            .expect("connection closed")
    }

    fn bulk(text: &str) -> Frame {
        Frame::Bulk(text.as_bytes().to_vec())
    }

    #[tokio::test]
    async fn basic_commands_over_tcp() {
        let mut client = connect(start_server().await).await;
        assert_eq!(
            call(&mut client, &["PING"]).await,
            Frame::Simple("PONG".into())
        );
        assert_eq!(
            call(&mut client, &["SET", "name", "Ada"]).await,
            Frame::Simple("OK".into())
        );
        assert_eq!(call(&mut client, &["GET", "name"]).await, bulk("Ada"));
        assert_eq!(
            call(&mut client, &["EXISTS", "name", "nobody"]).await,
            Frame::Integer(1)
        );
        // A bad command gets an error, but the connection stays open.
        assert_eq!(
            call(&mut client, &["FLY"]).await,
            Frame::Error("ERR unknown command 'FLY'".into())
        );
        assert_eq!(
            call(&mut client, &["PING"]).await,
            Frame::Simple("PONG".into())
        );
    }

    #[tokio::test]
    async fn lists_over_tcp() {
        let mut client = connect(start_server().await).await;
        assert_eq!(
            call(&mut client, &["RPUSH", "q", "b", "c"]).await,
            Frame::Integer(2)
        );
        assert_eq!(
            call(&mut client, &["LPUSH", "q", "a"]).await,
            Frame::Integer(3)
        );
        assert_eq!(call(&mut client, &["LLEN", "q"]).await, Frame::Integer(3));
        assert_eq!(
            call(&mut client, &["LRANGE", "q", "0", "-1"]).await,
            Frame::Array(vec![bulk("a"), bulk("b"), bulk("c")])
        );
    }

    #[tokio::test]
    async fn clients_share_data() {
        let address = start_server().await;
        let (mut first, mut second) = (connect(address).await, connect(address).await);
        call(&mut first, &["SET", "name", "Ada"]).await;
        assert_eq!(
            call(&mut second, &["SELECT", "0"]).await,
            Frame::Simple("OK".into())
        );
        assert_eq!(call(&mut second, &["GET", "name"]).await, bulk("Ada"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_pushes_each_see_a_different_length() {
        // Pushes happen one at a time, so 10 clients x 20 pushes see exactly 1..=200.
        let address = start_server().await;
        let mut clients = Vec::new();
        for _ in 0..10 {
            clients.push(tokio::spawn(async move {
                let mut client = connect(address).await;
                let mut lengths = Vec::new();
                for _ in 0..20 {
                    // Any other reply is left out, which makes the check below fail.
                    if let Frame::Integer(length) = call(&mut client, &["RPUSH", "q", "x"]).await {
                        lengths.push(length);
                    }
                }
                lengths
            }));
        }
        let mut all = Vec::new();
        for client in clients {
            all.extend(client.await.unwrap());
        }
        all.sort();
        assert_eq!(all, (1..=200).collect::<Vec<i64>>());
    }
}
