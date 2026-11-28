//! The storage node's server: accepts clients and answers their commands.
//! (`bin/storage-node.rs` only reads the address and starts it.)

use crate::command::Command;
use crate::connection::Connection;
use crate::db::Db;
use crate::execute::execute;
use crate::frame::Frame;
use crate::net;
use std::io;
use tokio::net::{TcpListener, TcpStream};

/// Accepts clients on `listener` forever.
pub async fn run(listener: TcpListener) {
    // One store for the whole server, shared by every client.
    let db = Db::new();

    loop {
        let (socket, addr) = net::accept(&listener).await;

        // One task per client, so a slow client never blocks the others.
        // (We don't log every connect and disconnect: each router opens a
        // connection per client, so under load that would be thousands of lines.)
        let db = db.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, db).await {
                eprintln!("client {addr} error: {e}");
            }
        });
    }
}

/// Reads commands one at a time and answers each one.
async fn handle_client(socket: TcpStream, db: Db) -> io::Result<()> {
    let mut connection = Connection::new(socket);

    while let Some(frame) = read_command(&mut connection).await? {
        let reply = match Command::from_frame(frame) {
            Ok(command) => execute(command, &db),
            // A bad command gets an error reply, but the client stays connected.
            Err(e) => e.into_frame(),
        };
        connection.write_frame(&reply).await?;
    }
    Ok(())
}

/// Reads the client's next command. If the client sent bytes that aren't
/// valid RESP2, we tell it why and then give up on the connection (like real
/// Redis), because we can't tell where its next command would start.
pub async fn read_command(connection: &mut Connection) -> io::Result<Option<Frame>> {
    match connection.read_frame().await {
        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
            connection
                .write_frame(&Frame::Error(format!("ERR {e}")))
                .await?;
            Err(e)
        }
        other => other,
    }
}

/// A few tests that start a real server and talk to it over TCP, like redis-cli would.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Client;
    use std::{net::SocketAddr, time::Duration};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Starts a server on a free port (port 0 means "any free port").
    async fn start_server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(run(listener));
        address
    }

    async fn connect(address: SocketAddr) -> Client {
        Client::connect(address).await.unwrap()
    }

    /// Sends a command and reads its reply. Fails after 10 seconds instead of hanging forever.
    async fn call(client: &mut Client, words: &[&str]) -> Frame {
        let reply = tokio::time::timeout(Duration::from_secs(10), client.call(words)).await;
        reply.expect("no reply in time").unwrap()
    }

    #[tokio::test]
    async fn invalid_resp_gets_an_error_and_the_connection_is_closed() {
        let mut socket = TcpStream::connect(start_server().await).await.unwrap();
        socket.write_all(b"?nonsense\r\n").await.unwrap();

        let mut reply = Vec::new();
        socket.read_to_end(&mut reply).await.unwrap(); // ends when the server hangs up
        assert!(reply.starts_with(b"-ERR Protocol error"), "{reply:?}");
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
