//! A small RESP2 client, for when one of our processes talks to another
//! (router → storage node, cluster-ctl → coordinator, ...).
//!
//! It sends one command and waits for its reply before sending the next,
//! so replies can never get mixed up.

use crate::connection::Connection;
use crate::frame::Frame;
use std::io;
use std::time::Duration;
use tokio::net::{TcpStream, ToSocketAddrs};

pub struct Client {
    connection: Connection,
}

impl Client {
    pub async fn connect(address: impl ToSocketAddrs) -> io::Result<Client> {
        let socket = TcpStream::connect(address).await?;
        // Commands are small and we wait for each reply, so don't let the OS
        // hold them back to batch them (Nagle's algorithm); that adds latency.
        socket.set_nodelay(true)?;
        Ok(Client {
            connection: Connection::new(socket),
        })
    }

    /// Sends a command, e.g. `call(["SET", "name", "Ada"])`, and returns the reply.
    ///
    /// An error *reply* from the server (like `-ERR ...`) is a normal
    /// `Ok(Frame::Error(..))`. `Err` means the connection itself failed.
    pub async fn call<I, W>(&mut self, words: I) -> io::Result<Frame>
    where
        I: IntoIterator<Item = W>,
        W: AsRef<[u8]>,
    {
        let command = words
            .into_iter()
            .map(|word| Frame::Bulk(word.as_ref().to_vec()))
            .collect();
        self.send(&Frame::Array(command)).await
    }

    /// Like `call`, but gives up with a `TimedOut` error if no reply comes
    /// within `patience`. Then drop the client: the reply may still arrive
    /// later, and would be taken as the answer to the next command.
    ///
    /// For talking to a process that may not be ours at all: on macOS, for
    /// example, AirPlay Receiver accepts connections on port 7000 and never
    /// answers RESP.
    pub async fn call_within<I, W>(&mut self, patience: Duration, words: I) -> io::Result<Frame>
    where
        I: IntoIterator<Item = W>,
        W: AsRef<[u8]>,
    {
        match tokio::time::timeout(patience, self.call(words)).await {
            Ok(reply) => reply,
            Err(_) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("no reply within {patience:?}"),
            )),
        }
    }

    /// Sends any frame and returns the reply.
    pub async fn send(&mut self, frame: &Frame) -> io::Result<Frame> {
        self.connection.write_frame(frame).await?;
        match self.connection.read_frame().await? {
            Some(reply) => Ok(reply),
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the server closed the connection before replying",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// A fake server that reads one request, answers it with `reply`, and
    /// hands back the bytes it received.
    async fn fake_server(
        reply: &'static [u8],
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<Vec<u8>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 1024];
            let n = socket.read(&mut request).await.unwrap();
            socket.write_all(reply).await.unwrap();
            request.truncate(n);
            request
        });
        (address, server)
    }

    #[tokio::test]
    async fn sends_an_array_of_bulk_strings_and_reads_the_reply() {
        let (address, server) = fake_server(b"+OK\r\n").await;
        let mut client = Client::connect(address).await.unwrap();

        assert_eq!(
            client.call(["SET", "name", "Ada"]).await.unwrap(),
            Frame::Simple("OK".into())
        );
        assert_eq!(
            server.await.unwrap(),
            b"*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$3\r\nAda\r\n"
        );
    }

    #[tokio::test]
    async fn an_error_reply_is_not_a_connection_error() {
        let (address, _server) = fake_server(b"-ERR nope\r\n").await;
        let mut client = Client::connect(address).await.unwrap();
        assert_eq!(
            client.call(["FLY"]).await.unwrap(),
            Frame::Error("ERR nope".into())
        );
    }

    #[tokio::test]
    async fn a_server_that_never_replies_is_given_up_on() {
        // Accepts the connection, then says nothing.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let silent = tokio::spawn(async move { listener.accept().await.unwrap() });
        let mut client = Client::connect(address).await.unwrap();
        let error = client
            .call_within(std::time::Duration::from_millis(100), ["PING"])
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        drop(silent);
    }

    #[tokio::test]
    async fn a_server_that_hangs_up_without_replying_is_an_error() {
        let (address, _server) = fake_server(b"").await;
        let mut client = Client::connect(address).await.unwrap();
        let error = client.call(["PING"]).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }
}
