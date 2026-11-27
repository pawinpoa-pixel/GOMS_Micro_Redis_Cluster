//! Sends and receives whole frames over one TCP socket.
//!
//! Both sides use it: a server reads commands and writes replies, and a
//! client (see `client.rs`) writes commands and reads replies.

use crate::frame::Frame;
use crate::parser;
use std::io;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub struct Connection {
    socket: TcpStream,
    /// Bytes received but not turned into a frame yet.
    buffer: Vec<u8>,
}

impl Connection {
    pub fn new(socket: TcpStream) -> Self {
        Self {
            socket,
            buffer: Vec::new(),
        }
    }

    /// Waits for the next complete frame from the other side.
    ///
    /// Returns `Ok(None)` when the other side closes the connection cleanly.
    /// If it sends invalid RESP2, this returns an `InvalidData` error.
    /// (A server answers that with an error reply first; see `server.rs`.)
    pub async fn read_frame(&mut self) -> io::Result<Option<Frame>> {
        loop {
            // First try to make a frame from the bytes we already have.
            match parser::parse(&self.buffer) {
                Ok(Some((frame, used))) => {
                    self.buffer.drain(..used);
                    return Ok(Some(frame));
                }
                Ok(None) => {} // not complete yet, read more below
                Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, e)),
            }

            let mut chunk = [0u8; 4096];
            let n = self.socket.read(&mut chunk).await?;
            if n == 0 {
                // The other side hung up.
                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        "connection closed in the middle of a frame",
                    ))
                };
            }
            self.buffer.extend_from_slice(&chunk[..n]);
        }
    }

    pub async fn write_frame(&mut self, frame: &Frame) -> io::Result<()> {
        self.socket.write_all(&frame.encode()).await
    }
}
