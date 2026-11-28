//! Sends and receives whole frames over one TCP socket.
//!
//! Both sides use it: a server reads commands and writes replies, and a
//! client (see `client.rs`) writes commands and reads replies.

use crate::frame::Frame;
use crate::parser::{self, Scanner};
use std::io;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// How much room to make in the buffer before each read.
const READ_SIZE: usize = 64 * 1024;

pub struct Connection {
    socket: TcpStream,
    /// Bytes received but not turned into a frame yet.
    buffer: Vec<u8>,
    /// How far we've checked `buffer` for a complete frame.
    scanner: Scanner,
}

impl Connection {
    pub fn new(socket: TcpStream) -> Self {
        Self {
            socket,
            buffer: Vec::new(),
            scanner: Scanner::default(),
        }
    }

    /// Waits for the next complete frame from the other side.
    ///
    /// Returns `Ok(None)` when the other side closes the connection cleanly.
    /// If it sends invalid RESP2, this returns an `InvalidData` error.
    /// (A server answers that with an error reply first; see `server.rs`.)
    pub async fn read_frame(&mut self) -> io::Result<Option<Frame>> {
        loop {
            // Only parse once the scanner says the whole frame is here
            // (see `Scanner` for why).
            if self.scanner.ready(&self.buffer) {
                self.scanner = Scanner::default();
                match parser::parse(&self.buffer) {
                    Ok(Some((frame, used))) => {
                        self.buffer.drain(..used);
                        return Ok(Some(frame));
                    }
                    // Can't happen if the scanner is right, and is harmless if
                    // it isn't: we just read more and check again from the start.
                    Ok(None) => {}
                    Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, e)),
                }
            }

            self.buffer.reserve(READ_SIZE);
            let n = self.socket.read_buf(&mut self.buffer).await?;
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
        }
    }

    pub async fn write_frame(&mut self, frame: &Frame) -> io::Result<()> {
        self.socket.write_all(&frame.encode()).await
    }
}
