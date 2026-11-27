//! Sends and receives whole frames over one client's TCP socket.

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

     /// Waits for the next complete frame from the client.
     ///
     /// Returns `Ok(None)` when the client closes the connection cleanly.
     /// If the client sends invalid RESP2, it replies with an error and
     /// returns `Err`, so the caller closes the connection (like real Redis).
     pub async fn read_frame(&mut self) -> io::Result<Option<Frame>> {
               loop {
                    // First try to make a frame from the bytes we already have.
                    match parser::parse(&self.buffer) {
                         Ok(Some((frame, used))) => {
                              self.buffer.drain(..used);
                              return Ok(Some(frame));
                         }
                         Ok(None) => {} // not complete yet, read more below
                         Err(e) => {
                              self.write_frame(&Frame::Error(format!("ERR {e}"))).await?;
                              return Err(io::Error::new(io::ErrorKind::InvalidData, e));
                         }
                    }

                    let mut chunk = [0u8; 4096];
                    let n = self.socket.read(&mut chunk).await?;
                    if n == 0 {
                         // The client hung up.
                         return if self.buffer.is_empty() {
                              Ok(None)
                         } else {
                              Err(io::Error::new(
                              io::ErrorKind::ConnectionReset,
                              "client disconnected in the middle of a command",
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
