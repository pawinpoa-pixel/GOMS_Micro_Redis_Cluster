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
///
/// Small on purpose. A router holds thousands of connections and most of them
/// only ever carry short commands. The first write into a buffer brings a
/// whole memory page (16 KiB on Apple silicon) into use, so a 64 KiB buffer
/// costs 16 KiB per connection, while several 4 KiB buffers share one page.
/// A big frame still arrives quickly: `Vec` at least doubles its capacity
/// when it grows, so each read can take more than the last.
const READ_SIZE: usize = 4 * 1024;

/// A buffer that grew past this for a big frame is given back once the
/// frame has been taken out, so that one large LRANGE doesn't keep a
/// connection's memory high for as long as it stays open.
const KEEP_AT_MOST: usize = 64 * 1024;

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
            // An empty line between commands is skipped, as real Redis does.
            // (`redis-cli --pipe` sends one after its data.) An empty line
            // *inside* a frame is still an error.
            let blank = self
                .buffer
                .chunks(2)
                .take_while(|pair| *pair == b"\r\n")
                .count();
            if blank > 0 {
                self.buffer.drain(..blank * 2);
                self.scanner = Scanner::default();
            }

            // Only parse once the scanner says the whole frame is here
            // (see `Scanner` for why).
            if self.scanner.ready(&self.buffer) {
                self.scanner = Scanner::default();
                match parser::parse(&self.buffer) {
                    Ok(Some((frame, used))) => {
                        self.buffer.drain(..used);
                        // The next frame may already be waiting behind this
                        // one, so shrink rather than start a new buffer.
                        if self.buffer.capacity() > KEEP_AT_MOST
                            && self.buffer.len() <= KEEP_AT_MOST
                        {
                            self.buffer.shrink_to(KEEP_AT_MOST);
                        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    /// Our end of a TCP connection, and a task that writes `bytes` into the
    /// other end in one go (from a task of its own, since a big write only
    /// finishes once we have read most of it).
    async fn receive(bytes: Vec<u8>) -> Connection {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut theirs = TcpStream::connect(address).await.unwrap();
            theirs.write_all(&bytes).await.unwrap();
        });
        let (ours, _) = listener.accept().await.unwrap();
        Connection::new(ours)
    }

    fn bulk(size: usize) -> Frame {
        Frame::Bulk(vec![b'x'; size])
    }

    #[tokio::test]
    async fn reads_many_frames_sent_together() {
        // Far more than one read's worth, like a pipelining client sends.
        let frames: Vec<Frame> = (0..2000).map(Frame::Integer).collect();
        let bytes = frames.iter().flat_map(Frame::encode).collect();
        let mut connection = receive(bytes).await;

        for frame in frames {
            assert_eq!(connection.read_frame().await.unwrap(), Some(frame));
        }
        assert_eq!(connection.read_frame().await.unwrap(), None);
    }

    #[tokio::test]
    async fn empty_lines_between_frames_are_skipped() {
        // What `redis-cli --pipe` sends: its data, an empty line, then ECHO.
        let mut bytes = b"\r\n".to_vec();
        bytes.extend(Frame::Integer(1).encode());
        bytes.extend(b"\r\n\r\n");
        bytes.extend(Frame::Integer(2).encode());
        bytes.extend(b"\r\n");
        let mut connection = receive(bytes).await;
        assert_eq!(
            connection.read_frame().await.unwrap(),
            Some(Frame::Integer(1))
        );
        assert_eq!(
            connection.read_frame().await.unwrap(),
            Some(Frame::Integer(2))
        );
        assert_eq!(connection.read_frame().await.unwrap(), None);
    }

    #[tokio::test]
    async fn an_empty_line_inside_a_frame_is_still_an_error() {
        let mut connection = receive(b"*2\r\n:1\r\n\r\n:2\r\n".to_vec()).await;
        let error = connection.read_frame().await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn reads_a_frame_much_bigger_than_one_read() {
        let mut connection = receive(bulk(3_000_000).encode()).await;
        assert_eq!(
            connection.read_frame().await.unwrap(),
            Some(bulk(3_000_000))
        );
    }

    #[tokio::test]
    async fn gives_back_the_room_a_big_frame_needed() {
        let mut bytes = bulk(1_000_000).encode();
        bytes.extend(bulk(10).encode());
        let mut connection = receive(bytes).await;

        assert_eq!(
            connection.read_frame().await.unwrap(),
            Some(bulk(1_000_000))
        );
        assert!(connection.buffer.capacity() <= KEEP_AT_MOST);
        // ...and the connection still works afterwards.
        assert_eq!(connection.read_frame().await.unwrap(), Some(bulk(10)));
    }
}
