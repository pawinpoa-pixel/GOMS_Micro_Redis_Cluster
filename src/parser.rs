//! Reads RESP2 frames out of raw bytes.
//!
//! TCP delivers a stream of bytes, not whole messages. One read may hold half
//! a command, or two commands. So `parse` looks at the bytes received so far
//! and either finds one complete frame, or says "not enough yet".

use crate::frame::Frame;
use std::fmt;

/// The client sent bytes that are not valid RESP2.
#[derive(Debug, PartialEq)]
pub struct ParseError(String);

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Protocol error: {}", self.0)
    }
}

impl std::error::Error for ParseError {}

/// Tries to read one frame from the start of `buf`.
///
/// - `Ok(Some((frame, used)))`: a complete frame, made from the first `used` bytes.
/// - `Ok(None)`: the frame isn't complete yet. Read more bytes and try again.
/// - `Err(..)`: the bytes are not valid RESP2.
pub fn parse(buf: &[u8]) -> Result<Option<(Frame, usize)>, ParseError> {
    let mut pos = 0;
    match parse_frame(buf, &mut pos)? {
        Some(frame) => Ok(Some((frame, pos))),
        None => Ok(None),
    }
}

/// Tells, cheaply, when a buffer that keeps growing starts with a whole frame.
///
/// A big reply (say LRANGE of a long list) arrives in many small reads.
/// Calling `parse` after every read would re-read the whole buffer from the
/// start each time, which gets slower with the square of the reply's size.
/// The scanner remembers how far it has checked, so each byte is looked at
/// about once; we only call `parse` when the frame is all there.
///
/// It only decides *when* to parse. `parse` still does all the real checking:
/// when the scanner sees something that isn't valid RESP2, it says "ready"
/// so that `parse` can report the error.
#[derive(Debug, Default)]
pub struct Scanner {
    /// Where the next item starts. Everything before it has been checked.
    pos: usize,
    /// For each array we're inside of, how many items it still needs.
    open_arrays: Vec<usize>,
}

impl Scanner {
    /// Looks at the bytes of `buf` that weren't checked yet. Returns `true` once
    /// `buf` starts with a complete frame (or with bytes that can't be RESP2).
    ///
    /// Call it with the same, growing buffer each time. After you take a frame
    /// out of the buffer, start again with a new `Scanner`.
    pub fn ready(&mut self, buf: &[u8]) -> bool {
        loop {
            let Some(line_end) = find_crlf(buf, self.pos) else {
                return false; // the next header line hasn't fully arrived
            };
            let line = &buf[self.pos..line_end];
            let after_line = line_end + 2;
            let Some((&kind, rest)) = line.split_first() else {
                return true; // invalid: let `parse` report it
            };

            let item_end = match (kind, number(rest)) {
                (b'+' | b'-', _) => after_line,
                (b':', Ok(_)) => after_line,
                (b'$', Ok(-1)) => after_line,
                (b'$', Ok(len)) if len >= 0 => {
                    let end = after_line + len as usize + 2;
                    if buf.len() < end {
                        return false; // the data hasn't fully arrived
                    }
                    end
                }
                (b'*', Ok(-1 | 0)) => after_line,
                (b'*', Ok(count)) if count > 0 => {
                    // The array's items come next; it's done once they all are.
                    self.open_arrays.push(count as usize);
                    self.pos = after_line;
                    continue;
                }
                _ => return true, // invalid: let `parse` report it
            };
            self.pos = item_end;

            // That item fills one slot of the innermost open array, which may
            // complete it, which fills a slot of the array around it, and so on.
            loop {
                let Some(remaining) = self.open_arrays.last_mut() else {
                    return true; // not inside any array: the whole frame is here
                };
                *remaining -= 1;
                if *remaining > 0 {
                    break;
                }
                self.open_arrays.pop();
            }
        }
    }
}

/// Where the next `\r\n` at or after `from` starts, if there is one.
fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
    let offset = buf
        .get(from..)?
        .windows(2)
        .position(|pair| pair == b"\r\n")?;
    Some(from + offset)
}

/// Reads one frame starting at `pos` and moves `pos` to just after it.
fn parse_frame(buf: &[u8], pos: &mut usize) -> Result<Option<Frame>, ParseError> {
    let Some(line) = read_line(buf, pos) else {
        return Ok(None);
    };
    let Some((&kind, rest)) = line.split_first() else {
        return Err(error("empty line"));
    };

    match kind {
        b'+' => Ok(Some(Frame::Simple(text(rest)))),
        b'-' => Ok(Some(Frame::Error(text(rest)))),
        b':' => Ok(Some(Frame::Integer(number(rest)?))),
        b'$' => match length(rest)? {
            None => Ok(Some(Frame::Null)),
            Some(len) => parse_bulk(buf, pos, len),
        },
        b'*' => match length(rest)? {
            None => Ok(Some(Frame::NullArray)),
            Some(count) => parse_array(buf, pos, count),
        },
        other => Err(error(&format!("unknown type byte '{}'", other as char))),
    }
}

/// The data part of `$<len>\r\n<data>\r\n`.
fn parse_bulk(buf: &[u8], pos: &mut usize, len: usize) -> Result<Option<Frame>, ParseError> {
    let end = *pos + len;
    if buf.len() < end + 2 {
        return Ok(None); // the data or its \r\n hasn't arrived yet
    }
    if &buf[end..end + 2] != b"\r\n" {
        return Err(error("bulk string is longer than its length says"));
    }
    let data = buf[*pos..end].to_vec();
    *pos = end + 2;
    Ok(Some(Frame::Bulk(data)))
}

/// The `count` frames that follow `*<count>\r\n`.
fn parse_array(buf: &[u8], pos: &mut usize, count: usize) -> Result<Option<Frame>, ParseError> {
    let mut items = Vec::new();
    for _ in 0..count {
        match parse_frame(buf, pos)? {
            Some(item) => items.push(item),
            None => return Ok(None),
        }
    }
    Ok(Some(Frame::Array(items)))
}

/// Returns the bytes up to the next `\r\n` and moves `pos` past it,
/// or `None` if there is no `\r\n` yet.
fn read_line<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let start = *pos;
    let offset = buf[start..].windows(2).position(|pair| pair == b"\r\n")?;
    *pos = start + offset + 2;
    Some(&buf[start..start + offset])
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn number(bytes: &[u8]) -> Result<i64, ParseError> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| error("expected a number"))
}

/// A length for `$` or `*`. `-1` means null, which we return as `None`.
fn length(bytes: &[u8]) -> Result<Option<usize>, ParseError> {
    match number(bytes)? {
        -1 => Ok(None),
        n => usize::try_from(n)
            .map(Some)
            .map_err(|_| error("invalid length")),
    }
}

fn error(message: &str) -> ParseError {
    ParseError(message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(text: &str) -> Frame {
        Frame::Bulk(text.as_bytes().to_vec())
    }

    /// Parses `input` and expects exactly one complete frame that uses all of it.
    fn parse_all(input: &[u8]) -> Frame {
        let (frame, used) = parse(input).unwrap().expect("frame should be complete");
        assert_eq!(used, input.len());
        frame
    }

    #[test]
    fn parses_each_type() {
        assert_eq!(parse_all(b"+OK\r\n"), Frame::Simple("OK".into()));
        assert_eq!(parse_all(b"-ERR oops\r\n"), Frame::Error("ERR oops".into()));
        assert_eq!(parse_all(b":42\r\n"), Frame::Integer(42));
        assert_eq!(parse_all(b":-7\r\n"), Frame::Integer(-7));
        assert_eq!(parse_all(b"$5\r\nhello\r\n"), bulk("hello"));
        assert_eq!(parse_all(b"$0\r\n\r\n"), bulk(""));
        assert_eq!(parse_all(b"$-1\r\n"), Frame::Null);
        assert_eq!(parse_all(b"*-1\r\n"), Frame::NullArray);
        assert_eq!(parse_all(b"*0\r\n"), Frame::Array(vec![]));
    }

    #[test]
    fn parses_a_command_like_redis_cli_sends_it() {
        let input = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
        let expected = Frame::Array(vec![bulk("SET"), bulk("key"), bulk("value")]);
        assert_eq!(parse_all(input), expected);
    }

    #[test]
    fn bulk_string_may_contain_crlf() {
        assert_eq!(parse_all(b"$4\r\na\r\nb\r\n"), bulk("a\r\nb"));
    }

    #[test]
    fn every_partial_command_needs_more_bytes() {
        let input = b"*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n";
        // Cut the command at every possible point: none of them is complete.
        for cut in 0..input.len() {
            assert_eq!(parse(&input[..cut]), Ok(None), "cut at {cut}");
        }
    }

    #[test]
    fn leaves_the_next_command_in_the_buffer() {
        let input = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPI";
        let (frame, used) = parse(input).unwrap().unwrap();
        assert_eq!(frame, Frame::Array(vec![bulk("PING")]));
        assert_eq!(&input[used..], b"*1\r\n$4\r\nPI");
    }

    #[test]
    fn reads_back_what_encode_wrote() {
        let frame = Frame::Array(vec![
            Frame::Simple("OK".into()),
            Frame::Error("ERR no".into()),
            Frame::Integer(3),
            bulk("value"),
            Frame::Null,
            Frame::NullArray,
            Frame::Array(vec![bulk("nested")]),
        ]);
        assert_eq!(parse_all(&frame.encode()), frame);
    }

    #[test]
    fn rejects_invalid_input() {
        assert!(parse(b"?what\r\n").is_err()); // unknown type byte
        assert!(parse(b"\r\n").is_err()); // empty line
        assert!(parse(b":abc\r\n").is_err()); // not a number
        assert!(parse(b"$-5\r\n").is_err()); // negative length
        assert!(parse(b"$2\r\nhello\r\n").is_err()); // data longer than its length
    }

    /// Frames of every shape, including awkward ones.
    fn sample_frames() -> Vec<Frame> {
        vec![
            Frame::Simple("OK".into()),
            Frame::Error("ERR no".into()),
            Frame::Integer(-42),
            bulk(""),
            bulk("a\r\nb"),
            Frame::Null,
            Frame::NullArray,
            Frame::Array(vec![]),
            Frame::Array(vec![bulk("SET"), bulk("key"), bulk("value")]),
            Frame::Array(vec![
                Frame::Array(vec![]),
                Frame::Array(vec![Frame::Integer(1), Frame::Array(vec![bulk("deep")])]),
                Frame::Null,
                Frame::NullArray,
            ]),
        ]
    }

    #[test]
    fn scanner_is_ready_exactly_when_the_frame_is_complete() {
        for frame in sample_frames() {
            let bytes = frame.encode();
            // Feed the same scanner a growing buffer, one byte at a time.
            let mut scanner = Scanner::default();
            for cut in 0..bytes.len() {
                assert!(!scanner.ready(&bytes[..cut]), "{frame:?} cut at {cut}");
            }
            assert!(scanner.ready(&bytes), "{frame:?}");
        }
    }

    #[test]
    fn scanner_stops_at_the_end_of_the_first_frame() {
        let mut bytes = Frame::Array(vec![bulk("PING")]).encode();
        bytes.extend_from_slice(b"*1\r\n$4\r\nPI"); // the start of the next command
        assert!(Scanner::default().ready(&bytes));
    }

    #[test]
    fn scanner_is_ready_on_invalid_input_so_parse_can_report_it() {
        for input in [
            &b"?what\r\n"[..],
            b"\r\n",
            b":abc\r\n",
            b"$-5\r\n",
            b"*x\r\n",
        ] {
            assert!(Scanner::default().ready(input), "{input:?}");
            assert!(parse(input).is_err(), "{input:?}");
        }
    }
}
