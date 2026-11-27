/*
RESP2, the format Redis clients and servers use to talk to each other.
Spec: https://redis.io/docs/latest/develop/reference/protocol-spec/
*/

#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
     /// `+OK\r\n` (short text, must not contain `\r` or `\n`)
     Simple(String),
     /// `-ERR something went wrong\r\n`
     Error(String),
     /// `:42\r\n`
     Integer(i64),
     /// `$5\r\nhello\r\n` (length first, so it can hold any bytes)
     Bulk(Vec<u8>),
     /// `$-1\r\n` means "no value", e.g. GET on a missing key
     Null,
     /// `*-1\r\n` means "no array" (part of RESP2, though none of our commands send it)
     NullArray,
     /// `*2\r\n` followed by 2 frames
     Array(Vec<Frame>),
}

impl Frame {
     /// Turns the frame into the bytes we send over the network.
     pub fn encode(&self) -> Vec<u8> {
          let mut out = Vec::new();
          self.write_to(&mut out);
          out
     }

     fn write_to(&self, out: &mut Vec<u8>) {
          match self {
               Frame::Simple(text) => out.extend_from_slice(format!("+{text}\r\n").as_bytes()),
               Frame::Error(text) => out.extend_from_slice(format!("-{text}\r\n").as_bytes()),
               Frame::Integer(n) => out.extend_from_slice(format!(":{n}\r\n").as_bytes()),
               Frame::Bulk(data) => {
                    out.extend_from_slice(format!("${}\r\n", data.len()).as_bytes());
                    out.extend_from_slice(data);
                    out.extend_from_slice(b"\r\n");
               }

               Frame::Null => out.extend_from_slice(b"$-1\r\n"),
               Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
               Frame::Array(items) => {
                    out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                    for item in items {
                         item.write_to(out);
                    }
               }
          }
     }
}

#[cfg(test)]
mod tests {
     use super::*;

     fn bulk(text: &str) -> Frame {
          Frame::Bulk(text.as_bytes().to_vec())
     }

     #[test]
     fn encodes_simple_string() {
          assert_eq!(Frame::Simple("OK".into()).encode(), b"+OK\r\n");
     }

     #[test]
     fn encodes_error() {
          let frame = Frame::Error("ERR unknown command".into());
          assert_eq!(frame.encode(), b"-ERR unknown command\r\n");
     }

     #[test]
     fn encodes_integers() {
          assert_eq!(Frame::Integer(42).encode(), b":42\r\n");
          assert_eq!(Frame::Integer(-1).encode(), b":-1\r\n");
     }

     #[test]
     fn encodes_bulk_string() {
          assert_eq!(bulk("hello").encode(), b"$5\r\nhello\r\n");
     }

     #[test]
     fn encodes_empty_bulk_string() {
          assert_eq!(bulk("").encode(), b"$0\r\n\r\n");
     }

     #[test]
     fn bulk_string_can_hold_any_bytes() {
          // `\r\n` inside the data is fine, because the length comes first.
          assert_eq!(bulk("a\r\nb").encode(), b"$4\r\na\r\nb\r\n");
     }

     #[test]
     fn encodes_nulls() {
          assert_eq!(Frame::Null.encode(), b"$-1\r\n");
          assert_eq!(Frame::NullArray.encode(), b"*-1\r\n");
     }

     #[test]
     fn encodes_array() {
          // What LRANGE replies: the items of a list.
          let frame = Frame::Array(vec![bulk("list"), bulk("a")]);
          assert_eq!(frame.encode(), b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n");
     }

     #[test]
     fn encodes_empty_and_nested_arrays() {
          assert_eq!(Frame::Array(vec![]).encode(), b"*0\r\n");

          let nested = Frame::Array(vec![Frame::Integer(1), Frame::Array(vec![bulk("x")])]);
          assert_eq!(nested.encode(), b"*2\r\n:1\r\n*1\r\n$1\r\nx\r\n");
     }
}
