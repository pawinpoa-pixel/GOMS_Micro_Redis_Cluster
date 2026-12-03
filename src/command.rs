//! Turns a frame from the client into a `Command` we understand.
//!
//! Clients send every command as an array of bulk strings,
//! e.g. `PING hello` arrives as `*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n`.
//! This file only checks the shape of the command. Running it is elsewhere.

use crate::db::Side;
use crate::frame::Frame;
use std::fmt;

#[derive(Debug, PartialEq)]
pub enum Command {
    /// `PING` or `PING message`
    Ping(Option<Vec<u8>>),
    /// `ECHO message`. (`redis-cli --pipe` ends with one, and waits for it.)
    Echo(Vec<u8>),
    /// `GET key`
    Get { key: Vec<u8> },
    /// `SET key value` (no options like EX or NX)
    Set { key: Vec<u8>, value: Vec<u8> },
    /// `EXISTS key [key ...]`
    Exists { keys: Vec<Vec<u8>> },
    /// `SELECT index` (only database 0 exists; that's checked when it runs)
    Select { index: i64 },
    /// `LPUSH key value [value ...]` (side = Left) or `RPUSH ...` (side = Right)
    Push {
        side: Side,
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
    },
    /// `LRANGE key start stop`
    Lrange { key: Vec<u8>, start: i64, stop: i64 },
    /// `LLEN key`
    Llen { key: Vec<u8> },
}

/// The command is unknown or has the wrong arguments.
/// The message is what we send back to the client, e.g. `ERR unknown command 'foo'`.
#[derive(Debug, PartialEq)]
pub struct CommandError(String);

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for CommandError {}

impl CommandError {
    pub fn new(message: impl Into<String>) -> Self {
        CommandError(message.into())
    }

    /// The error reply we send to the client.
    pub fn into_frame(self) -> Frame {
        Frame::Error(self.0)
    }
}

impl Command {
    /// The one key this command works on, so a router knows where to send it.
    /// `None` for commands with no key (PING, SELECT) or several (EXISTS).
    pub fn key(&self) -> Option<&[u8]> {
        match self {
            Command::Get { key }
            | Command::Set { key, .. }
            | Command::Push { key, .. }
            | Command::Lrange { key, .. }
            | Command::Llen { key } => Some(key),
            Command::Ping(_)
            | Command::Echo(_)
            | Command::Select { .. }
            | Command::Exists { .. } => None,
        }
    }

    /// The command's name, as a client would type it.
    pub fn name(&self) -> &'static str {
        match self {
            Command::Ping(_) => "PING",
            Command::Echo(_) => "ECHO",
            Command::Get { .. } => "GET",
            Command::Set { .. } => "SET",
            Command::Exists { .. } => "EXISTS",
            Command::Select { .. } => "SELECT",
            Command::Push {
                side: Side::Left, ..
            } => "LPUSH",
            Command::Push {
                side: Side::Right, ..
            } => "RPUSH",
            Command::Lrange { .. } => "LRANGE",
            Command::Llen { .. } => "LLEN",
        }
    }

    /// Whether the command changes data.
    pub fn writes(&self) -> bool {
        matches!(self, Command::Set { .. } | Command::Push { .. })
    }

    pub fn from_frame(frame: Frame) -> Result<Command, CommandError> {
        let words = into_words(frame)?;
        let Some((name, args)) = words.split_first() else {
            return Err(CommandError("ERR empty command".into()));
        };

        // Command names are case-insensitive: PING, ping and PiNg are the same.
        let name = String::from_utf8_lossy(name);
        match name.to_lowercase().as_str() {
            "ping" => match args {
                [] => Ok(Command::Ping(None)),
                [message] => Ok(Command::Ping(Some(message.clone()))),
                _ => Err(wrong_number_of_args("ping")),
            },
            "echo" => match args {
                [message] => Ok(Command::Echo(message.clone())),
                _ => Err(wrong_number_of_args("echo")),
            },
            "get" => match args {
                [key] => Ok(Command::Get { key: key.clone() }),
                _ => Err(wrong_number_of_args("get")),
            },
            "set" => match args {
                [key, value] => Ok(Command::Set {
                    key: key.clone(),
                    value: value.clone(),
                }),
                // Real Redis would read extra words as options (EX, NX, ...).
                // We don't support options, so we reject them like Redis
                // rejects options it doesn't know.
                [_, _, ..] => Err(CommandError("ERR syntax error".into())),
                _ => Err(wrong_number_of_args("set")),
            },
            "exists" => match args {
                [] => Err(wrong_number_of_args("exists")),
                keys => Ok(Command::Exists {
                    keys: keys.to_vec(),
                }),
            },
            "lpush" => parse_push(Side::Left, "lpush", args),
            "rpush" => parse_push(Side::Right, "rpush", args),
            "lrange" => match args {
                [key, start, stop] => Ok(Command::Lrange {
                    key: key.clone(),
                    start: integer(start)?,
                    stop: integer(stop)?,
                }),
                _ => Err(wrong_number_of_args("lrange")),
            },
            "llen" => match args {
                [key] => Ok(Command::Llen { key: key.clone() }),
                _ => Err(wrong_number_of_args("llen")),
            },
            "select" => match args {
                [index] => Ok(Command::Select {
                    index: integer(index)?,
                }),
                _ => Err(wrong_number_of_args("select")),
            },
            _ => Err(CommandError(format!("ERR unknown command '{name}'"))),
        }
    }
}

/// Checks the frame is an array of bulk strings and returns those strings.
pub(crate) fn into_words(frame: Frame) -> Result<Vec<Vec<u8>>, CommandError> {
    let Frame::Array(items) = frame else {
        return Err(CommandError("ERR expected an array of bulk strings".into()));
    };
    items
        .into_iter()
        .map(|item| match item {
            Frame::Bulk(word) => Ok(word),
            _ => Err(CommandError("ERR expected an array of bulk strings".into())),
        })
        .collect()
}

/// LPUSH and RPUSH take the same arguments: a key, then at least one value.
fn parse_push(side: Side, name: &str, args: &[Vec<u8>]) -> Result<Command, CommandError> {
    match args {
        [key, values @ ..] if !values.is_empty() => Ok(Command::Push {
            side,
            key: key.clone(),
            values: values.to_vec(),
        }),
        _ => Err(wrong_number_of_args(name)),
    }
}

/// Reads an argument like `"3"` or `"-1"` as a number, as strictly as Redis
/// does: `0`, or digits not starting with 0, maybe after a `-`. So `+1`,
/// `01` and `-0` are refused, though Rust's own parsing would take them.
fn integer(word: &[u8]) -> Result<i64, CommandError> {
    let digits = word.strip_prefix(b"-").unwrap_or(word);
    let well_formed = word == b"0"
        || matches!(digits, [b'1'..=b'9', rest @ ..] if rest.iter().all(u8::is_ascii_digit));
    well_formed
        .then(|| std::str::from_utf8(word).ok()?.parse().ok())
        .flatten()
        .ok_or_else(|| CommandError("ERR value is not an integer or out of range".into()))
}

fn wrong_number_of_args(name: &str) -> CommandError {
    CommandError(format!(
        "ERR wrong number of arguments for '{name}' command"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds a frame the way a client sends it, e.g. `command(&["PING", "hi"])`.
    fn command(words: &[&str]) -> Frame {
        Frame::Array(
            words
                .iter()
                .map(|w| Frame::Bulk(w.as_bytes().to_vec()))
                .collect(),
        )
    }

    fn parse(words: &[&str]) -> Result<Command, CommandError> {
        Command::from_frame(command(words))
    }

    fn error(message: &str) -> Result<Command, CommandError> {
        Err(CommandError(message.into()))
    }

    #[test]
    fn parses_ping() {
        assert_eq!(parse(&["PING"]), Ok(Command::Ping(None)));
    }

    #[test]
    fn parses_ping_with_message() {
        assert_eq!(
            parse(&["PING", "hello"]),
            Ok(Command::Ping(Some(b"hello".to_vec())))
        );
    }

    #[test]
    fn command_names_ignore_case() {
        assert_eq!(parse(&["ping"]), Ok(Command::Ping(None)));
        assert_eq!(parse(&["PiNg"]), Ok(Command::Ping(None)));
        assert_eq!(parse(&["echo", "hi"]), Ok(Command::Echo(b"hi".to_vec())));
        assert!(parse(&["ECHO"]).is_err());
        assert!(parse(&["ECHO", "a", "b"]).is_err());
    }

    #[test]
    fn rejects_ping_with_too_many_args() {
        assert_eq!(
            parse(&["PING", "a", "b"]),
            error("ERR wrong number of arguments for 'ping' command")
        );
    }

    #[test]
    fn parses_get() {
        assert_eq!(
            parse(&["GET", "name"]),
            Ok(Command::Get {
                key: b"name".to_vec()
            })
        );
    }

    #[test]
    fn rejects_get_with_wrong_number_of_args() {
        let expected = error("ERR wrong number of arguments for 'get' command");
        assert_eq!(parse(&["GET"]), expected);
        assert_eq!(parse(&["GET", "a", "b"]), expected);
    }

    #[test]
    fn parses_set() {
        assert_eq!(
            parse(&["SET", "name", "Ada"]),
            Ok(Command::Set {
                key: b"name".to_vec(),
                value: b"Ada".to_vec()
            })
        );
    }

    #[test]
    fn rejects_set_options() {
        assert_eq!(
            parse(&["SET", "name", "Ada", "EX", "10"]),
            error("ERR syntax error")
        );
    }

    #[test]
    fn parses_exists_with_one_or_more_keys() {
        assert_eq!(
            parse(&["EXISTS", "a"]),
            Ok(Command::Exists {
                keys: vec![b"a".to_vec()]
            })
        );
        assert_eq!(
            parse(&["EXISTS", "a", "b", "a"]),
            Ok(Command::Exists {
                keys: vec![b"a".to_vec(), b"b".to_vec(), b"a".to_vec()]
            })
        );
    }

    #[test]
    fn rejects_exists_without_keys() {
        assert_eq!(
            parse(&["EXISTS"]),
            error("ERR wrong number of arguments for 'exists' command")
        );
    }

    #[test]
    fn parses_lpush_and_rpush() {
        assert_eq!(
            parse(&["LPUSH", "q", "a", "b"]),
            Ok(Command::Push {
                side: Side::Left,
                key: b"q".to_vec(),
                values: vec![b"a".to_vec(), b"b".to_vec()]
            })
        );
        assert_eq!(
            parse(&["rpush", "q", "a"]),
            Ok(Command::Push {
                side: Side::Right,
                key: b"q".to_vec(),
                values: vec![b"a".to_vec()]
            })
        );
    }

    #[test]
    fn rejects_push_without_values() {
        assert_eq!(
            parse(&["RPUSH", "q"]),
            error("ERR wrong number of arguments for 'rpush' command")
        );
        assert_eq!(
            parse(&["LPUSH"]),
            error("ERR wrong number of arguments for 'lpush' command")
        );
    }

    #[test]
    fn parses_lrange_with_negative_indexes() {
        assert_eq!(
            parse(&["LRANGE", "q", "0", "-1"]),
            Ok(Command::Lrange {
                key: b"q".to_vec(),
                start: 0,
                stop: -1
            })
        );
    }

    #[test]
    fn rejects_lrange_with_bad_args() {
        assert_eq!(
            parse(&["LRANGE", "q", "0"]),
            error("ERR wrong number of arguments for 'lrange' command")
        );
        assert_eq!(
            parse(&["LRANGE", "q", "zero", "-1"]),
            error("ERR value is not an integer or out of range")
        );
    }

    /// Numbers are read exactly as Redis 7.4 reads them; each case below was
    /// checked against a real Redis.
    #[test]
    fn reads_numbers_as_strictly_as_redis() {
        let read = |word: &str| integer(word.as_bytes()).ok();
        for (word, value) in [
            ("0", 0),
            ("7", 7),
            ("-1", -1),
            ("100", 100),
            ("9223372036854775807", i64::MAX),
            ("-9223372036854775808", i64::MIN),
        ] {
            assert_eq!(read(word), Some(value), "{word:?}");
        }
        for word in [
            "+1",
            "01",
            "00",
            "-0",
            "-01",
            "0x1",
            " 1",
            "1 ",
            "-",
            "",
            "1.0",
            "1e3",
            "9223372036854775808",
            "-9223372036854775809",
            "99999999999999999999",
            "١",
        ] {
            assert_eq!(read(word), None, "{word:?}");
        }
        assert_eq!(
            parse(&["LRANGE", "q", "+1", "2"]),
            error("ERR value is not an integer or out of range")
        );
        assert_eq!(
            parse(&["SELECT", "00"]),
            error("ERR value is not an integer or out of range")
        );
    }

    #[test]
    fn parses_llen() {
        assert_eq!(
            parse(&["llen", "q"]),
            Ok(Command::Llen { key: b"q".to_vec() })
        );
        assert_eq!(
            parse(&["LLEN"]),
            error("ERR wrong number of arguments for 'llen' command")
        );
    }

    #[test]
    fn blocking_pops_are_gone() {
        assert_eq!(
            parse(&["BLPOP", "q", "0"]),
            error("ERR unknown command 'BLPOP'")
        );
        assert_eq!(
            parse(&["brpop", "q", "0"]),
            error("ERR unknown command 'brpop'")
        );
    }

    #[test]
    fn parses_select() {
        assert_eq!(parse(&["SELECT", "3"]), Ok(Command::Select { index: 3 }));
    }

    #[test]
    fn rejects_select_with_bad_args() {
        assert_eq!(
            parse(&["SELECT", "two"]),
            error("ERR value is not an integer or out of range")
        );
        assert_eq!(
            parse(&["SELECT"]),
            error("ERR wrong number of arguments for 'select' command")
        );
    }

    #[test]
    fn rejects_empty_command() {
        assert_eq!(parse(&[]), error("ERR empty command"));
    }

    #[test]
    fn rejects_frames_that_are_not_an_array_of_bulk_strings() {
        let not_array = Frame::Simple("PING".into());
        let not_bulk = Frame::Array(vec![Frame::Integer(1)]);
        let expected = error("ERR expected an array of bulk strings");

        assert_eq!(Command::from_frame(not_array), expected);
        assert_eq!(Command::from_frame(not_bulk), expected);
    }

    #[test]
    fn rejects_unknown_command() {
        assert_eq!(parse(&["FLY", "away"]), error("ERR unknown command 'FLY'"));
    }

    #[test]
    fn single_key_commands_name_their_key() {
        for words in [
            &["GET", "k"][..],
            &["SET", "k", "v"],
            &["RPUSH", "k", "a"],
            &["LPUSH", "k", "a"],
            &["LRANGE", "k", "0", "-1"],
            &["LLEN", "k"],
        ] {
            assert_eq!(parse(words).unwrap().key(), Some(&b"k"[..]), "{words:?}");
        }
    }

    #[test]
    fn other_commands_have_no_single_key() {
        for words in [&["PING"][..], &["SELECT", "0"], &["EXISTS", "a", "b"]] {
            assert_eq!(parse(words).unwrap().key(), None, "{words:?}");
        }
    }
}
