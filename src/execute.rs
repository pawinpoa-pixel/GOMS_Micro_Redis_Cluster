//! Runs a command and builds the reply to send back.

use crate::command::Command;
use crate::db::{Db, WrongType};
use crate::frame::Frame;

/// Every command finishes straight away (there are no blocking commands
/// in this mini), so this doesn't need to be `async`.
pub fn execute(command: Command, db: &mut Db) -> Frame {
    match command {
        Command::Ping(None) => Frame::Simple("PONG".into()),
        Command::Ping(Some(message)) | Command::Echo(message) => Frame::Bulk(message),
        Command::Get { key } => match db.get(&key) {
            Ok(Some(value)) => Frame::Bulk(value),
            Ok(None) => Frame::Null,
            Err(WrongType) => wrong_type(),
        },
        Command::Set { key, value } => {
            db.set(key, value);
            ok()
        }
        Command::Exists { keys } => Frame::Integer(db.count_existing(&keys) as i64),
        Command::Push { side, key, values } => match db.push(key, values, side) {
            Ok(length) => Frame::Integer(length as i64),
            Err(WrongType) => wrong_type(),
        },
        Command::Lrange { key, start, stop } => match db.range(&key, start, stop) {
            Ok(items) => Frame::Array(items.into_iter().map(Frame::Bulk).collect()),
            Err(WrongType) => wrong_type(),
        },
        Command::Llen { key } => match db.len(&key) {
            Ok(length) => Frame::Integer(length as i64),
            Err(WrongType) => wrong_type(),
        },
        Command::Select { index } => select(index),
    }
}

/// Like Redis Cluster, there is only database 0.
pub fn select(index: i64) -> Frame {
    if index == 0 {
        ok()
    } else {
        Frame::Error("ERR SELECT is not allowed in cluster mode".into())
    }
}

fn ok() -> Frame {
    Frame::Simple("OK".into())
}

/// The error real Redis sends when a command meets the wrong kind of value.
fn wrong_type() -> Frame {
    Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Side;

    fn bytes(text: &str) -> Vec<u8> {
        text.as_bytes().to_vec()
    }

    fn get(key: &str) -> Command {
        Command::Get { key: bytes(key) }
    }

    fn set(key: &str, value: &str) -> Command {
        Command::Set {
            key: bytes(key),
            value: bytes(value),
        }
    }

    fn rpush(key: &str, values: &[&str]) -> Command {
        Command::Push {
            side: Side::Right,
            key: bytes(key),
            values: values.iter().map(|v| bytes(v)).collect(),
        }
    }

    fn lrange(key: &str, start: i64, stop: i64) -> Command {
        Command::Lrange {
            key: bytes(key),
            start,
            stop,
        }
    }

    fn bulk_array(items: &[&str]) -> Frame {
        Frame::Array(items.iter().map(|i| Frame::Bulk(bytes(i))).collect())
    }

    #[test]
    fn ping_replies_pong() {
        assert_eq!(
            execute(Command::Ping(None), &mut Db::new()),
            Frame::Simple("PONG".into())
        );
    }

    #[test]
    fn ping_with_message_echoes_it() {
        let reply = execute(Command::Ping(Some(bytes("hello"))), &mut Db::new());
        assert_eq!(reply, Frame::Bulk(bytes("hello")));
    }

    #[test]
    fn get_missing_key_replies_null() {
        assert_eq!(execute(get("name"), &mut Db::new()), Frame::Null);
    }

    #[test]
    fn set_replies_ok_and_get_returns_the_value() {
        let mut db = Db::new();
        assert_eq!(execute(set("name", "Ada"), &mut db), ok());
        assert_eq!(execute(get("name"), &mut db), Frame::Bulk(bytes("Ada")));
    }

    #[test]
    fn exists_replies_with_the_count() {
        let mut db = Db::new();
        execute(set("name", "Ada"), &mut db);

        let exists = Command::Exists {
            keys: vec![bytes("name"), bytes("age"), bytes("name")],
        };
        assert_eq!(execute(exists, &mut db), Frame::Integer(2));
    }

    #[test]
    fn push_replies_with_the_new_length() {
        let mut db = Db::new();
        assert_eq!(execute(rpush("q", &["a", "b"]), &mut db), Frame::Integer(2));
        assert_eq!(execute(rpush("q", &["c"]), &mut db), Frame::Integer(3));
    }

    #[test]
    fn lrange_replies_with_an_array_of_items() {
        let mut db = Db::new();
        execute(rpush("q", &["a", "b", "c"]), &mut db);
        assert_eq!(
            execute(lrange("q", 0, -1), &mut db),
            bulk_array(&["a", "b", "c"])
        );
        assert_eq!(execute(lrange("q", 1, 1), &mut db), bulk_array(&["b"]));
        assert_eq!(execute(lrange("missing", 0, -1), &mut db), bulk_array(&[]));
    }

    #[test]
    fn llen_replies_with_the_length() {
        let mut db = Db::new();
        execute(rpush("q", &["a", "b"]), &mut db);
        assert_eq!(
            execute(Command::Llen { key: bytes("q") }, &mut db),
            Frame::Integer(2)
        );
        assert_eq!(
            execute(Command::Llen { key: bytes("none") }, &mut db),
            Frame::Integer(0)
        );
    }

    #[test]
    fn mixing_strings_and_lists_replies_wrongtype() {
        let mut db = Db::new();
        execute(rpush("q", &["a"]), &mut db);
        execute(set("name", "Ada"), &mut db);

        assert_eq!(execute(get("q"), &mut db), wrong_type());
        assert_eq!(execute(rpush("name", &["a"]), &mut db), wrong_type());
        assert_eq!(execute(lrange("name", 0, -1), &mut db), wrong_type());
        assert_eq!(
            execute(Command::Llen { key: bytes("name") }, &mut db),
            wrong_type()
        );
    }

    #[test]
    fn only_database_0_can_be_selected() {
        let mut db = Db::new();
        assert_eq!(execute(Command::Select { index: 0 }, &mut db), ok());
        assert_eq!(
            execute(Command::Select { index: 1 }, &mut db),
            Frame::Error("ERR SELECT is not allowed in cluster mode".into())
        );
    }

    #[test]
    fn select_0_works_at_any_time() {
        // Unlike Mini 2, SELECT is not limited to the first command.
        let mut db = Db::new();
        execute(set("name", "Ada"), &mut db);
        assert_eq!(execute(Command::Select { index: 0 }, &mut db), ok());
    }
}
