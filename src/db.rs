//! The data store that every client of one storage node shares.
//!
//! All the data sits behind one lock (`Mutex`). Each command takes the lock,
//! does all of its work, and releases it. So no two commands ever overlap:
//! each one happens at a single instant (while it holds the lock).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

/// What a key holds. Our commands use two kinds of value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// Made by SET, read by GET.
    String(Vec<u8>),
    /// Made by RPUSH / LPUSH. A `VecDeque` is fast to add to at both ends.
    List(VecDeque<Vec<u8>>),
}

/// Which end of a list: `Left` is the front (head), `Right` is the back (tail).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Side {
    Left,
    Right,
}

/// The key holds the wrong kind of value for this command (e.g. GET on a list).
#[derive(Debug, PartialEq)]
pub struct WrongType;

/// A handle to the shared store. Cloning it is cheap: every clone points
/// at the same data (that's what the `Arc` is for).
#[derive(Clone, Default)]
pub struct Db {
    entries: Arc<Mutex<HashMap<Vec<u8>, Value>>>,
}

impl Db {
    pub fn new() -> Self {
        Self::default()
    }

    /// The string stored at `key`. Fails if `key` holds a list.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        let entries = self.entries.lock().unwrap();
        match entries.get(key) {
            None => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    /// Stores a string at `key`, replacing whatever was there (even a list).
    pub fn set(&self, key: Vec<u8>, value: Vec<u8>) {
        let mut entries = self.entries.lock().unwrap();
        entries.insert(key, Value::String(value));
    }

    /// Adds `values` one by one to the `side` end of the list at `key`,
    /// creating the list if needed. Returns the list's new length.
    /// Fails if `key` holds a string.
    ///
    /// Pushing one by one to the left reverses the order, like real Redis:
    /// LPUSH list a b c gives the list [c, b, a].
    pub fn push(&self, key: Vec<u8>, values: Vec<Vec<u8>>, side: Side) -> Result<usize, WrongType> {
        let mut entries = self.entries.lock().unwrap();
        let value = entries
            .entry(key)
            .or_insert_with(|| Value::List(VecDeque::new()));
        let Value::List(list) = value else {
            return Err(WrongType);
        };

        for item in values {
            match side {
                Side::Left => list.push_front(item),
                Side::Right => list.push_back(item),
            }
        }
        Ok(list.len())
    }

    /// The items of the list at `key` from index `start` to `stop`, both included.
    /// Negative indexes count from the end (-1 is the last item), and indexes
    /// past either end are clamped, like Redis. A missing key is an empty list.
    pub fn range(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>, WrongType> {
        let entries = self.entries.lock().unwrap();
        let list = match entries.get(key) {
            None => return Ok(Vec::new()),
            Some(Value::String(_)) => return Err(WrongType),
            Some(Value::List(list)) => list,
        };

        let len = list.len() as i64;
        let start = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };
        let stop = if stop < 0 {
            len + stop
        } else {
            stop.min(len - 1)
        };
        if start > stop || start >= len {
            return Ok(Vec::new());
        }
        // Here 0 <= start <= stop < len.
        Ok(list
            .range(start as usize..=stop as usize)
            .cloned()
            .collect())
    }

    /// How many items the list at `key` has. A missing key is an empty list.
    pub fn len(&self, key: &[u8]) -> Result<usize, WrongType> {
        let entries = self.entries.lock().unwrap();
        match entries.get(key) {
            None => Ok(0),
            Some(Value::String(_)) => Err(WrongType),
            Some(Value::List(list)) => Ok(list.len()),
        }
    }

    /// Counts how many of `keys` exist. A key listed twice counts twice.
    /// All keys are checked under one lock, so the count is from one instant.
    pub fn count_existing(&self, keys: &[Vec<u8>]) -> usize {
        let entries = self.entries.lock().unwrap();
        keys.iter().filter(|key| entries.contains_key(*key)).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(items: &[&str]) -> Vec<Vec<u8>> {
        items.iter().map(|item| item.as_bytes().to_vec()).collect()
    }

    /// A database holding the list `q` = [a, b, c, d, e].
    fn with_list() -> Db {
        let db = Db::new();
        db.push(
            b"q".to_vec(),
            words(&["a", "b", "c", "d", "e"]),
            Side::Right,
        )
        .unwrap();
        db
    }

    #[test]
    fn missing_key_has_no_value() {
        assert_eq!(Db::new().get(b"nothing"), Ok(None));
    }

    #[test]
    fn get_returns_what_set_stored() {
        let db = Db::new();
        db.set(b"name".to_vec(), b"Ada".to_vec());
        assert_eq!(db.get(b"name"), Ok(Some(b"Ada".to_vec())));
    }

    #[test]
    fn set_overwrites_the_old_value() {
        let db = Db::new();
        db.set(b"name".to_vec(), b"Ada".to_vec());
        db.set(b"name".to_vec(), b"Grace".to_vec());
        assert_eq!(db.get(b"name"), Ok(Some(b"Grace".to_vec())));
    }

    #[test]
    fn rpush_adds_to_the_back_and_returns_the_length() {
        let db = Db::new();
        assert_eq!(
            db.push(b"q".to_vec(), words(&["a", "b"]), Side::Right),
            Ok(2)
        );
        assert_eq!(db.push(b"q".to_vec(), words(&["c"]), Side::Right), Ok(3));
        assert_eq!(db.range(b"q", 0, -1), Ok(words(&["a", "b", "c"])));
    }

    #[test]
    fn lpush_adds_to_the_front_one_by_one() {
        let db = Db::new();
        db.push(b"q".to_vec(), words(&["x"]), Side::Right).unwrap();
        assert_eq!(
            db.push(b"q".to_vec(), words(&["a", "b", "c"]), Side::Left),
            Ok(4)
        );
        assert_eq!(db.range(b"q", 0, -1), Ok(words(&["c", "b", "a", "x"])));
    }

    #[test]
    fn push_onto_a_string_is_wrong_type_and_changes_nothing() {
        let db = Db::new();
        db.set(b"name".to_vec(), b"Ada".to_vec());
        assert_eq!(
            db.push(b"name".to_vec(), words(&["a"]), Side::Right),
            Err(WrongType)
        );
        assert_eq!(db.get(b"name"), Ok(Some(b"Ada".to_vec())));
    }

    #[test]
    fn range_with_positive_indexes() {
        let db = with_list();
        assert_eq!(db.range(b"q", 0, 0), Ok(words(&["a"])));
        assert_eq!(db.range(b"q", 1, 3), Ok(words(&["b", "c", "d"])));
    }

    #[test]
    fn range_with_negative_indexes() {
        let db = with_list();
        assert_eq!(db.range(b"q", 0, -1), Ok(words(&["a", "b", "c", "d", "e"])));
        assert_eq!(db.range(b"q", -2, -1), Ok(words(&["d", "e"])));
        assert_eq!(db.range(b"q", -100, 1), Ok(words(&["a", "b"])));
    }

    #[test]
    fn range_clamps_or_empties_out_of_range_indexes() {
        let db = with_list();
        assert_eq!(db.range(b"q", 3, 100), Ok(words(&["d", "e"])));
        assert_eq!(db.range(b"q", 5, 10), Ok(vec![]));
        assert_eq!(db.range(b"q", 3, 1), Ok(vec![]));
        assert_eq!(db.range(b"q", 0, -100), Ok(vec![]));
    }

    #[test]
    fn range_of_a_missing_key_is_empty() {
        assert_eq!(Db::new().range(b"nothing", 0, -1), Ok(vec![]));
    }

    #[test]
    fn len_counts_items() {
        assert_eq!(with_list().len(b"q"), Ok(5));
        assert_eq!(Db::new().len(b"nothing"), Ok(0));
    }

    #[test]
    fn list_commands_on_a_string_are_wrong_type() {
        let db = Db::new();
        db.set(b"name".to_vec(), b"Ada".to_vec());
        assert_eq!(db.range(b"name", 0, -1), Err(WrongType));
        assert_eq!(db.len(b"name"), Err(WrongType));
    }

    #[test]
    fn get_on_a_list_is_wrong_type() {
        assert_eq!(with_list().get(b"q"), Err(WrongType));
    }

    #[test]
    fn set_replaces_a_list() {
        let db = with_list();
        db.set(b"q".to_vec(), b"now a string".to_vec());
        assert_eq!(db.get(b"q"), Ok(Some(b"now a string".to_vec())));
    }

    #[test]
    fn counts_existing_keys_including_repeats() {
        let db = with_list();
        db.set(b"a".to_vec(), b"1".to_vec());

        let keys = [
            b"a".to_vec(),
            b"missing".to_vec(),
            b"q".to_vec(),
            b"a".to_vec(),
        ];
        assert_eq!(db.count_existing(&keys), 3);
    }

    #[test]
    fn clones_share_the_same_data() {
        // Each client task gets its own clone, and they must all see one store.
        let db = Db::new();
        let other_client = db.clone();
        other_client.set(b"name".to_vec(), b"Ada".to_vec());
        assert_eq!(db.get(b"name"), Ok(Some(b"Ada".to_vec())));
    }
}
