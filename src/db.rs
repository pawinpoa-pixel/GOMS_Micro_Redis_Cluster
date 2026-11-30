//! The data one storage node holds.
//!
//! This is a plain map with no lock of its own: the node (`node.rs`) keeps
//! it behind one lock together with the node's view of the ring, so that a
//! command's ownership check and the command itself happen at one instant.
//!
//! Keys are kept in ring order: sorted by their position on the ring, then
//! by the key itself (two different keys can share a position only if their
//! 64-bit hashes collide). So the keys in any stretch of the ring can be found
//! and taken out without looking at the rest, which is what moving keys to a
//! new node needs (see `docs/migration.md`).

use crate::ring::key_position;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;

/// What a key holds. Our commands use two kinds of value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// Made by SET, read by GET.
    String(Vec<u8>),
    /// Made by RPUSH / LPUSH. A `VecDeque` is fast to add to at both ends.
    List(VecDeque<Vec<u8>>),
}

impl Value {
    /// Roughly how many bytes the value takes up.
    pub fn size(&self) -> usize {
        match self {
            Value::String(bytes) => bytes.len(),
            Value::List(items) => items.iter().map(Vec::len).sum(),
        }
    }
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

/// A key and its value, as taken out of one database and stored in another.
pub type Entry = (Vec<u8>, Value);

/// How much more `Db::take` may take: it stops once either runs out.
#[derive(Debug, Clone, Copy)]
pub struct Budget {
    pub keys: usize,
    pub bytes: usize,
}

impl Budget {
    fn spent(&self) -> bool {
        self.keys == 0 || self.bytes == 0
    }

    fn charge(&mut self, key: &[u8], value: &Value) {
        self.keys = self.keys.saturating_sub(1);
        self.bytes = self.bytes.saturating_sub(key.len() + value.size());
    }
}

#[derive(Debug, Default)]
pub struct Db {
    /// Keyed by (position on the ring, key).
    entries: BTreeMap<(u64, Vec<u8>), Value>,
}

/// The smallest map key at `position`: every key there sorts after it.
/// (An empty `Vec` doesn't allocate, so this is free.)
fn start_of(position: u64) -> (u64, Vec<u8>) {
    (position, Vec::new())
}

impl Db {
    pub fn new() -> Self {
        Self::default()
    }

    /// The value at `key`, if any.
    ///
    /// A `BTreeMap` can't look up `(u64, Vec<u8>)` by a borrowed `&[u8]`, so
    /// instead of copying the key we look at the keys stored at its position
    /// (almost always none or one) and pick the one that matches.
    fn find(&self, key: &[u8]) -> Option<&Value> {
        let position = key_position(key);
        self.entries
            .range(start_of(position)..)
            .take_while(|((at, _), _)| *at == position)
            .find(|((_, stored), _)| stored == key)
            .map(|(_, value)| value)
    }

    /// The string stored at `key`. Fails if `key` holds a list.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        match self.find(key) {
            None => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    /// Stores a string at `key`, replacing whatever was there (even a list).
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.insert(key, Value::String(value));
    }

    /// Stores `value` at `key`, replacing whatever was there.
    pub fn insert(&mut self, key: Vec<u8>, value: Value) {
        self.entries.insert((key_position(&key), key), value);
    }

    /// Adds `values` one by one to the `side` end of the list at `key`,
    /// creating the list if needed. Returns the list's new length.
    /// Fails if `key` holds a string.
    ///
    /// Pushing one by one to the left reverses the order, like real Redis:
    /// LPUSH list a b c gives the list [c, b, a].
    pub fn push(
        &mut self,
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
        side: Side,
    ) -> Result<usize, WrongType> {
        let value = self
            .entries
            .entry((key_position(&key), key))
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
        let list = match self.find(key) {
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
        match self.find(key) {
            None => Ok(0),
            Some(Value::String(_)) => Err(WrongType),
            Some(Value::List(list)) => Ok(list.len()),
        }
    }

    /// How many keys the database holds (for `cluster-ctl status`).
    pub fn key_count(&self) -> usize {
        self.entries.len()
    }

    /// Counts how many of `keys` exist. A key listed twice counts twice.
    pub fn count_existing(&self, keys: &[Vec<u8>]) -> usize {
        keys.iter().filter(|key| self.find(key).is_some()).count()
    }

    /// Takes out the entries at positions `from..=to`, in ring order, while
    /// `budget` lasts. All the entries at one position are taken together,
    /// even if that overspends the budget a little, so a position is never
    /// half taken.
    ///
    /// Returns the entries, and the position it stopped before if the budget
    /// ran out first (`None` if it took everything in the range). Takes time
    /// in proportion to what it takes, not to the size of the database.
    pub fn take(&mut self, from: u64, to: u64, budget: &mut Budget) -> (Vec<Entry>, Option<u64>) {
        // First find where to stop, without changing anything...
        let mut stopped_before = None;
        let mut last = None;
        for ((position, key), value) in self.entries.range(start_of(from)..) {
            if *position > to {
                break;
            }
            if last != Some(*position) {
                if budget.spent() {
                    stopped_before = Some(*position);
                    break;
                }
                last = Some(*position);
            }
            budget.charge(key, value);
        }

        // ...then take out everything before that.
        let end = match stopped_before.or_else(|| to.checked_add(1)) {
            Some(end) => Bound::Excluded(start_of(end)),
            None => Bound::Unbounded, // `to` is the very top of the ring
        };
        let taken = self
            .entries
            .extract_if((Bound::Included(start_of(from)), end), |_, _| true)
            .map(|((_, key), value)| (key, value))
            .collect();
        (taken, stopped_before)
    }

    /// Stores `value` as if `key` were at `position` (for testing keys that
    /// share a position, which real hashes almost never produce).
    #[cfg(test)]
    fn insert_at(&mut self, position: u64, key: &str, value: &str) {
        let value = Value::String(value.as_bytes().to_vec());
        self.entries
            .insert((position, key.as_bytes().to_vec()), value);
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
        let mut db = Db::new();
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
        let mut db = Db::new();
        db.set(b"name".to_vec(), b"Ada".to_vec());
        assert_eq!(db.get(b"name"), Ok(Some(b"Ada".to_vec())));
    }

    #[test]
    fn set_overwrites_the_old_value() {
        let mut db = Db::new();
        db.set(b"name".to_vec(), b"Ada".to_vec());
        db.set(b"name".to_vec(), b"Grace".to_vec());
        assert_eq!(db.get(b"name"), Ok(Some(b"Grace".to_vec())));
    }

    #[test]
    fn rpush_adds_to_the_back_and_returns_the_length() {
        let mut db = Db::new();
        assert_eq!(
            db.push(b"q".to_vec(), words(&["a", "b"]), Side::Right),
            Ok(2)
        );
        assert_eq!(db.push(b"q".to_vec(), words(&["c"]), Side::Right), Ok(3));
        assert_eq!(db.range(b"q", 0, -1), Ok(words(&["a", "b", "c"])));
    }

    #[test]
    fn lpush_adds_to_the_front_one_by_one() {
        let mut db = Db::new();
        db.push(b"q".to_vec(), words(&["x"]), Side::Right).unwrap();
        assert_eq!(
            db.push(b"q".to_vec(), words(&["a", "b", "c"]), Side::Left),
            Ok(4)
        );
        assert_eq!(db.range(b"q", 0, -1), Ok(words(&["c", "b", "a", "x"])));
    }

    #[test]
    fn push_onto_a_string_is_wrong_type_and_changes_nothing() {
        let mut db = Db::new();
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
        let mut db = Db::new();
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
        let mut db = with_list();
        db.set(b"q".to_vec(), b"now a string".to_vec());
        assert_eq!(db.get(b"q"), Ok(Some(b"now a string".to_vec())));
    }

    #[test]
    fn counts_existing_keys_including_repeats() {
        let mut db = with_list();
        db.set(b"a".to_vec(), b"1".to_vec());

        let keys = [
            b"a".to_vec(),
            b"missing".to_vec(),
            b"q".to_vec(),
            b"a".to_vec(),
        ];
        assert_eq!(db.count_existing(&keys), 3);
    }

    fn budget(keys: usize) -> Budget {
        Budget {
            keys,
            bytes: usize::MAX,
        }
    }

    fn taken_keys(entries: &[Entry]) -> Vec<&str> {
        entries
            .iter()
            .map(|(key, _)| std::str::from_utf8(key).unwrap())
            .collect()
    }

    #[test]
    fn keys_are_found_by_their_own_position() {
        let mut db = Db::new();
        for i in 0..1000 {
            db.set(format!("key:{i}").into_bytes(), format!("{i}").into_bytes());
        }
        for i in 0..1000 {
            let value = db.get(format!("key:{i}").as_bytes());
            assert_eq!(value, Ok(Some(format!("{i}").into_bytes())));
        }
        assert_eq!(db.key_count(), 1000);
    }

    #[test]
    fn take_takes_only_the_given_stretch_in_order() {
        let mut db = Db::new();
        for (position, key) in [(5, "a"), (10, "b"), (20, "c"), (30, "d")] {
            db.insert_at(position, key, "v");
        }
        let (taken, stopped) = db.take(10, 20, &mut budget(100));
        assert_eq!(taken_keys(&taken), ["b", "c"]);
        assert_eq!(stopped, None);
        assert_eq!(db.key_count(), 2);
        // Positions are inclusive at both ends, including the very top.
        db.insert_at(u64::MAX, "top", "v");
        let (taken, _) = db.take(31, u64::MAX, &mut budget(100));
        assert_eq!(taken_keys(&taken), ["top"]);
    }

    #[test]
    fn take_stops_when_the_budget_runs_out() {
        let mut db = Db::new();
        for (position, key) in [(1, "a"), (2, "b"), (3, "c")] {
            db.insert_at(position, key, "v");
        }
        let mut budget = budget(2);
        let (taken, stopped) = db.take(0, 100, &mut budget);
        assert_eq!(taken_keys(&taken), ["a", "b"]);
        assert_eq!(stopped, Some(3));
        // A spent budget takes nothing more, and says where it stopped.
        let (taken, stopped) = db.take(3, 100, &mut budget);
        assert!(taken.is_empty());
        assert_eq!(stopped, Some(3));
    }

    #[test]
    fn take_never_splits_the_keys_at_one_position() {
        let mut db = Db::new();
        for (position, key) in [(1, "a"), (2, "b1"), (2, "b2"), (2, "b3"), (3, "c")] {
            db.insert_at(position, key, "v");
        }
        let (taken, stopped) = db.take(0, 100, &mut budget(2));
        assert_eq!(taken_keys(&taken), ["a", "b1", "b2", "b3"]);
        assert_eq!(stopped, Some(3));
    }

    #[test]
    fn take_counts_bytes_too() {
        let mut db = Db::new();
        db.insert_at(1, "a", &"x".repeat(1000));
        db.insert_at(2, "b", "small");
        let mut budget = Budget {
            keys: 100,
            bytes: 500,
        };
        // The first entry alone is over budget, but is still taken: a batch
        // always makes progress.
        let (taken, stopped) = db.take(0, 100, &mut budget);
        assert_eq!(taken_keys(&taken), ["a"]);
        assert_eq!(stopped, Some(2));
    }
}
