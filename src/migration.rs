//! The pieces of a membership change that don't depend on the network:
//! which stretches of the ring move, how far a source has got, and the
//! `IMPORT` message that carries keys. The protocol itself is described in
//! `docs/migration.md`; `node.rs` and `coordinator.rs` carry it out.

use crate::db::{Entry, Value};
use crate::ring::Ring;
use std::collections::VecDeque;

/// How far around the ring a source has got, starting from position 0.
///
/// `Below(p)`: every moving key at a position below `p` has left the source.
/// `End`: every moving key has left. (A plain `u64` can't say this: a key can
/// sit at `u64::MAX`, so "below u64::MAX" isn't the whole ring.)
///
/// The order is the order a source moves in: `Below(0) < Below(1) < ... < End`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Cursor {
    Below(u64),
    End,
}

impl Cursor {
    pub const START: Cursor = Cursor::Below(0);

    /// The cursor just past `position`.
    pub fn after(position: u64) -> Cursor {
        position.checked_add(1).map_or(Cursor::End, Cursor::Below)
    }

    /// Whether the key at `position` has passed this cursor.
    pub fn has_passed(self, position: u64) -> bool {
        Cursor::Below(position) < self
    }

    fn to_word(self) -> Vec<u8> {
        match self {
            Cursor::Below(position) => position.to_string().into_bytes(),
            Cursor::End => b"end".to_vec(),
        }
    }

    fn from_word(word: &[u8]) -> Option<Cursor> {
        if word == b"end" {
            return Some(Cursor::End);
        }
        std::str::from_utf8(word)
            .ok()?
            .parse()
            .ok()
            .map(Cursor::Below)
    }
}

/// A stretch of the ring, positions `first..=last`, whose keys move from
/// `from` to `to`.
#[derive(Debug, Clone, PartialEq)]
pub struct Move {
    pub first: u64,
    pub last: u64,
    pub from: String,
    pub to: String,
}

impl Move {
    pub fn contains(&self, position: u64) -> bool {
        (self.first..=self.last).contains(&position)
    }
}

/// Every stretch of the ring whose owner differs between `old` and `new`, in
/// ring order. Every process works this out for itself from the two rings,
/// so no lists of keys are ever sent around.
///
/// Between two neighbouring points (of either ring) both owners stay the
/// same, so it is enough to look at one position in each of those pieces.
pub fn moves(old: &Ring, new: &Ring) -> Vec<Move> {
    let mut cuts: Vec<u64> = old.points().chain(new.points()).collect();
    cuts.sort_unstable();
    cuts.dedup();

    // The pieces are 0..=c0, c0+1..=c1, ..., and then up to the top.
    let mut pieces = Vec::new();
    let mut first = Some(0u64);
    for &cut in &cuts {
        if let Some(start) = first {
            pieces.push((start, cut));
        }
        first = cut.checked_add(1);
    }
    if let Some(start) = first {
        pieces.push((start, u64::MAX));
    }

    let mut moves: Vec<Move> = Vec::new();
    for (first, last) in pieces {
        let (Some(from), Some(to)) = (old.owner_at(last), new.owner_at(last)) else {
            continue; // one ring is empty: there's nobody to move from or to
        };
        if from == to {
            continue;
        }
        // Join it to the previous stretch if that one runs straight into it
        // between the same two nodes.
        match moves.last_mut() {
            Some(previous)
                if previous.last.checked_add(1) == Some(first)
                    && previous.from == from
                    && previous.to == to =>
            {
                previous.last = last;
            }
            _ => moves.push(Move {
                first,
                last,
                from: from.to_string(),
                to: to.to_string(),
            }),
        }
    }
    moves
}

/// `CLUSTER IMPORT <source> <below> [<key> <value>]...`: a source handing
/// a destination some of its keys. After storing them, the destination has
/// everything `source` sends it from below `below`.
///
/// A string value is sent as `S <bytes>`, a list as `L <count> <item>...`.
#[derive(Debug, Clone, PartialEq)]
pub struct Import {
    pub source: String,
    pub below: Cursor,
    pub entries: Vec<Entry>,
}

impl Import {
    /// The words after `CLUSTER IMPORT`.
    pub fn to_words(&self) -> Vec<Vec<u8>> {
        import_words(&self.source, self.below, &self.entries)
    }

    /// Reads back what `to_words` wrote.
    pub fn from_words(words: &[Vec<u8>]) -> Result<Import, String> {
        let [source, below, rest @ ..] = words else {
            return Err("IMPORT needs a source and a cursor".into());
        };
        let source = String::from_utf8(source.clone()).map_err(|_| "the source is not text")?;
        let below = Cursor::from_word(below).ok_or("the cursor is not a number or 'end'")?;

        let mut rest: &[Vec<u8>] = rest;
        let mut entries = Vec::new();
        while let [key, kind, after @ ..] = rest {
            let value = match kind.as_slice() {
                b"S" => {
                    let [bytes, after @ ..] = after else {
                        return Err("a string value is missing".into());
                    };
                    rest = after;
                    Value::String(bytes.clone())
                }
                b"L" => {
                    let [count, after @ ..] = after else {
                        return Err("a list length is missing".into());
                    };
                    let count: usize = std::str::from_utf8(count)
                        .ok()
                        .and_then(|count| count.parse().ok())
                        .ok_or("a list length is not a number")?;
                    if after.len() < count {
                        return Err("a list is missing items".into());
                    }
                    let (items, after) = after.split_at(count);
                    rest = after;
                    Value::List(items.iter().cloned().collect::<VecDeque<_>>())
                }
                _ => return Err("a value kind is not S or L".into()),
            };
            entries.push((key.clone(), value));
        }
        if !rest.is_empty() {
            return Err("a key has no value".into());
        }
        Ok(Import {
            source,
            below,
            entries,
        })
    }
}

/// The words after `CLUSTER IMPORT`, without copying `entries` into an
/// `Import` first.
pub fn import_words(source: &str, below: Cursor, entries: &[Entry]) -> Vec<Vec<u8>> {
    let mut words = vec![source.as_bytes().to_vec(), below.to_word()];
    for (key, value) in entries {
        words.push(key.clone());
        match value {
            Value::String(bytes) => {
                words.push(b"S".to_vec());
                words.push(bytes.clone());
            }
            Value::List(items) => {
                words.push(b"L".to_vec());
                words.push(items.len().to_string().into_bytes());
                words.extend(items.iter().cloned());
            }
        }
    }
    words
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring::key_position;

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";
    const C: &str = "127.0.0.1:7003";
    const N: &str = "127.0.0.1:7004";

    /// Checks `moves` against the rings, one key at a time.
    fn check_against_owners(old: &Ring, new: &Ring) -> Vec<Move> {
        let moves = moves(old, new);
        for i in 0..20_000 {
            let key = format!("key:{i}");
            let position = key_position(key.as_bytes());
            let (from, to) = (old.owner_at(position), new.owner_at(position));
            let found: Vec<&Move> = moves.iter().filter(|m| m.contains(position)).collect();
            if from == to {
                assert!(found.is_empty(), "{key} doesn't move but is in {found:?}");
            } else {
                assert_eq!(found.len(), 1, "{key} should be in exactly one move");
                assert_eq!(Some(found[0].from.as_str()), from);
                assert_eq!(Some(found[0].to.as_str()), to);
            }
        }
        // In order, not overlapping, and joined where they can be.
        for pair in moves.windows(2) {
            assert!(pair[0].last < pair[1].first);
            let touching = pair[0].last + 1 == pair[1].first;
            assert!(!(touching && pair[0].from == pair[1].from && pair[0].to == pair[1].to));
        }
        moves
    }

    #[test]
    fn adding_a_node_moves_stretches_onto_it_only() {
        let old = Ring::new([A, B, C], 50);
        let moves = check_against_owners(&old, &old.with_node(N));
        assert!(moves.iter().all(|m| m.to == N));
        // Every old node gives up something (with 50 points each, surely).
        for node in [A, B, C] {
            assert!(moves.iter().any(|m| m.from == node));
        }
    }

    #[test]
    fn removing_a_node_moves_its_stretches_only() {
        let old = Ring::new([A, B, C, N], 50);
        let moves = check_against_owners(&old, &old.without_node(N));
        assert!(moves.iter().all(|m| m.from == N));
        assert!(moves.iter().all(|m| m.to != N));
    }

    #[test]
    fn the_top_and_bottom_of_the_ring_are_covered() {
        // Positions near the points and at both ends of the ring, where an
        // off-by-one or a missed wrap-around would show up. Several pairs of
        // names, so that sometimes the new point is below the old one and the
        // moving stretch wraps around past the top.
        for other in ["b:1", "b:2", "b:3", "b:4", "b:5", "b:6"] {
            let old = Ring::new([A], 1);
            let new = old.with_node(other);
            let moves = moves(&old, &new);
            let mut positions = vec![0, 1, u64::MAX - 1, u64::MAX];
            for point in new.points() {
                positions.extend([point.wrapping_sub(1), point, point.wrapping_add(1)]);
            }
            for position in positions {
                let moving = moves.iter().any(|m| m.contains(position));
                assert_eq!(moving, new.owner_at(position) == Some(other), "{position}");
            }
        }
    }

    #[test]
    fn nothing_moves_between_identical_or_empty_rings() {
        let ring = Ring::new([A, B], 10);
        assert!(moves(&ring, &ring).is_empty());
        let empty = Ring::new(Vec::<String>::new(), 10);
        assert!(moves(&empty, &ring).is_empty());
    }

    #[test]
    fn cursors_go_in_ring_order() {
        assert!(Cursor::START < Cursor::Below(5));
        assert!(Cursor::Below(u64::MAX) < Cursor::End);
        assert_eq!(Cursor::after(4), Cursor::Below(5));
        assert_eq!(Cursor::after(u64::MAX), Cursor::End);
        assert!(Cursor::Below(5).has_passed(4));
        assert!(!Cursor::Below(5).has_passed(5));
        assert!(Cursor::End.has_passed(u64::MAX));
        assert!(!Cursor::START.has_passed(0));
    }

    #[test]
    fn an_import_survives_the_round_trip() {
        let list = Value::List(VecDeque::from([b"a".to_vec(), b"".to_vec()]));
        let empty_list = Value::List(VecDeque::new());
        for below in [Cursor::Below(42), Cursor::End] {
            let import = Import {
                source: A.into(),
                below,
                entries: vec![
                    (b"name".to_vec(), Value::String(b"Ada".to_vec())),
                    (b"q".to_vec(), list.clone()),
                    (b"L".to_vec(), empty_list.clone()),
                    (b"".to_vec(), Value::String(b"S".to_vec())),
                ],
            };
            assert_eq!(Import::from_words(&import.to_words()), Ok(import));
        }
    }

    #[test]
    fn bad_imports_are_rejected() {
        let words = |items: &[&str]| -> Vec<Vec<u8>> {
            items.iter().map(|w| w.as_bytes().to_vec()).collect()
        };
        for bad in [
            &[A][..],
            &[A, "x"],
            &[A, "end", "k"],
            &[A, "end", "k", "S"],
            &[A, "end", "k", "X", "v"],
            &[A, "end", "k", "L", "2", "a"],
            &[A, "end", "k", "L", "two"],
        ] {
            assert!(Import::from_words(&words(bad)).is_err(), "{bad:?}");
        }
    }
}
