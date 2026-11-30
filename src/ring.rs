//! The consistent-hash ring that decides which storage node owns a key.
//!
//! Picture the numbers 0..=u64::MAX bent into a circle. Each storage node is
//! placed at many points on it (its *virtual nodes*). A key is hashed to a
//! point too, and its owner is the node at the first point at or after it,
//! going clockwise (wrapping around past the top).
//!
//! Every process (coordinator, routers, nodes) must compute exactly the same
//! ring from the same inputs, so everything here is deterministic: the ring
//! depends only on the set of node addresses and the number of virtual nodes
//! per node. That also means a ring is sent over the network as just those
//! two things; each side rebuilds the points itself.

use std::collections::BTreeSet;
use xxhash_rust::xxh3::xxh3_64;

/// Where a key sits on the ring: the 64-bit xxh3 hash of its raw bytes, with
/// seed 0. (The spec fixes this so everyone's experiments are comparable.)
pub fn key_position(key: &[u8]) -> u64 {
    xxh3_64(key)
}

/// Where virtual node number `index` of `node` sits on the ring.
///
/// We hash the text `"<node>#<index>"`, e.g. `"127.0.0.1:7001#42"`.
/// It must not depend on anything else (like a random seed), or two
/// processes would disagree about who owns a key.
fn vnode_position(node: &str, index: u32) -> u64 {
    xxh3_64(format!("{node}#{index}").as_bytes())
}

/// A ring built from a set of storage nodes. It never changes: adding or
/// removing a node gives a new ring (see `with_node` and `without_node`).
#[derive(Debug, Clone, PartialEq)]
pub struct Ring {
    /// How many points each node gets on the ring.
    vnodes: u32,
    /// The storage nodes' addresses (`host:port`), sorted.
    nodes: BTreeSet<String>,
    /// Every virtual node as (position, index into `node_list`), sorted by position.
    points: Vec<(u64, usize)>,
    /// `nodes` as a list, so `points` can refer to a node by its index.
    node_list: Vec<String>,
}

impl Ring {
    /// Builds the ring for `nodes`, giving each one `vnodes` points.
    ///
    /// Panics if `vnodes` is 0: a node with no points would own nothing.
    pub fn new<I, S>(nodes: I, vnodes: u32) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        assert!(vnodes > 0, "each node needs at least one virtual node");
        let nodes: BTreeSet<String> = nodes.into_iter().map(Into::into).collect();
        let node_list: Vec<String> = nodes.iter().cloned().collect();

        let mut points: Vec<(u64, usize)> = node_list
            .iter()
            .enumerate()
            .flat_map(|(n, node)| (0..vnodes).map(move |i| (vnode_position(node, i), n)))
            .collect();
        // Sorting by (position, node index) means that if two virtual nodes ever
        // land on the same position, every process keeps the same one: the node
        // whose address sorts first. (With 64-bit hashes this is very unlikely.)
        points.sort_unstable();
        points.dedup_by_key(|(position, _)| *position);

        Self {
            vnodes,
            nodes,
            points,
            node_list,
        }
    }

    /// The node that owns `key`, or `None` if the ring has no nodes.
    pub fn owner(&self, key: &[u8]) -> Option<&str> {
        self.owner_at(key_position(key))
    }

    /// The node that owns `position`: the node at the first point at or after
    /// it, wrapping around.
    pub fn owner_at(&self, position: u64) -> Option<&str> {
        let first_at_or_after = self.points.partition_point(|&(p, _)| p < position);
        let (_, node) = self
            .points
            .get(first_at_or_after)
            .or_else(|| self.points.first())?; // past the last point: wrap around
        Some(&self.node_list[*node])
    }

    /// The same ring with `node` added.
    pub fn with_node(&self, node: &str) -> Ring {
        let nodes = self.nodes.iter().map(String::as_str).chain([node]);
        Ring::new(nodes, self.vnodes)
    }

    /// The same ring with `node` taken out.
    pub fn without_node(&self, node: &str) -> Ring {
        let nodes = self.nodes.iter().filter(|n| *n != node);
        Ring::new(nodes.cloned(), self.vnodes)
    }

    /// Where the virtual nodes sit, in order around the ring.
    pub fn points(&self) -> impl Iterator<Item = u64> + '_ {
        self.points.iter().map(|&(position, _)| position)
    }

    pub fn contains(&self, node: &str) -> bool {
        self.nodes.contains(node)
    }

    /// The storage nodes' addresses, sorted.
    pub fn nodes(&self) -> impl Iterator<Item = &str> {
        self.nodes.iter().map(String::as_str)
    }

    pub fn vnodes(&self) -> u32 {
        self.vnodes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";
    const C: &str = "127.0.0.1:7003";
    const D: &str = "127.0.0.1:7004";

    fn keys(count: usize) -> Vec<Vec<u8>> {
        (0..count)
            .map(|i| format!("key:{i}").into_bytes())
            .collect()
    }

    /// How many of `keys` each node owns.
    fn counts(ring: &Ring, keys: &[Vec<u8>]) -> HashMap<String, usize> {
        let mut counts = HashMap::new();
        for key in keys {
            *counts
                .entry(ring.owner(key).unwrap().to_string())
                .or_default() += 1;
        }
        counts
    }

    #[test]
    fn key_position_is_xxh3_64_with_seed_0() {
        // The published XXH3-64 value of the empty input with seed 0.
        assert_eq!(key_position(b""), 0x2D06800538D394C2);
    }

    #[test]
    fn an_empty_ring_has_no_owner() {
        let ring = Ring::new(Vec::<String>::new(), 10);
        assert_eq!(ring.owner(b"anything"), None);
    }

    #[test]
    fn a_single_node_owns_every_key() {
        let ring = Ring::new([A], 10);
        assert!(keys(1000).iter().all(|key| ring.owner(key) == Some(A)));
    }

    #[test]
    fn each_node_gets_vnodes_points() {
        let ring = Ring::new([A, B, C], 100);
        assert_eq!(ring.points.len(), 300);
    }

    #[test]
    #[should_panic(expected = "at least one virtual node")]
    fn zero_vnodes_is_rejected() {
        Ring::new([A], 0);
    }

    #[test]
    fn the_order_nodes_are_given_in_does_not_matter() {
        // Different processes may learn about the nodes in a different order.
        assert_eq!(Ring::new([A, B, C], 50), Ring::new([C, A, B], 50));
    }

    #[test]
    fn positions_past_the_last_point_wrap_around_to_the_first() {
        let ring = Ring::new([A, B, C], 10);
        let (first_position, first_node) = ring.points[0];
        let first_owner = Some(ring.node_list[first_node].as_str());

        assert_eq!(ring.owner_at(u64::MAX), first_owner);
        assert_eq!(ring.owner_at(0), first_owner);
        assert_eq!(ring.owner_at(first_position), first_owner);
    }

    #[test]
    fn a_key_on_a_point_belongs_to_that_point() {
        let ring = Ring::new([A, B, C], 10);
        for &(position, node) in &ring.points {
            assert_eq!(ring.owner_at(position), Some(ring.node_list[node].as_str()));
        }
    }

    #[test]
    fn adding_a_node_only_moves_keys_onto_it() {
        let before = Ring::new([A, B, C], 100);
        let after = before.with_node(D);
        let keys = keys(10_000);

        let mut moved = 0;
        for key in &keys {
            let (old, new) = (before.owner(key).unwrap(), after.owner(key).unwrap());
            if old != new {
                assert_eq!(new, D, "a key moved between two old nodes");
                moved += 1;
            }
        }
        // Ideally 1/4 of the keys move. Allow some slack for randomness.
        assert!((1500..3500).contains(&moved), "{moved} keys moved");
    }

    #[test]
    fn removing_a_node_only_moves_its_own_keys() {
        let before = Ring::new([A, B, C, D], 100);
        let after = before.without_node(D);
        assert!(!after.contains(D));

        for key in keys(10_000) {
            let (old, new) = (before.owner(&key).unwrap(), after.owner(&key).unwrap());
            if old != D {
                assert_eq!(old, new, "a key that wasn't on the removed node moved");
            }
        }
    }

    #[test]
    fn adding_then_removing_a_node_gives_back_the_same_ring() {
        let ring = Ring::new([A, B, C], 20);
        assert_eq!(ring.with_node(D).without_node(D), ring);
    }

    #[test]
    fn many_vnodes_spread_keys_fairly_evenly() {
        let ring = Ring::new([A, B, C, D], 200);
        let counts = counts(&ring, &keys(40_000));
        assert_eq!(counts.len(), 4);
        // Each node should get roughly 10,000 keys.
        for (node, count) in counts {
            assert!((7_000..13_000).contains(&count), "{node} got {count} keys");
        }
    }
}
