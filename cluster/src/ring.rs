//! Consistent hash ring with virtual nodes.

use xxhash_rust::xxh3::xxh3_64;

/// Hash of a key (xxh3, seed 0).
pub fn key_hash(key: &[u8]) -> u64 {
    xxh3_64(key)
}

/// Position of the `i`-th virtual node of `node` on the ring.
pub fn vnode_hash(node: &str, i: u32) -> u64 {
    xxh3_64(format!("{node}#{i}").as_bytes())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ring {
    pub epoch: u64,
    /// Virtual nodes per storage node, >= 1.
    pub vnodes: u32,
    /// "host:port", in insertion order, no duplicates.
    pub nodes: Vec<String>,
    /// (position, index into nodes), sorted by position then index.
    points: Vec<(u64, u32)>,
}

impl Ring {
    pub fn new(epoch: u64, vnodes: u32, nodes: Vec<String>) -> Ring {
        let vnodes = vnodes.max(1);
        let mut deduped: Vec<String> = Vec::with_capacity(nodes.len());
        for n in nodes {
            if !deduped.contains(&n) {
                deduped.push(n);
            }
        }
        let mut points = Vec::with_capacity(deduped.len() * vnodes as usize);
        for (idx, node) in deduped.iter().enumerate() {
            for i in 0..vnodes {
                points.push((vnode_hash(node, i), idx as u32));
            }
        }
        points.sort_unstable();
        Ring { epoch, vnodes, nodes: deduped, points }
    }

    /// Index (into `nodes`) of the node owning `key`; `None` iff there are no nodes.
    pub fn owner_index(&self, key: &[u8]) -> Option<usize> {
        if self.points.is_empty() {
            return None;
        }
        let h = key_hash(key);
        let pos = self.points.partition_point(|p| p.0 < h);
        let pos = if pos == self.points.len() { 0 } else { pos };
        Some(self.points[pos].1 as usize)
    }

    pub fn owner(&self, key: &[u8]) -> Option<&str> {
        self.owner_index(key).map(|i| self.nodes[i].as_str())
    }

    /// Epoch + 1 with `addr` appended (if already present: same nodes, epoch + 1).
    pub fn with_node(&self, addr: &str) -> Ring {
        let mut nodes = self.nodes.clone();
        if !nodes.iter().any(|n| n == addr) {
            nodes.push(addr.to_string());
        }
        Ring::new(self.epoch + 1, self.vnodes, nodes)
    }

    /// Epoch + 1 with `addr` removed.
    pub fn without_node(&self, addr: &str) -> Ring {
        let nodes = self.nodes.iter().filter(|n| n.as_str() != addr).cloned().collect();
        Ring::new(self.epoch + 1, self.vnodes, nodes)
    }

    /// `[epoch, vnodes, node1, node2, ...]`
    pub fn to_args(&self) -> Vec<String> {
        let mut out = vec![self.epoch.to_string(), self.vnodes.to_string()];
        out.extend(self.nodes.iter().cloned());
        out
    }

    pub fn from_args(args: &[impl AsRef<[u8]>]) -> Result<Ring, String> {
        if args.len() < 2 {
            return Err("ring needs at least epoch and vnodes".to_string());
        }
        let text = |i: usize| -> Result<String, String> {
            String::from_utf8(args[i].as_ref().to_vec()).map_err(|_| "ring argument is not utf-8".to_string())
        };
        let epoch: u64 = text(0)?.parse().map_err(|_| "bad epoch".to_string())?;
        let vnodes: u32 = text(1)?.parse().map_err(|_| "bad vnodes".to_string())?;
        if vnodes < 1 {
            return Err("vnodes must be >= 1".to_string());
        }
        let mut nodes = Vec::new();
        for i in 2..args.len() {
            let n = text(i)?;
            if nodes.contains(&n) {
                return Err(format!("duplicate node {n}"));
            }
            nodes.push(n);
        }
        Ok(Ring::new(epoch, vnodes, nodes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addrs(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("127.0.0.1:{}", 7001 + i)).collect()
    }

    fn keys() -> Vec<String> {
        (0..10_000).map(|i| format!("key:{i}")).collect()
    }

    #[test]
    fn empty_ring_has_no_owner() {
        let r = Ring::new(1, 100, vec![]);
        assert_eq!(r.owner(b"x"), None);
        assert_eq!(r.owner_index(b"x"), None);
    }

    #[test]
    fn single_node_owns_everything() {
        let r = Ring::new(1, 10, addrs(1));
        for k in keys() {
            assert_eq!(r.owner(k.as_bytes()), Some("127.0.0.1:7001"));
        }
    }

    #[test]
    fn args_roundtrip() {
        let r = Ring::new(7, 50, addrs(3));
        let args = r.to_args();
        assert_eq!(args[0], "7");
        assert_eq!(Ring::from_args(&args).unwrap(), r);
        assert!(Ring::from_args(&["1"]).is_err());
        assert!(Ring::from_args(&["x", "1"]).is_err());
        assert!(Ring::from_args(&["1", "0"]).is_err());
        assert!(Ring::from_args(&["1", "1", "a", "a"]).is_err());
    }

    #[test]
    fn deterministic_construction() {
        let a = Ring::new(1, 100, addrs(4));
        let b = Ring::new(1, 100, addrs(4));
        assert_eq!(a, b);
        // Built by successive additions: same ownership as built at once.
        let c = Ring::new(1, 100, addrs(1)).with_node("127.0.0.1:7002").with_node("127.0.0.1:7003").with_node("127.0.0.1:7004");
        assert_eq!(c.nodes, a.nodes);
        assert_eq!(c.epoch, 4);
        // Node order does not change who owns a key.
        let mut rev = addrs(4);
        rev.reverse();
        let d = Ring::new(1, 100, rev);
        for k in keys() {
            assert_eq!(a.owner(k.as_bytes()), d.owner(k.as_bytes()));
        }
    }

    #[test]
    fn adding_a_node_only_moves_keys_to_it() {
        let before = Ring::new(1, 100, addrs(5));
        let new = "127.0.0.1:7006";
        let after = before.with_node(new);
        assert_eq!(after.epoch, 2);
        let mut moved = 0;
        for k in keys() {
            let (o, n) = (before.owner(k.as_bytes()).unwrap(), after.owner(k.as_bytes()).unwrap());
            if o != n {
                assert_eq!(n, new);
                moved += 1;
            }
        }
        assert!(moved > 0);
        assert_eq!(before.with_node("127.0.0.1:7001").nodes, before.nodes);
    }

    #[test]
    fn removing_a_node_only_moves_its_keys() {
        let before = Ring::new(1, 100, addrs(5));
        let gone = "127.0.0.1:7001";
        let after = before.without_node(gone);
        assert_eq!(after.nodes.len(), 4);
        for k in keys() {
            let (o, n) = (before.owner(k.as_bytes()).unwrap(), after.owner(k.as_bytes()).unwrap());
            if o != gone {
                assert_eq!(o, n);
            } else {
                assert_ne!(n, gone);
            }
        }
    }
}
