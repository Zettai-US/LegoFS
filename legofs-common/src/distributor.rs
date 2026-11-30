use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

pub trait Distributor: Send + Sync {
    fn locate_data(&self, path: &str) -> HostID;
}

pub type HostID = usize;

/// Plain modulo distribution. Cheap and stable as long as `host_num` is fixed
/// for the life of the cluster. Adding or removing a server reshuffles
/// essentially every path; use [`ConsistentHashDistributor`] when the cluster
/// membership can change.
pub struct SimpleHashDistributor {
    pub host_num: usize,
}

impl SimpleHashDistributor {
    pub fn new(host_num: usize) -> Self {
        SimpleHashDistributor { host_num }
    }
}

impl Distributor for SimpleHashDistributor {
    fn locate_data(&self, path: &str) -> HostID {
        let mut hasher = DefaultHasher::new();
        path.hash(&mut hasher);
        hasher.finish() as usize % self.host_num
    }
}

/// Ring-based consistent hashing. Each physical host gets `virtual_nodes`
/// points on a 64-bit ring; a path hashes to the next point clockwise.
/// Adding or removing a host moves on average `1/N` of the keys instead of
/// `(N-1)/N`.
pub struct ConsistentHashDistributor {
    ring: Vec<(u64, usize)>,
}

impl ConsistentHashDistributor {
    pub fn new(host_num: usize, virtual_nodes: usize) -> Self {
        let mut ring = Vec::with_capacity(host_num * virtual_nodes);
        for host in 0..host_num {
            for vn in 0..virtual_nodes {
                let mut h = DefaultHasher::new();
                ("legofs-host", host, vn).hash(&mut h);
                ring.push((h.finish(), host));
            }
        }
        ring.sort_by_key(|p| p.0);
        Self { ring }
    }

    pub fn with_default_replication(host_num: usize) -> Self {
        Self::new(host_num, 128)
    }
}

impl Distributor for ConsistentHashDistributor {
    fn locate_data(&self, path: &str) -> HostID {
        if self.ring.is_empty() {
            return 0;
        }
        let mut h = DefaultHasher::new();
        path.hash(&mut h);
        let key = h.finish();
        let idx = match self.ring.binary_search_by_key(&key, |p| p.0) {
            Ok(i) => i,
            Err(i) => {
                if i == self.ring.len() {
                    0
                } else {
                    i
                }
            }
        };
        self.ring[idx].1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consistent_hash_is_stable() {
        let d = ConsistentHashDistributor::with_default_replication(4);
        let path = "/big/long/path/to/some/file.bin";
        let first = d.locate_data(path);
        for _ in 0..1000 {
            assert_eq!(first, d.locate_data(path));
        }
    }

    #[test]
    fn consistent_hash_redistribution_is_bounded() {
        let path_count = 10_000;
        let d4 = ConsistentHashDistributor::with_default_replication(4);
        let d5 = ConsistentHashDistributor::with_default_replication(5);
        let mut moved = 0usize;
        for i in 0..path_count {
            let p = format!("/files/{i}");
            if d4.locate_data(&p) != d5.locate_data(&p) {
                moved += 1;
            }
        }
        // With ideal virtual nodes ~1/5 of keys move (i.e. 20%). Allow up
        // to 40% to absorb hash collisions on small samples.
        assert!(
            moved < path_count * 4 / 10,
            "moved {} of {}",
            moved,
            path_count
        );
    }
}
