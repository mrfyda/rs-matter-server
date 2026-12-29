//! Which clusters have an atomic write open.
//!
//! A device knows an atomic write by who writes, and every client of this server
//! writes as this controller. So one client's write would be taken into another's
//! atomic write, unless the server keeps the two apart.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

type Key = (u64, u16, u32);

#[derive(Default)]
pub struct AtomicWrites {
    /// Until when each is open. `None` while the server is at it.
    open: Arc<Mutex<BTreeMap<Key, Option<Instant>>>>,
}

impl AtomicWrites {
    /// Open one, unless one is open already.
    pub fn begin(&self, node_id: u64, endpoint: u16, cluster: u32) -> Option<AtomicWrite> {
        let mut open = self.current();
        let key = (node_id, endpoint, cluster);
        if open.contains_key(&key) {
            return None;
        }
        open.insert(key, None);
        Some(AtomicWrite {
            open: self.open.clone(),
            key,
        })
    }

    /// Whether one is open on an endpoint of a node, or on any with no endpoint.
    pub fn is_open(&self, node_id: u64, endpoint: Option<u16>, cluster: u32) -> bool {
        self.current().keys().any(|(node, on, of)| {
            *node == node_id && *of == cluster && endpoint.is_none_or(|endpoint| endpoint == *on)
        })
    }

    fn current(&self) -> std::sync::MutexGuard<'_, BTreeMap<Key, Option<Instant>>> {
        let mut open = self.open.lock().unwrap();
        open.retain(|_, until| until.is_none_or(|until| Instant::now() < until));
        open
    }
}

/// An atomic write of this server, which is over when this is dropped.
pub struct AtomicWrite {
    open: Arc<Mutex<BTreeMap<Key, Option<Instant>>>>,
    key: Key,
}

impl AtomicWrite {
    /// The device may keep it open until then, whatever the server does.
    pub fn hold_until(&self, until: Instant) {
        self.open.lock().unwrap().insert(self.key, Some(until));
    }
}

impl Drop for AtomicWrite {
    fn drop(&mut self) {
        let mut open = self.open.lock().unwrap();
        if open.get(&self.key) == Some(&None) {
            open.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn one_atomic_write_at_a_time_is_open_on_a_cluster() {
        let writes = AtomicWrites::default();
        let first = writes.begin(1, 1, 513).unwrap();
        assert!(writes.begin(1, 1, 513).is_none());
        assert!(writes.is_open(1, None, 513));
        assert!(!writes.is_open(1, Some(2), 513));
        assert!(writes.begin(1, 2, 513).is_some());
        drop(first);
        assert!(!writes.is_open(1, Some(1), 513));

        // The device was not told that it is over.
        let unanswered = writes.begin(1, 1, 513).unwrap();
        unanswered.hold_until(Instant::now() + Duration::from_millis(30));
        drop(unanswered);
        assert!(writes.is_open(1, Some(1), 513));
        std::thread::sleep(Duration::from_millis(40));
        assert!(!writes.is_open(1, Some(1), 513));
    }
}
