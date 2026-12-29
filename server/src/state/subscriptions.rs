//! What this controller is subscribed to.
//!
//! A subscription lives on the device, not here: the controller asks for one,
//! the device issues an id and then pushes `ReportData` on exchanges of its
//! own for as long as it holds it. Two parties on this side need to agree
//! about that — the actor, which establishes subscriptions, and the report
//! handler, which receives their reports — so what they agree about lives
//! here.
//!
//! **A report is only accepted for a subscription this server established.**
//! The id alone is not an identity: the Matter spec only requires it to be
//! unique per publisher, so two devices may well both pick 1. It is the
//! `(node, id)` pair that identifies a subscription, and rs-matter supplies
//! the node with every report. A report that matches nothing is disowned with
//! `InvalidSubscription`, which is how a device learns to stop reporting —
//! the case that matters being a device that still holds a subscription from
//! a previous run of this server, or from the matterjs-server installation
//! whose fabric was imported.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// A subscription this controller holds on one node.
#[derive(Clone, Copy, Debug)]
struct Entry {
    /// The id the device issued.
    subscription_id: u32,
    /// The longest the device may stay silent before it owes a report.
    max_interval: Duration,
    /// When the last report arrived; the priming report counts.
    last_report: Instant,
}

/// The subscriptions this controller holds, keyed by node.
///
/// One per node: a wildcard subscription already covers everything a node has,
/// so a second would be duplicate traffic.
#[derive(Default)]
pub struct Registry {
    entries: Mutex<BTreeMap<u64, Entry>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a subscription the device has just confirmed.
    pub fn established(&self, node_id: u64, subscription_id: u32, max_interval: Duration) {
        self.entries.lock().unwrap().insert(
            node_id,
            Entry {
                subscription_id,
                max_interval,
                last_report: Instant::now(),
            },
        );
    }

    /// Whether a report carrying this id belongs to a subscription this server
    /// established with this node.
    pub fn accepts(&self, node_id: u64, subscription_id: u32) -> bool {
        self.entries
            .lock()
            .unwrap()
            .get(&node_id)
            .is_some_and(|entry| entry.subscription_id == subscription_id)
    }

    /// Note that a node reported, which is also the liveness signal.
    pub fn note_report(&self, node_id: u64) {
        if let Some(entry) = self.entries.lock().unwrap().get_mut(&node_id) {
            entry.last_report = Instant::now();
        }
    }

    /// Whether this server has a subscription on the node, reporting or not.
    pub fn holds(&self, node_id: u64) -> bool {
        self.entries.lock().unwrap().contains_key(&node_id)
    }

    /// Whether the node has reported since `when`.
    pub fn reported_since(&self, node_id: u64, when: Instant) -> bool {
        self.entries
            .lock()
            .unwrap()
            .get(&node_id)
            .is_some_and(|entry| entry.last_report > when)
    }

    /// Forget a node's subscription — it was torn down, or the node is gone.
    pub fn forget(&self, node_id: u64) {
        self.entries.lock().unwrap().remove(&node_id);
    }

    /// Whether a node is subscribed and still reporting.
    ///
    /// A device owes a report every `max_interval` even when nothing changed,
    /// so silence for longer than [`silent_after`] means the subscription is
    /// gone — the device lost power, or dropped it to make room.
    pub fn is_live(&self, node_id: u64) -> bool {
        self.entries
            .lock()
            .unwrap()
            .get(&node_id)
            .is_some_and(|entry| entry.last_report.elapsed() < silent_after(entry.max_interval))
    }

    /// Drop every subscription that has stopped reporting, and say which.
    pub fn forget_silent(&self) -> Vec<u64> {
        let mut entries = self.entries.lock().unwrap();
        let silent: Vec<u64> = entries
            .iter()
            .filter(|(_, entry)| entry.last_report.elapsed() >= silent_after(entry.max_interval))
            .map(|(node_id, _)| *node_id)
            .collect();
        for node_id in &silent {
            entries.remove(node_id);
        }
        silent
    }

    pub fn len(&self) -> usize {
        self.entries.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// How long a silence means the subscription is gone. A report is due *at* the
/// interval and may have to be retransmitted, so some grace comes on top: 40
/// seconds, about what the reference allows, for a device that is always
/// on. The long intervals belong to sleepy devices, which retransmit slowly,
/// and those get a whole second interval.
pub(super) fn silent_after(max_interval: Duration) -> Duration {
    const GRACE: Duration = Duration::from_secs(40);
    const SHORT: Duration = Duration::from_secs(120);
    if max_interval > SHORT {
        max_interval * 2
    } else {
        max_interval + max_interval.min(GRACE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);

    #[test]
    fn a_report_is_accepted_only_for_the_node_it_was_established_with() {
        let registry = Registry::new();
        registry.established(1, 7, MINUTE);

        assert!(registry.accepts(1, 7));
        // The same id from a different node is a different subscription, and
        // ids are only unique per device — this is the collision that makes
        // the node id part of the key.
        assert!(!registry.accepts(2, 7));
        assert!(!registry.accepts(1, 8));
    }

    #[test]
    fn resubscribing_replaces_the_previous_id() {
        let registry = Registry::new();
        registry.established(1, 7, MINUTE);
        registry.established(1, 9, MINUTE);
        assert!(!registry.accepts(1, 7));
        assert!(registry.accepts(1, 9));
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn forgetting_disowns_further_reports() {
        let registry = Registry::new();
        registry.established(1, 7, MINUTE);
        registry.forget(1);
        assert!(!registry.accepts(1, 7));
        assert!(registry.is_empty());
    }

    #[test]
    fn a_node_that_has_stopped_reporting_is_not_live() {
        let registry = Registry::new();
        // Already overdue: the interval is zero, so any elapsed time is twice
        // it.
        registry.established(1, 7, Duration::ZERO);
        assert!(!registry.is_live(1));
        assert_eq!(registry.forget_silent(), vec![1]);
        assert!(registry.is_empty());

        registry.established(2, 8, MINUTE);
        assert!(registry.is_live(2));
        assert!(registry.forget_silent().is_empty());
    }

    /// One lost report is retransmitted within seconds; waiting a whole second
    /// interval only keeps an unplugged lamp looking available for longer.
    #[test]
    fn a_silent_node_is_given_up_soon_after_its_report_was_due() {
        let live_after = |silence: u64, max_interval: u64| {
            let registry = Registry::new();
            registry.entries.lock().unwrap().insert(
                1,
                Entry {
                    subscription_id: 7,
                    max_interval: Duration::from_secs(max_interval),
                    last_report: Instant::now() - Duration::from_secs(silence),
                },
            );
            let live = registry.is_live(1);
            assert_eq!(registry.forget_silent().is_empty(), live);
            live
        };
        assert!(live_after(95, 60));
        assert!(!live_after(101, 60));
        // Long intervals belong to sleepy nodes, which retransmit slowly.
        assert!(live_after(595, 300));
        assert!(!live_after(601, 300));
    }

    #[test]
    fn a_node_with_no_subscription_is_not_live() {
        let registry = Registry::new();
        assert!(!registry.is_live(1));
        assert!(!registry.accepts(1, 0));
    }
}
