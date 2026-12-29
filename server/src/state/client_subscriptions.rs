//! Subscriptions that clients open with `subscribe`.
//!
//! Each belongs to the connection that opened it, which alone gets its reports.
//! The server's own are in [`super::subscriptions`].

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::matter::read::Report;
use crate::protocol::events::{Event, Stream};

use super::subscriptions::silent_after;

struct Entry {
    connection_id: u64,
    max_interval: Duration,
    last_report: Instant,
    /// Whether what it reports is what the node data has.
    fabric_filtered: bool,
}

#[derive(Default)]
struct Inner {
    /// By node and the id that the node gave it.
    entries: BTreeMap<(u64, u32), Entry>,
    /// How many are being opened on a node. A device may report on one before
    /// the server knows its id.
    opening: BTreeMap<u64, usize>,
    early: Vec<(u64, u32, Report)>,
}

#[derive(Default)]
pub struct ClientSubscriptions {
    inner: Mutex<Inner>,
}

/// A `subscribe` that is under way.
pub struct Opening<'a> {
    subscriptions: &'a ClientSubscriptions,
    node_id: u64,
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        let mut inner = self.subscriptions.inner.lock().unwrap();
        let left = inner.opening.get(&self.node_id).copied().unwrap_or(1) - 1;
        if left == 0 {
            inner.opening.remove(&self.node_id);
            inner.early.retain(|(node_id, ..)| *node_id != self.node_id);
        } else {
            inner.opening.insert(self.node_id, left);
        }
    }
}

/// What to do with a report.
pub struct Received {
    pub event: Event,
    pub fabric_filtered: bool,
}

impl ClientSubscriptions {
    pub fn opening(&self, node_id: u64) -> Opening<'_> {
        let mut inner = self.inner.lock().unwrap();
        *inner.opening.entry(node_id).or_default() += 1;
        Opening {
            subscriptions: self,
            node_id,
        }
    }

    /// Record a subscription that the device has confirmed. Returns what it has
    /// reported since. `None` if another one has the id.
    pub fn opened(
        &self,
        (node_id, subscription_id): (u64, u32),
        connection_id: u64,
        max_interval: Duration,
        fabric_filtered: bool,
    ) -> Option<Vec<Event>> {
        let mut inner = self.inner.lock().unwrap();
        let key = (node_id, subscription_id);
        if inner.entries.contains_key(&key) {
            return None;
        }
        let entry = Entry {
            connection_id,
            max_interval,
            last_report: Instant::now(),
            fabric_filtered,
        };
        inner.entries.insert(key, entry);
        let (reported, early) = std::mem::take(&mut inner.early)
            .into_iter()
            .partition(|(node, id, _)| (*node, *id) == key);
        inner.early = early;
        let reported: Vec<(u64, u32, Report)> = reported;
        let events = reported
            .iter()
            .map(|(_, _, report)| report_event(key, connection_id, report));
        Some(events.collect())
    }

    /// Whether a report with this id may be for a client.
    pub fn expects(&self, node_id: u64, subscription_id: u32) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.entries.contains_key(&(node_id, subscription_id))
            || inner.opening.contains_key(&node_id)
    }

    /// Take a complete report. `None` if there is nothing to tell now.
    pub fn received(&self, node_id: u64, subscription_id: u32, report: Report) -> Option<Received> {
        let mut inner = self.inner.lock().unwrap();
        let key = (node_id, subscription_id);
        let Some(entry) = inner.entries.get_mut(&key) else {
            inner.early.push((node_id, subscription_id, report));
            return None;
        };
        entry.last_report = Instant::now();
        // A device says nothing in its report to say that it is still there.
        (!report.is_empty()).then(|| Received {
            event: report_event(key, entry.connection_id, &report),
            fabric_filtered: entry.fabric_filtered,
        })
    }

    /// End one that this connection has. Returns whether it has it.
    pub fn close(&self, connection_id: u64, node_id: u64, subscription_id: u32) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let key = (node_id, subscription_id);
        let owned = |entry: &Entry| entry.connection_id == connection_id;
        inner.entries.get(&key).is_some_and(owned) && inner.entries.remove(&key).is_some()
    }

    /// End all that a connection has, as it is gone.
    pub fn close_connection(&self, connection_id: u64) {
        let mut inner = self.inner.lock().unwrap();
        inner
            .entries
            .retain(|_, entry| entry.connection_id != connection_id);
    }

    /// End those on a node. Returns what to tell their clients.
    pub fn end_node(&self, node_id: u64) -> Vec<Event> {
        self.end(|(node, _), _| *node == node_id)
    }

    /// End those that have stopped reporting. Returns what to tell their clients.
    pub fn end_silent(&self) -> Vec<Event> {
        self.end(|_, entry| entry.last_report.elapsed() >= silent_after(entry.max_interval))
    }

    fn end(&self, over: impl Fn(&(u64, u32), &Entry) -> bool) -> Vec<Event> {
        let mut inner = self.inner.lock().unwrap();
        let mut events = Vec::new();
        inner.entries.retain(|key, entry| {
            let ended = over(key, entry);
            if ended {
                events.push(Event::subscription_ended(stream(*key), entry.connection_id));
            }
            !ended
        });
        events
    }
}

fn stream((node_id, id): (u64, u32)) -> Stream {
    Stream {
        node_id,
        endpoint_id: None,
        id,
    }
}

fn report_event(key: (u64, u32), connection_id: u64, report: &Report) -> Event {
    Event::subscription_report(stream(key), connection_id, report.to_json())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const MINUTE: Duration = Duration::from_secs(60);

    fn on(value: bool) -> Report {
        Report {
            attributes: [("1/6/0".to_string(), json!(value))].into(),
            ..Report::default()
        }
    }

    #[test]
    fn a_report_that_comes_before_the_id_is_known_is_kept() {
        let subscriptions = ClientSubscriptions::default();
        assert!(!subscriptions.expects(1, 7));
        let opening = subscriptions.opening(1);
        assert!(subscriptions.expects(1, 7));
        assert!(subscriptions.received(1, 7, on(true)).is_none());
        let early = subscriptions.opened((1, 7), 5, MINUTE, true).unwrap();
        drop(opening);
        assert_eq!(early.len(), 1);
        assert_eq!(early[0].payload["data"]["subscription_id"], json!(7));
        assert!(!subscriptions.expects(1, 8));

        let received = subscriptions.received(1, 7, on(false)).unwrap();
        let data = &received.event.payload["data"];
        assert_eq!(data["attributes"], json!({ "1/6/0": false }));
        assert!(subscriptions.received(1, 7, Report::default()).is_none());
        // Another connection cannot have the id, nor end it.
        assert!(subscriptions.opened((1, 7), 6, MINUTE, true).is_none());
        assert!(!subscriptions.close(6, 1, 7));
        assert!(subscriptions.close(5, 1, 7));
    }

    #[test]
    fn only_an_end_that_nobody_asked_for_is_told() {
        let subscriptions = ClientSubscriptions::default();
        for (node_id, id, connection) in [(1, 1, 5), (1, 2, 6), (2, 1, 5), (3, 1, 6)] {
            subscriptions.opened((node_id, id), connection, MINUTE, true);
        }
        let ended = subscriptions.end_node(1);
        assert_eq!(ended.len(), 2);
        assert_eq!(ended[0].name(), "subscription_ended");
        assert_eq!(
            ended[0].payload["data"],
            json!({ "node_id": 1, "subscription_id": 1 })
        );
        subscriptions.close_connection(5);
        assert!(!subscriptions.expects(2, 1));
        assert!(subscriptions.expects(3, 1));
        assert!(subscriptions.end_silent().is_empty());
    }
}
