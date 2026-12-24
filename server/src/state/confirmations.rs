//! Commands whose effect is still to be confirmed. `confirm` does the confirming.

use std::collections::BTreeMap;
use std::future::pending;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use async_channel::{Receiver, Sender};
use futures_lite::future::or;

/// Endpoints waiting to be confirmed.
///
/// One entry per endpoint, for the newest command sent to it: a burst of
/// commands (a slider being dragged) is confirmed once, after the last.
pub struct Queue {
    pending: Mutex<BTreeMap<(u64, u16), Due>>,
    wake: (Sender<()>, Receiver<()>),
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            pending: Mutex::default(),
            wake: async_channel::bounded(1),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Due {
    /// When the command was sent.
    sent: Instant,
    /// When to look.
    at: Instant,
}

/// One endpoint to confirm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Confirmation {
    pub node_id: u64,
    pub endpoint: u16,
    /// When the newest command to the endpoint was sent.
    pub sent: Instant,
}

impl Queue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask for `endpoint` of `node_id` to be confirmed `after` the command
    /// sent at `sent`. A newer request replaces an older one.
    pub fn request(&self, node_id: u64, endpoint: u16, sent: Instant, after: Duration) {
        let due = Due {
            sent,
            at: sent + after,
        };
        let mut pending = self.pending.lock().unwrap();
        let entry = pending.entry((node_id, endpoint)).or_insert(due);
        if due.sent >= entry.sent {
            *entry = due;
        }
        // Full means a wake-up is already pending, which is enough.
        let _ = self.wake.0.try_send(());
    }

    /// Wait until at least one confirmation is due, and take every one that is.
    pub async fn take_due(&self) -> Vec<Confirmation> {
        loop {
            let next = match self.due_now() {
                Ok(due) => return due,
                Err(next) => next,
            };
            let time = async {
                match next {
                    Some(at) => async_io::Timer::at(at).await,
                    None => pending().await,
                };
            };
            let woken = async {
                let _ = self.wake.1.recv().await;
            };
            or(time, woken).await;
        }
    }

    /// Take what is due, or say when something will be.
    fn due_now(&self) -> Result<Vec<Confirmation>, Option<Instant>> {
        let mut pending = self.pending.lock().unwrap();
        let now = Instant::now();
        let due: Vec<_> = pending
            .iter()
            .filter(|(_, due)| due.at <= now)
            .map(|(&(node_id, endpoint), due)| Confirmation {
                node_id,
                endpoint,
                sent: due.sent,
            })
            .collect();
        if due.is_empty() {
            return Err(pending.values().map(|due| due.at).min());
        }
        for c in &due {
            pending.remove(&(c.node_id, c.endpoint));
        }
        Ok(due)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_lite::future::block_on;

    #[test]
    fn the_queue_confirms_the_newest_command_once_it_is_due() {
        let queue = Queue::new();
        let first = Instant::now();
        queue.request(1, 1, first, Duration::from_millis(30));
        let second = first + Duration::from_millis(10);
        queue.request(1, 1, second, Duration::from_millis(30));
        // An older command arriving late does not pull the confirmation back.
        queue.request(1, 1, first, Duration::from_millis(30));
        queue.request(2, 1, first, Duration::ZERO);

        assert_eq!(
            block_on(queue.take_due()),
            vec![Confirmation {
                node_id: 2,
                endpoint: 1,
                sent: first
            }]
        );
        let due = block_on(queue.take_due());
        assert!(Instant::now() >= second + Duration::from_millis(30));
        assert_eq!(
            due,
            vec![Confirmation {
                node_id: 1,
                endpoint: 1,
                sent: second
            }]
        );
    }
}
