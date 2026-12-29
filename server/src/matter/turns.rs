//! One at a time for the same thing, in the order they asked.
//!
//! It is there for operations on a node: rs-matter refuses a sixth exchange with a node instead of queueing it, and a
//! node that is out of them closes the session. Two at once can also swap: if
//! the first packet of "on" is lost, "off" gets there before it.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_channel::{Receiver, Sender};

/// Operations wait for the others in their lane only, so what the server does
/// for itself never delays a client. Three lanes leave a node two exchanges for
/// its own reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Lane {
    Client,
    Background,
    /// Interviews and subscriptions, which read all of a node.
    Full,
}

/// `Key` is what there is one turn for at a time.
pub struct Turns<Key> {
    /// Who has the turn, and who is waiting behind them.
    queues: Mutex<BTreeMap<Key, VecDeque<Sender<()>>>>,
}

impl<Key> Default for Turns<Key> {
    fn default() -> Self {
        Self {
            queues: Mutex::default(),
        }
    }
}

/// Held for as long as an operation runs.
pub struct Turn<Key: Ord + Copy> {
    turns: Arc<Turns<Key>>,
    key: Key,
    given: Receiver<()>,
    held: bool,
}

impl<Key: Ord + Copy> Turns<Key> {
    pub async fn take(self: &Arc<Self>, key: Key) -> Turn<Key> {
        let (give, given) = async_channel::bounded(1);
        {
            let mut queues = self.queues.lock().unwrap();
            let queue = queues.entry(key).or_default();
            if queue.is_empty() {
                let _ = give.try_send(());
            }
            queue.push_back(give);
        }
        let mut turn = Turn {
            turns: self.clone(),
            key,
            given,
            held: false,
        };
        turn.held = turn.given.recv().await.is_ok();
        turn
    }

    fn pass_on(&self, key: Key) {
        let mut queues = self.queues.lock().unwrap();
        let Some(queue) = queues.get_mut(&key) else {
            return;
        };
        queue.pop_front();
        while let Some(next) = queue.front() {
            // Closed if whoever waited has given up.
            if next.try_send(()).is_ok() {
                return;
            }
            queue.pop_front();
        }
        queues.remove(&key);
    }
}

impl<Key: Ord + Copy> Drop for Turn<Key> {
    fn drop(&mut self) {
        // Given but not yet noticed counts: nobody else would pass it on.
        if self.held || self.given.try_recv().is_ok() {
            self.turns.pass_on(self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_lite::future::{block_on, poll_once};

    #[test]
    fn turns_are_taken_in_order_and_per_node_and_lane() {
        block_on(async {
            let turns = Arc::new(Turns::default());
            let first = turns.take((1, Lane::Client)).await;
            let mut second = Box::pin(turns.take((1, Lane::Client)));
            let mut third = Box::pin(turns.take((1, Lane::Client)));
            assert!(poll_once(&mut second).await.is_none());
            assert!(poll_once(&mut third).await.is_none());

            turns.take((2, Lane::Client)).await;
            turns.take((1, Lane::Background)).await;

            drop(first);
            assert!(poll_once(&mut third).await.is_none());
            let second = poll_once(&mut second).await.expect("its turn");
            drop(second);
            drop(poll_once(&mut third).await.expect("its turn"));
            assert!(turns.queues.lock().unwrap().is_empty());
        });
    }

    #[test]
    fn whoever_gives_up_holds_up_nobody() {
        block_on(async {
            let turns = Arc::new(Turns::default());
            let first = turns.take((1, Lane::Client)).await;
            let mut waiting = Box::pin(turns.take((1, Lane::Client)));
            let mut given = Box::pin(turns.take((1, Lane::Client)));
            let mut last = Box::pin(turns.take((1, Lane::Client)));
            for turn in [&mut waiting, &mut given, &mut last] {
                assert!(poll_once(turn).await.is_none());
            }

            drop(waiting);
            drop(first);
            // It has the turn by now, and gives up without having noticed.
            drop(given);
            drop(poll_once(&mut last).await.expect("its turn"));
            assert!(turns.queues.lock().unwrap().is_empty());
        });
    }
}
