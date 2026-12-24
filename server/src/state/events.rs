//! Fan-out of events.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_channel::{Receiver, RecvError, Sender, TryRecvError};

use crate::protocol::events::Event;

/// Fan-out of events to listening connections.
///
/// A subscriber that has stopped draining is dropped rather than allowed to
/// stall the publisher: events are a live stream, and a connection that cannot
/// keep up has already lost its place in it.
pub struct EventBus {
    subscribers: Mutex<Vec<Subscriber>>,
}

/// How many bytes of events a subscriber may leave unread. Not a number of
/// events: one interview of a bridge publishes thousands of small ones.
const MAX_BACKLOG: usize = 16 * 1024 * 1024;

struct Subscriber {
    events: Sender<Arc<Event>>,
    backlog: Arc<AtomicUsize>,
}

/// What a subscriber reads. Closed once the bus has dropped it.
pub struct EventReceiver {
    events: Receiver<Arc<Event>>,
    backlog: Arc<AtomicUsize>,
}

impl EventReceiver {
    pub async fn recv(&self) -> Result<Arc<Event>, RecvError> {
        self.events.recv().await.inspect(|event| self.read(event))
    }

    pub fn try_recv(&self) -> Result<Arc<Event>, TryRecvError> {
        self.events.try_recv().inspect(|event| self.read(event))
    }

    fn read(&self, event: &Event) {
        self.backlog
            .fetch_sub(event.text().len(), Ordering::Relaxed);
    }
}

impl EventBus {
    pub fn new() -> Self {
        Self {
            subscribers: Mutex::new(Vec::new()),
        }
    }

    pub fn subscribe(&self) -> EventReceiver {
        let (sender, events) = async_channel::unbounded();
        let backlog = Arc::new(AtomicUsize::new(0));
        self.subscribers.lock().unwrap().push(Subscriber {
            events: sender,
            backlog: backlog.clone(),
        });
        EventReceiver { events, backlog }
    }

    pub fn publish(&self, event: Event) {
        let event = Arc::new(event);
        let size = event.text().len();
        let mut subscribers = self.subscribers.lock().unwrap();
        subscribers.retain(|subscriber| {
            let backlog = subscriber.backlog.fetch_add(size, Ordering::Relaxed);
            backlog + size <= MAX_BACKLOG && subscriber.events.try_send(event.clone()).is_ok()
        });
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscribers.lock().unwrap().len()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_disconnected_subscriber_is_dropped_on_publish() {
        let bus = EventBus::new();
        let receiver = bus.subscribe();
        assert_eq!(bus.subscriber_count(), 1);
        drop(receiver);
        bus.publish(Event::node_removed(1));
        assert_eq!(bus.subscriber_count(), 0);
    }
}
