//! What a client gets from a camera without knowing its limits: the server picks
//! the streams, reuses and frees them, and follows the WebRTC sessions.
//!
//! The rules are the reference's, as its `docs/websockets_api.md` has them.

pub(crate) mod candidates;
pub(crate) mod capture;
pub(crate) mod device;
pub(crate) mod errors;
pub(crate) mod leases;
pub(crate) mod policy;
pub(crate) mod provider;
pub(crate) mod sdp;
pub(crate) mod search;
pub(crate) mod sessions;
pub(crate) mod snapshots;
pub(crate) mod start;
pub(crate) mod state;
pub(crate) mod streams;
pub(crate) mod types;
pub(crate) mod watch;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use crate::matter::turns::Turns;
use crate::state::events::EventBus;

use candidates::Candidates;
use leases::Leases;
use sessions::{Place, Sessions};
use watch::Watch;

/// What the server knows of cameras while it runs.
pub struct Cameras {
    pub sessions: Sessions,
    pub(crate) leases: Leases,
    /// One request at a time changes a camera's streams.
    pub(crate) turns: Arc<Turns<Place>>,
    pub(crate) candidates: Candidates,
    pub(crate) watch: Watch,
}

impl Cameras {
    pub fn new(events: Arc<EventBus>) -> Self {
        Self {
            sessions: Sessions::new(events),
            leases: Leases::default(),
            turns: Arc::default(),
            candidates: Candidates::default(),
            watch: Watch::default(),
        }
    }

    pub fn node_removed(&self, node_id: u64) {
        self.sessions.node_removed(node_id);
        self.leases.forget_node(node_id);
        self.watch.forget_node(node_id);
    }
}
