//! What cameras report of their sessions: which are gone, and which were left over.
//!
//! A server that did not stop cleanly leaves its sessions behind, and they keep the
//! camera's encoders busy.

use std::collections::{BTreeMap, BTreeSet};
use std::future::pending;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_channel::{Receiver, Sender};
use futures_lite::future::or;
use futures_util::stream::{FuturesUnordered, StreamExt};

use crate::protocol::model::{AttributesData, MatterNodeEvent};
use crate::state::ServerContext;
use crate::storage::InterviewDiff;

use super::device::{Camera, EndReason};
use super::errors::{status_of, NOT_FOUND};
use super::sessions::Place;
use super::state::sessions;

/// The list that a restart has emptied may arrive a few reports after the event.
const RESTART_COUNTS_FOR: Duration = Duration::from_secs(30);
const CHECK_AGAIN_AFTER: Duration = Duration::from_secs(30);
const MAX_FAILED_CHECKS: u32 = 3;

pub struct Watch {
    /// When a node has said that it started, and which of its endpoints have
    /// reported a new list since.
    restarts: Mutex<BTreeMap<u64, (Instant, BTreeSet<u16>)>>,
    /// The nodes whose cameras were looked for since this server started.
    looked_at: Mutex<BTreeSet<u64>>,
    due: (Sender<Place>, Receiver<Place>),
}

impl Default for Watch {
    fn default() -> Self {
        Self {
            restarts: Mutex::default(),
            looked_at: Mutex::default(),
            due: async_channel::unbounded(),
        }
    }
}

impl Watch {
    /// Take note of a node that has started, before the values it reports.
    pub fn note_events(&self, events: &[MatterNodeEvent]) {
        const BASIC_INFORMATION: u32 = 0x0028;
        const START_UP: u32 = 0;
        for event in events {
            if (event.cluster_id, event.event_id) == (BASIC_INFORMATION, START_UP) {
                let mut restarts = self.restarts.lock().unwrap();
                restarts.insert(event.node_id, (Instant::now(), BTreeSet::new()));
            }
        }
    }

    /// Whether a new list comes from a restart. Only the first one does.
    fn has_restarted(&self, (node_id, endpoint): Place) -> bool {
        let mut restarts = self.restarts.lock().unwrap();
        restarts.retain(|_, (at, _)| at.elapsed() < RESTART_COUNTS_FOR);
        let restart = restarts.get_mut(&node_id);
        restart.is_some_and(|(_, seen)| seen.insert(endpoint))
    }

    /// Look for sessions that nobody here knows: one was given up, and the camera
    /// may still have it.
    pub fn look_again(&self, camera: Place) {
        let _ = self.due.0.try_send(camera);
    }

    pub fn forget_node(&self, node_id: u64) {
        self.looked_at.lock().unwrap().remove(&node_id);
        self.restarts.lock().unwrap().remove(&node_id);
    }
}

/// The endpoint of a path to a list of sessions.
fn list_of(path: &str) -> Option<u16> {
    path.strip_suffix("/1363/0")?.parse().ok()
}

/// Compare what a node has told of its sessions with what is known here.
/// `is_report`: it came by itself, or was read in full.
pub fn note_changes(context: &ServerContext, diff: &InterviewDiff, is_report: bool) {
    let Some(own_id) = context.own_node_id() else {
        return;
    };
    let (node_id, attributes) = (diff.node.node_id, &diff.node.attributes);
    let watch = &context.cameras.watch;
    let changed = diff.changed_attributes.iter();
    for endpoint in changed.filter_map(|(path, _)| list_of(path)) {
        let present = own_sessions(attributes, endpoint, own_id);
        let restarted = watch.has_restarted((node_id, endpoint));
        let sessions = &context.cameras.sessions;
        sessions.reported((node_id, endpoint), &present, restarted);
    }
    if !is_report {
        return;
    }
    let is_new = watch.looked_at.lock().unwrap().insert(node_id);
    if is_new || !diff.endpoints_added.is_empty() {
        for endpoint in attributes.keys().filter_map(|path| list_of(path)) {
            watch.look_again((node_id, endpoint));
        }
    }
}

fn own_sessions(attributes: &AttributesData, endpoint: u16, own_id: u64) -> BTreeSet<u16> {
    let listed = sessions(attributes, endpoint).unwrap_or_default();
    let own = listed
        .iter()
        .filter(|session| session.peer_node_id == own_id);
    own.map(|session| session.id).collect()
}

/// End the sessions that were left over, for as long as the server runs.
pub async fn run(context: Arc<ServerContext>) {
    let mut checks = FuturesUnordered::new();
    loop {
        let due = async { context.cameras.watch.due.1.recv().await };
        let finished = async {
            while checks.next().await.is_some() {}
            pending().await
        };
        let Ok(place) = or(due, finished).await else {
            return;
        };
        checks.push(end_leftovers(&context, place));
    }
}

async fn end_leftovers(context: &ServerContext, place: Place) {
    let (node_id, endpoint) = place;
    let known = &context.cameras.sessions;
    let mut failed_checks = 0;
    while failed_checks < MAX_FAILED_CHECKS {
        // The camera may list a session before its id is known here.
        if known.is_opening(place) {
            async_io::Timer::after(CHECK_AGAIN_AFTER).await;
            continue;
        }
        let camera = Camera::new(context, place);
        let (Ok(attributes), Some(own_id)) = (camera.attributes(), context.own_node_id()) else {
            return;
        };
        let mut failed = false;
        for id in own_sessions(&attributes, endpoint, own_id) {
            if known.knows(camera.session(id)) {
                continue;
            }
            match camera.end_session(id, EndReason::Unknown).await {
                Ok(()) => log::info!(
                    "Ended session {id} of node {node_id} endpoint {endpoint}, which was left over"
                ),
                Err(error) if status_of(&error) == Some(NOT_FOUND) => {}
                Err(error) => {
                    log::warn!("Could not end leftover session {id} of node {node_id}: {error}");
                    failed = true;
                }
            }
        }
        if !failed {
            return;
        }
        failed_checks += 1;
        async_io::Timer::after(CHECK_AGAIN_AFTER).await;
    }
    log::warn!("Node {node_id} endpoint {endpoint} keeps sessions that were left over");
}
