//! ICE candidates on their way to a camera.
//!
//! They keep their order, and wait for a session that is still being opened. What
//! has gathered meanwhile goes out together.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use async_channel::Sender;

use crate::matter::tlv_json::TlvNode;
use crate::protocol::error::ApiError;

use super::device::Camera;
use super::provider::ProviderRequest;
use super::sessions::Place;

/// How many may wait for a session to open.
const MAX_WAITING: usize = 64;
/// What fits in one Matter message, with room for what goes around the candidates,
/// and for each of them.
const MESSAGE_BYTES: usize = 1280 - 128;
const FRAMING_BYTES: usize = 16;

/// How a client names a session.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Name {
    Id(u16),
    /// The key that a connection has given it.
    Key(u64, String),
}

type Target = (Place, Name);

/// The candidates of one command.
struct Batch {
    candidates: Vec<TlvNode>,
    answer: Sender<Result<(), ApiError>>,
}

/// An entry is there as long as somebody sends for the session. They send what the
/// others leave with them too.
#[derive(Default)]
pub struct Candidates(Mutex<BTreeMap<Target, Vec<Batch>>>);

impl Candidates {
    /// Leave a batch to be sent. Returns whether nobody else is sending.
    fn add(&self, target: &Target, batch: Batch, is_opening: bool) -> Result<bool, ApiError> {
        let mut waiting = self.0.lock().unwrap();
        let entry = waiting.entry(target.clone());
        let is_first = matches!(entry, Entry::Vacant(_));
        let batches = entry.or_default();
        let count: usize = batches.iter().map(|batch| batch.candidates.len()).sum();
        if is_opening && count + batch.candidates.len() > MAX_WAITING {
            if is_first {
                waiting.remove(target);
            }
            return Err(ApiError::invalid_args(format!(
                "At most {MAX_WAITING} ICE candidates can wait for a session to open"
            )));
        }
        batches.push(batch);
        Ok(is_first)
    }

    fn take(&self, target: &Target) -> Option<Vec<Batch>> {
        let mut waiting = self.0.lock().unwrap();
        let batches = std::mem::take(waiting.get_mut(target)?);
        if batches.is_empty() {
            waiting.remove(target);
            return None;
        }
        Some(batches)
    }
}

/// Send the candidates of one command, after those that came before.
pub async fn send(
    camera: Camera<'_>,
    name: Name,
    candidates: Vec<TlvNode>,
) -> Result<(), ApiError> {
    let cameras = &camera.server.cameras;
    let is_opening = match &name {
        Name::Key(connection_id, key) => {
            let sessions = &cameras.sessions;
            sessions.is_opening_as(camera.place, *connection_id, key)
        }
        Name::Id(_) => false,
    };
    let target = (camera.place, name);
    let (answer, answered) = async_channel::bounded(1);
    let batch = Batch { candidates, answer };
    if cameras.candidates.add(&target, batch, is_opening)? {
        if let Name::Key(connection_id, key) = &target.1 {
            let opened = cameras
                .sessions
                .opening_as(camera.place, *connection_id, key);
            if let Some(opened) = opened {
                let _ = opened.recv().await;
            }
        }
        while let Some(batches) = cameras.candidates.take(&target) {
            send_all(camera, &target.1, batches).await;
        }
    }
    let lost = |_| Err(ApiError::sdk("The ICE candidates were not sent"));
    answered.recv().await.unwrap_or_else(lost)
}

async fn send_all(camera: Camera<'_>, name: &Name, batches: Vec<Batch>) {
    let mut failures: Vec<Option<ApiError>> = vec![None; batches.len()];
    let (batches, answers): (Vec<_>, Vec<_>) = batches
        .into_iter()
        .map(|batch| (batch.candidates, batch.answer))
        .unzip();
    let numbered = batches.into_iter().enumerate();
    let all = numbered.flat_map(|(batch, candidates)| {
        let candidates = candidates.into_iter();
        candidates.map(move |candidate| (batch, candidate))
    });
    for message in messages(all) {
        let from: BTreeSet<usize> = message.iter().map(|(batch, _)| *batch).collect();
        let candidates = message.into_iter().map(|(_, candidate)| candidate);
        let sent = match session_id(camera, name) {
            Ok(id) => {
                let request = ProviderRequest::with_candidates(id, candidates.collect());
                camera.provide(&request).await.map(|_| ())
            }
            Err(error) => Err(error),
        };
        if let Err(error) = sent {
            for batch in from {
                failures[batch].get_or_insert_with(|| error.clone());
            }
        }
    }
    for (answer, failure) in answers.into_iter().zip(failures) {
        let _ = answer.try_send(failure.map_or(Ok(()), Err));
    }
}

/// Looked up for every message: a session may end between two.
fn session_id(camera: Camera<'_>, name: &Name) -> Result<u16, ApiError> {
    let (connection_id, key) = match name {
        Name::Id(id) => return Ok(*id),
        Name::Key(connection_id, key) => (*connection_id, key),
    };
    let sessions = &camera.server.cameras.sessions;
    let id = sessions.open_as(camera.place, connection_id, key);
    id.ok_or_else(|| {
        ApiError::invalid_args(format!(
            "client_session_key '{key}' names no session of this connection on node {} endpoint {}",
            camera.place.0, camera.place.1
        ))
    })
}

/// Split candidates into as few messages as they fit in.
fn messages(all: impl Iterator<Item = (usize, TlvNode)>) -> Vec<Vec<(usize, TlvNode)>> {
    let mut messages: Vec<Vec<(usize, TlvNode)>> = Vec::new();
    let mut left = 0;
    for (batch, candidate) in all {
        let size = FRAMING_BYTES + text_bytes(&candidate);
        match messages.last_mut() {
            Some(message) if size <= left => {
                message.push((batch, candidate));
                left -= size;
            }
            _ => {
                messages.push(vec![(batch, candidate)]);
                left = MESSAGE_BYTES.saturating_sub(size);
            }
        }
    }
    messages
}

fn text_bytes(node: &TlvNode) -> usize {
    match node {
        TlvNode::Utf8(text) => text.len(),
        TlvNode::Struct(fields) => fields.iter().map(|(_, node)| text_bytes(node)).sum(),
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidates_share_a_message_as_long_as_they_fit() {
        let candidate = |length| {
            let text = TlvNode::Utf8("x".repeat(length));
            (0, TlvNode::Struct(vec![(0, text), (1, TlvNode::Null)]))
        };
        let split = |lengths: &[usize]| -> Vec<usize> {
            let all = lengths.iter().map(|length| candidate(*length));
            messages(all).iter().map(Vec::len).collect()
        };
        assert_eq!(split(&[100; 10]), [9, 1]);
        assert_eq!(split(&[2000, 10, 10]), [1, 2]);
        assert!(split(&[]).is_empty());
    }
}
