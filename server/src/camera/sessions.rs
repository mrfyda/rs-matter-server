//! The WebRTC sessions that this server has with cameras, from the offer on.
//!
//! A session ends once, however many end it. The client that opened it hears of
//! that, unless it asked for it itself.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};

use async_channel::{Receiver, Sender};
use serde_json::{json, Value};

use crate::protocol::error::ApiError;
use crate::protocol::events::Event;
use crate::state::events::EventBus;

use super::errors::{status_of, NOT_FOUND};
use super::sdp::answer_within_offered_directions;

/// A camera: its node and endpoint.
pub type Place = (u64, u16);

/// Whether the camera still had the session that it was told to end.
pub type EndOutcome = Result<bool, ApiError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SessionId {
    pub place: Place,
    /// Unique per node, not only per endpoint (§ 11.4.5.1).
    pub id: u16,
}

/// The client of a session, which alone gets its events.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Owner {
    pub connection_id: u64,
    /// The name that the client has given the session.
    pub key: Option<String>,
}

/// What ended a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// A client, by its connection.
    By(u64),
    /// This server. Nobody is told.
    Released,
    /// The camera's `End`, with the reason it gave.
    Peer(Option<u8>),
    /// The camera no longer lists it.
    Dropped,
    /// The same, but the camera has restarted.
    Restarted,
    NodeRemoved,
}

/// Why a session that is being opened is not wanted any more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    /// Its client is gone, or the server is stopping.
    Released,
    /// Its client has stopped it by its key.
    Stopped,
}

/// Why a session that the camera has opened cannot be kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Claimed(Claim),
    AlreadyEnded,
    /// The camera has given its id to another session, which must be left alone.
    Superseded,
}

/// A step of the negotiation that a camera has sent.
#[derive(Clone, Debug)]
pub struct Signal {
    pub node_id: Option<u64>,
    /// Where the session seems to be, for one that this server does not know.
    pub endpoint_id: Option<u16>,
    pub session_id: u16,
    pub fabric_index: u8,
    pub event_type: &'static str,
    pub data: Value,
}

impl Signal {
    fn event(self, session: Option<&Session>) -> Event {
        let endpoint = session.map(|session| session.place.1);
        let owner = session.and_then(|session| session.owner.as_ref());
        let mut data = json!({
            "webrtc_session_id": self.session_id,
            "node_id": self.node_id,
            "endpoint_id": endpoint.or(self.endpoint_id),
            "fabric_index": self.fabric_index,
            "event_type": self.event_type,
            "data": self.data,
        });
        if let Some(key) = owner.and_then(|owner| owner.key.as_ref()) {
            data["client_session_key"] = key.as_str().into();
        }
        let only = owner.map(|owner| owner.connection_id);
        Event::webrtc_callback(data).limited(only, None)
    }
}

struct Session {
    place: Place,
    /// `None` until the camera has answered the offer.
    id: Option<u16>,
    /// `None` for one that was opened with `send_webrtc_provider_command`. Its
    /// events go to every client that signals.
    owner: Option<Owner>,
    /// Until the request that opens it is answered.
    start: Option<Start>,
    open: bool,
    over: bool,
    /// Whether the camera has listed it. A report made before the offer does not,
    /// so only one that comes after can end the session.
    listed: bool,
    /// How the camera has ended it. Waits for an `EndSession` that is under way, as
    /// that may be the reason.
    camera_ended: Option<End>,
    ends_running: u32,
    /// The offer that the camera has yet to answer.
    offer: Option<String>,
}

/// What there is of a session only while it is being opened.
#[derive(Default)]
struct Start {
    claim: Option<Claim>,
    superseded: bool,
    /// What the camera has listed since. It may report the session before it answers
    /// the offer.
    seen: BTreeSet<u16>,
    /// The client learns the id from the response, so the events come after that.
    held: Vec<Event>,
    /// What came of ending it, for who has stopped it.
    outcome: Option<EndOutcome>,
    waiting: Vec<Sender<EndOutcome>>,
}

impl Session {
    fn is_named(&self, node_id: u64, id: u16) -> bool {
        let superseded = self.start.as_ref().is_some_and(|start| start.superseded);
        self.place.0 == node_id && self.id == Some(id) && !superseded
    }

    fn is_known_as(&self, place: Place, connection_id: u64, key: &str) -> bool {
        self.place == place && self.has_key(connection_id, key)
    }

    fn has_key(&self, connection_id: u64, key: &str) -> bool {
        let owner = self.owner.as_ref();
        owner.is_some_and(|owner| {
            owner.connection_id == connection_id && owner.key.as_deref() == Some(key)
        })
    }

    fn emit(&mut self, event: Event, events: &EventBus) {
        match &mut self.start {
            Some(start) => start.held.push(event),
            None => events.publish(event),
        }
    }
}

fn ended_event(session: SessionId, owner: Option<&Owner>, end: End) -> Option<Event> {
    let cause = match end {
        End::By(_) => "other_connection",
        End::Released => return None,
        End::Peer(_) => "peer",
        End::Dropped => "camera_dropped",
        End::Restarted => "camera_restarted",
        End::NodeRemoved => "node_removed",
    };
    let mut data = json!({
        "node_id": session.place.0,
        "endpoint_id": session.place.1,
        "webrtc_session_id": session.id,
        "cause": cause,
    });
    if let End::Peer(Some(reason)) = end {
        data["reason"] = reason.into();
    }
    if let Some(key) = owner.and_then(|owner| owner.key.as_ref()) {
        data["client_session_key"] = key.as_str().into();
    }
    let only = owner.map(|owner| owner.connection_id);
    let except = match end {
        End::By(connection_id) => Some(connection_id),
        _ => None,
    };
    Some(Event::camera("camera_session_ended", data).limited(only, except))
}

#[derive(Default)]
struct Inner {
    /// In the order in which they were asked for.
    sessions: BTreeMap<u64, Session>,
    next: u64,
    /// Signals for ids that nobody knows, while a session is being opened that may
    /// turn out to have the id.
    unclaimed: Vec<Signal>,
    /// Who else waits for an `EndSession` that is under way.
    stopping: BTreeMap<SessionId, Vec<Sender<EndOutcome>>>,
}

impl Inner {
    /// The session that has an id. If the camera has used it twice, the last one.
    fn named(&self, node_id: u64, id: u16) -> Option<u64> {
        let mut sessions = self.sessions.iter().rev();
        let found = sessions.find(|(_, session)| session.is_named(node_id, id));
        found.map(|(number, _)| *number)
    }

    fn deliver(&mut self, number: u64, mut signal: Signal, events: &EventBus) {
        let Some(session) = self.sessions.get_mut(&number) else {
            return;
        };
        if signal.event_type == "answer" {
            let offer = session.offer.take();
            if let (Some(offer), Some(answer)) = (offer, signal.data["sdp"].as_str()) {
                signal.data["sdp"] = answer_within_offered_directions(answer, &offer).into();
            }
        }
        let ended = signal.event_type == "end";
        let reason = signal.data["reason"].as_u64().map(|reason| reason as u8);
        let event = signal.event(Some(session));
        session.emit(event, events);
        if ended {
            session.camera_ended.get_or_insert(End::Peer(reason));
            self.settle(number, events);
        }
    }

    /// Apply the end that the camera has told of, once no `EndSession` is under way.
    fn settle(&mut self, number: u64, events: &EventBus) {
        let Some(session) = self.sessions.get(&number) else {
            return;
        };
        if session.ends_running > 0 {
            return;
        }
        if let Some(end) = session.camera_ended {
            self.close(number, end, events);
        }
    }

    /// End a session that is open, and tell its client.
    fn close(&mut self, number: u64, end: End, events: &EventBus) {
        let Some(session) = self.sessions.get_mut(&number) else {
            return;
        };
        let (Some(id), true, false) = (session.id, session.open, session.over) else {
            return;
        };
        session.over = true;
        let place = session.place;
        // The clients of one without an owner see the camera's own `End`.
        if session.owner.is_some() || matches!(end, End::By(_)) {
            let event = ended_event(SessionId { place, id }, session.owner.as_ref(), end);
            if let Some(event) = event {
                session.emit(event, events);
            }
        }
        if session.start.is_none() {
            self.sessions.remove(&number);
        }
    }

    /// The camera has answered an `EndSession`.
    fn ended(
        &mut self,
        number: Option<u64>,
        named: SessionId,
        end: End,
        existed: bool,
        events: &EventBus,
    ) {
        let session = number.and_then(|number| self.sessions.get_mut(&number));
        let is_open = match (&session, number) {
            (Some(session), _) if session.over => return,
            (Some(session), _) => session.open,
            // It has ended in the meantime.
            (None, Some(_)) => return,
            (None, None) => false,
        };
        if let (true, Some(number), Some(session)) = (is_open, number, session) {
            let end = match existed {
                true => end,
                false => session.camera_ended.unwrap_or(end),
            };
            if !existed && session.owner.is_none() {
                // Its clients have seen the camera's `End`, if there was one.
                self.sessions.remove(&number);
                return;
            }
            self.close(number, end, events);
            return;
        }
        if let Some(session) = number.and_then(|number| self.sessions.get_mut(&number)) {
            // The request that opens it fails, which is how its client is told.
            session.over = true;
        }
        if let (true, Some(event)) = (existed, ended_event(named, None, end)) {
            events.publish(event);
        }
    }

    fn finish(&mut self, number: u64, events: &EventBus) {
        let Some(session) = self.sessions.get_mut(&number) else {
            return;
        };
        let node_id = session.place.0;
        let start = session.start.take().unwrap_or_default();
        if session.open {
            for event in start.held {
                events.publish(event);
            }
        }
        for waiting in start.waiting {
            let _ = waiting.try_send(start.outcome.clone().unwrap_or(Ok(false)));
        }
        if !session.open || session.over {
            self.sessions.remove(&number);
        }
        self.settle(number, events);
        if !self.may_claim(node_id) {
            let unclaimed = std::mem::take(&mut self.unclaimed);
            for signal in unclaimed {
                match signal.node_id == Some(node_id) {
                    true => events.publish(signal.event(None)),
                    false => self.unclaimed.push(signal),
                }
            }
        }
    }

    /// Whether a session is being opened on a node whose id is not known yet.
    fn may_claim(&self, node_id: u64) -> bool {
        let mut sessions = self.sessions.values();
        sessions.any(|session| session.place.0 == node_id && session.id.is_none())
    }
}

pub struct Sessions {
    inner: Mutex<Inner>,
    events: Arc<EventBus>,
}

/// A session that is being opened. Dropping it is what ends that: from then on its
/// events go out as they come.
pub struct Opening<'a> {
    sessions: &'a Sessions,
    number: u64,
    place: Place,
}

/// An `EndSession` that is under way.
struct Ending<'a> {
    sessions: &'a Sessions,
    number: Option<u64>,
}

impl Drop for Ending<'_> {
    fn drop(&mut self) {
        let Some(number) = self.number else {
            return;
        };
        let mut inner = self.sessions.lock();
        if let Some(session) = inner.sessions.get_mut(&number) {
            session.ends_running -= 1;
        }
        inner.settle(number, &self.sessions.events);
    }
}

/// What a client or the server has to end when it goes.
pub struct Released {
    pub open: Vec<SessionId>,
    /// These end themselves, and then say so.
    pub opening: Vec<Receiver<EndOutcome>>,
}

impl Sessions {
    pub fn new(events: Arc<EventBus>) -> Self {
        Self {
            inner: Mutex::default(),
            events,
        }
    }

    // Events are published with the lock held, so that they keep their order.
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap()
    }

    pub fn opening(&self, place: Place, owner: Option<Owner>) -> Result<Opening<'_>, ApiError> {
        let mut inner = self.lock();
        if let Some(Owner {
            connection_id,
            key: Some(key),
        }) = &owner
        {
            let mut sessions = inner.sessions.values();
            if sessions.any(|session| session.has_key(*connection_id, key)) {
                return Err(ApiError::invalid_args(format!(
                    "client_session_key '{key}' names a session of this connection already"
                )));
            }
        }
        let number = inner.next;
        inner.next += 1;
        let session = Session {
            place,
            id: None,
            owner,
            start: Some(Start::default()),
            open: false,
            over: false,
            listed: false,
            camera_ended: None,
            ends_running: 0,
            offer: None,
        };
        inner.sessions.insert(number, session);
        Ok(Opening {
            sessions: self,
            number,
            place,
        })
    }

    pub fn signal(&self, signal: Signal) {
        let mut inner = self.lock();
        let node_id = signal.node_id;
        let number = node_id.and_then(|node_id| inner.named(node_id, signal.session_id));
        if let Some(number) = number {
            inner.deliver(number, signal, &self.events);
        } else if node_id.is_some_and(|node_id| inner.may_claim(node_id)) {
            inner.unclaimed.push(signal);
        } else {
            self.events.publish(signal.event(None));
        }
    }

    /// Note the offer that a session is sent anew. Returns the one before, which is
    /// to be noted again if the camera refuses this one.
    pub fn offered(&self, session: SessionId, offer: Option<String>) -> Option<String> {
        let mut inner = self.lock();
        let number = inner.named(session.place.0, session.id)?;
        let session = inner.sessions.get_mut(&number)?;
        std::mem::replace(&mut session.offer, offer)
    }

    /// End a session with `send`, which is its `EndSession`.
    pub async fn end<T>(
        &self,
        session: SessionId,
        end: End,
        send: impl Future<Output = Result<T, ApiError>>,
    ) -> Result<T, ApiError> {
        let number = {
            let mut inner = self.lock();
            let number = inner.named(session.place.0, session.id);
            if let Some(session) = number.and_then(|number| inner.sessions.get_mut(&number)) {
                session.ends_running += 1;
            }
            number
        };
        let _ending = Ending {
            sessions: self,
            number,
        };
        let answer = send.await;
        let existed = match &answer {
            Ok(_) => Some(true),
            Err(error) if status_of(error) == Some(NOT_FOUND) => Some(false),
            Err(_) => None,
        };
        if let Some(existed) = existed {
            self.lock()
                .ended(number, session, end, existed, &self.events);
        }
        answer
    }

    /// The same, but all who ask while an `EndSession` is under way share that one.
    pub async fn stop<T>(
        &self,
        session: SessionId,
        end: End,
        send: impl Future<Output = Result<T, ApiError>>,
    ) -> EndOutcome {
        /// Lets go of whoever waits, also if this is given up.
        struct Shared<'a>(&'a Sessions, SessionId);
        impl Drop for Shared<'_> {
            fn drop(&mut self) {
                self.0.lock().stopping.remove(&self.1);
            }
        }
        let shared = match self.lock().stopping.entry(session) {
            Entry::Occupied(mut waiting) => {
                let (tell, told) = async_channel::bounded(1);
                waiting.get_mut().push(tell);
                Some(told)
            }
            Entry::Vacant(entry) => {
                entry.insert(Vec::new());
                None
            }
        };
        if let Some(told) = shared {
            let given_up = || Err(ApiError::sdk("The camera did not answer EndSession"));
            return told.recv().await.unwrap_or_else(|_| given_up());
        }
        let _shared = Shared(self, session);
        let outcome = match self.end(session, end, send).await {
            Ok(_) => Ok(true),
            Err(error) if status_of(&error) == Some(NOT_FOUND) => Ok(false),
            Err(error) => Err(error),
        };
        let waiting = self.lock().stopping.remove(&session).unwrap_or_default();
        for waiting in waiting {
            let _ = waiting.try_send(outcome.clone());
        }
        outcome
    }

    /// The camera has reported which sessions of this server it has.
    pub fn reported(&self, place: Place, present: &BTreeSet<u16>, restarted: bool) {
        let mut inner = self.lock();
        let end = match restarted {
            true => End::Restarted,
            false => End::Dropped,
        };
        let numbers: Vec<u64> = inner.sessions.keys().copied().collect();
        for number in numbers {
            let Some(session) = inner.sessions.get_mut(&number) else {
                continue;
            };
            if session.place != place {
                continue;
            }
            match (session.id, &mut session.start) {
                (Some(id), _) if present.contains(&id) => session.listed = true,
                (Some(_), _) if session.listed => {
                    session.camera_ended.get_or_insert(end);
                }
                (None, Some(start)) => start.seen.extend(present),
                _ => {}
            }
            inner.settle(number, &self.events);
        }
    }

    pub fn node_removed(&self, node_id: u64) {
        let mut inner = self.lock();
        let of_node = |(number, session): (&u64, &Session)| {
            (session.place.0 == node_id).then_some((*number, session.open))
        };
        let sessions: Vec<_> = inner.sessions.iter().filter_map(of_node).collect();
        for (number, open) in sessions {
            if open {
                inner.close(number, End::NodeRemoved, &self.events);
            } else if let Some(session) = inner.sessions.get_mut(&number) {
                session.over = true;
            }
        }
    }

    /// Take over the sessions of a connection, or of all. Those that are being
    /// opened are not kept.
    pub fn release(&self, connection_id: Option<u64>) -> Released {
        let mut inner = self.lock();
        let mut released = Released {
            open: Vec::new(),
            opening: Vec::new(),
        };
        for session in inner.sessions.values_mut() {
            let Some(owner) = &session.owner else {
                continue;
            };
            if connection_id.is_some_and(|id| id != owner.connection_id) {
                continue;
            }
            if let Some(start) = &mut session.start {
                start.claim = Some(Claim::Released);
                released.opening.push(wait_for(start));
            }
            if let (true, Some(id)) = (session.open, session.id) {
                let place = session.place;
                released.open.push(SessionId { place, id });
            }
        }
        released
    }

    /// The id of an open session, by the key that its client has given it.
    pub fn open_as(&self, place: Place, connection_id: u64, key: &str) -> Option<u16> {
        let inner = self.lock();
        let mut sessions = inner.sessions.values();
        let session = sessions.find(|session| {
            session.is_known_as(place, connection_id, key) && session.open && !session.over
        });
        session.and_then(|session| session.id)
    }

    /// Wait until the request that opens a session is answered. `None` if there is
    /// no such request.
    pub fn opening_as(
        &self,
        place: Place,
        connection_id: u64,
        key: &str,
    ) -> Option<Receiver<EndOutcome>> {
        let mut inner = self.lock();
        let mut sessions = inner.sessions.values_mut();
        let session = sessions.find(|session| session.is_known_as(place, connection_id, key));
        session?.start.as_mut().map(wait_for)
    }

    /// Give up a session that its client is opening. Says, once that is done,
    /// whether the camera had opened it.
    pub fn cancel(
        &self,
        place: Place,
        connection_id: u64,
        key: &str,
    ) -> Option<Receiver<EndOutcome>> {
        let mut inner = self.lock();
        let mut sessions = inner.sessions.values_mut();
        let session = sessions.find(|session| session.is_known_as(place, connection_id, key));
        let start = session?.start.as_mut()?;
        start.claim.get_or_insert(Claim::Stopped);
        Some(wait_for(start))
    }

    pub fn is_opening_as(&self, place: Place, connection_id: u64, key: &str) -> bool {
        let inner = self.lock();
        let mut sessions = inner.sessions.values();
        sessions.any(|session| {
            session.is_known_as(place, connection_id, key) && session.start.is_some()
        })
    }

    pub fn is_opening(&self, place: Place) -> bool {
        let inner = self.lock();
        let mut sessions = inner.sessions.values();
        sessions.any(|session| session.place == place && session.start.is_some())
    }

    pub fn knows(&self, session: SessionId) -> bool {
        let inner = self.lock();
        inner.named(session.place.0, session.id).is_some()
    }
}

fn wait_for(start: &mut Start) -> Receiver<EndOutcome> {
    let (tell, told) = async_channel::bounded(1);
    start.waiting.push(tell);
    told
}

impl Opening<'_> {
    pub fn claim(&self) -> Option<Claim> {
        let inner = self.sessions.lock();
        let session = inner.sessions.get(&self.number)?;
        session.start.as_ref()?.claim
    }

    /// The camera has given the session an id. One that had it before is lost: a
    /// camera numbers its sessions from 0 again when it restarts.
    pub fn has_id(&self, id: u16, offer: Option<&str>) {
        let mut inner = self.sessions.lock();
        let events = &self.sessions.events;
        let same = |(number, session): (&u64, &Session)| {
            (session.place == self.place && session.id == Some(id)).then_some(*number)
        };
        let lost: Vec<u64> = inner.sessions.iter().filter_map(same).collect();
        for number in lost {
            inner.close(number, End::Restarted, events);
            let lost = inner.sessions.get_mut(&number);
            if let Some(start) = lost.and_then(|session| session.start.as_mut()) {
                start.superseded = true;
            }
        }
        let Some(session) = inner.sessions.get_mut(&self.number) else {
            return;
        };
        session.id = Some(id);
        session.offer = offer.map(str::to_string);
        let start = session.start.as_ref();
        session.listed = start.is_some_and(|start| start.seen.contains(&id));
        let node_id = self.place.0;
        for signal in std::mem::take(&mut inner.unclaimed) {
            match signal.node_id == Some(node_id) && signal.session_id == id {
                true => inner.deliver(self.number, signal, events),
                false => inner.unclaimed.push(signal),
            }
        }
    }

    /// Keep the session. Unless that fails, it is open.
    pub fn keep(&self) -> Result<(), Refusal> {
        let mut inner = self.sessions.lock();
        let session = inner.sessions.get_mut(&self.number);
        let Some(session) = session else {
            return Err(Refusal::AlreadyEnded);
        };
        let start = session.start.get_or_insert_default();
        if start.superseded {
            return Err(Refusal::Superseded);
        }
        if let Some(claim) = start.claim {
            return Err(Refusal::Claimed(claim));
        }
        // The clients of one without an owner see the camera's own `End`.
        if session.over || (session.camera_ended.is_some() && session.owner.is_some()) {
            return Err(Refusal::AlreadyEnded);
        }
        session.open = true;
        Ok(())
    }

    /// Note what came of ending a session that is not kept.
    pub fn ended(&self, outcome: EndOutcome) {
        let mut inner = self.sessions.lock();
        let session = inner.sessions.get_mut(&self.number);
        if let Some(start) = session.and_then(|session| session.start.as_mut()) {
            start.outcome = Some(outcome);
        }
    }
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        let mut inner = self.sessions.lock();
        inner.finish(self.number, &self.sessions.events);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::error::DeviceStatus;
    use crate::state::events::EventReceiver;
    use futures_lite::future::{block_on, poll_once, zip};

    const CAMERA: Place = (1, 10);

    fn sessions() -> (Sessions, EventReceiver) {
        let events = Arc::new(EventBus::new());
        let seen = events.subscribe();
        (Sessions::new(events), seen)
    }

    fn client(connection_id: u64) -> Option<Owner> {
        Some(Owner {
            connection_id,
            key: Some("k".into()),
        })
    }

    fn id(id: u16) -> SessionId {
        SessionId { place: CAMERA, id }
    }

    fn open(sessions: &Sessions, owner: Option<Owner>, id: u16) {
        let opening = sessions.opening(CAMERA, owner).unwrap();
        opening.has_id(id, None);
        opening.keep().unwrap();
    }

    fn signal(sessions: &Sessions, id: u16, event_type: &'static str, data: Value) {
        sessions.signal(Signal {
            node_id: Some(CAMERA.0),
            endpoint_id: None,
            session_id: id,
            fabric_index: 1,
            event_type,
            data,
        });
    }

    /// What was published: the type or cause, the connection it is for, and the one
    /// that does not get it.
    fn told(seen: &EventReceiver) -> Vec<(String, Option<u64>, Option<u64>)> {
        let mut told = Vec::new();
        while let Ok(event) = seen.try_recv() {
            let data = &event.payload["data"];
            let what = data.get("cause").unwrap_or(&data["event_type"]);
            told.push((what.as_str().unwrap().into(), event.only, event.except));
        }
        told
    }

    fn one(what: &str, only: Option<u64>) -> Vec<(String, Option<u64>, Option<u64>)> {
        vec![(what.into(), only, None)]
    }

    async fn camera_says(status: Option<u16>) -> Result<(), ApiError> {
        match status {
            None => Ok(()),
            Some(status) => Err(ApiError {
                status: Some(DeviceStatus {
                    status,
                    cluster_status: None,
                }),
                ..ApiError::sdk("refused")
            }),
        }
    }

    /// The client could make nothing of an id that it has not been told.
    #[test]
    fn what_a_camera_says_early_waits_for_the_response() {
        let (sessions, seen) = sessions();
        let opening = sessions.opening(CAMERA, client(5)).unwrap();
        signal(&sessions, 7, "answer", json!({ "sdp": "v=0" }));
        signal(&sessions, 8, "answer", json!({ "sdp": "v=0" }));
        opening.has_id(7, None);
        signal(&sessions, 7, "ice_candidates", json!({}));
        opening.keep().unwrap();
        assert!(told(&seen).is_empty());
        drop(opening);
        let events = told(&seen);
        let types: Vec<&str> = events.iter().map(|(what, ..)| what.as_str()).collect();
        assert_eq!(types, ["answer", "ice_candidates", "answer"]);
        // The last one is of a session that nobody here has opened.
        assert_eq!(
            [events[0].1, events[1].1, events[2].1],
            [Some(5), Some(5), None]
        );

        signal(&sessions, 7, "end", json!({ "reason": 2 }));
        assert_eq!(told(&seen).last().unwrap().0, "peer");
        assert!(!sessions.knows(id(7)));
    }

    #[test]
    fn a_failed_start_tells_its_client_nothing_more() {
        let (sessions, seen) = sessions();
        let opening = sessions.opening(CAMERA, client(5)).unwrap();
        opening.has_id(7, None);
        signal(&sessions, 7, "end", json!({ "reason": 2 }));
        assert_eq!(opening.keep(), Err(Refusal::AlreadyEnded));
        drop(opening);
        assert!(told(&seen).is_empty());
        assert!(sessions.opening(CAMERA, client(5)).is_ok());
    }

    #[test]
    fn an_answer_is_narrowed_to_its_offer_once() {
        let (sessions, seen) = sessions();
        let sdp = |direction: &str| format!("v=0\r\nm=audio 9 X 0\r\na={direction}\r\n");
        let opening = sessions.opening(CAMERA, None).unwrap();
        opening.has_id(7, Some(&sdp("recvonly")));
        opening.keep().unwrap();
        drop(opening);
        for expected in ["sendonly", "sendrecv"] {
            signal(&sessions, 7, "answer", json!({ "sdp": sdp("sendrecv") }));
            let event = seen.try_recv().unwrap();
            assert_eq!(event.payload["data"]["data"]["sdp"], json!(sdp(expected)));
        }
    }

    #[test]
    fn a_session_ends_once_and_not_with_news_for_who_ended_it() {
        block_on(async {
            let (sessions, seen) = sessions();
            open(&sessions, client(5), 7);
            // The camera says `End` while it is asked to end it.
            let (ask, asked) = async_channel::bounded(1);
            let first = sessions.stop(id(7), End::By(6), async {
                let _ = asked.recv().await;
                camera_says(None).await
            });
            let second = sessions.stop(id(7), End::By(8), async {
                unreachable!("the first one is shared");
                #[allow(unreachable_code)]
                Ok::<(), ApiError>(())
            });
            let mut both = Box::pin(zip(first, second));
            assert!(poll_once(&mut both).await.is_none());
            signal(&sessions, 7, "end", json!({ "reason": 2 }));
            ask.send(()).await.unwrap();
            let (first, second) = both.await;
            assert!(first.unwrap() && second.unwrap());
            let expected = [
                ("end".to_string(), Some(5), None),
                ("other_connection".to_string(), Some(5), Some(6)),
            ];
            assert_eq!(told(&seen), expected);
            // Nobody knows it any more, but the camera decides what there is.
            let again = sessions.stop(id(7), End::By(6), camera_says(Some(NOT_FOUND)));
            assert!(!again.await.unwrap());
            assert!(told(&seen).is_empty());
        });
    }

    #[test]
    fn a_session_that_the_camera_will_not_end_stays() {
        block_on(async {
            let (sessions, seen) = sessions();
            open(&sessions, client(5), 7);
            let stop = sessions.stop(id(7), End::By(5), camera_says(Some(1)));
            assert!(stop.await.is_err());
            assert!(sessions.knows(id(7)) && told(&seen).is_empty());
            let never = std::future::pending::<Result<(), ApiError>>();
            let mut given_up = Box::pin(sessions.stop(id(7), End::By(5), never));
            assert!(poll_once(&mut given_up).await.is_none());
            drop(given_up);
            let stop = sessions.stop(id(7), End::Released, camera_says(None));
            assert!(stop.await.unwrap());
            assert!(!sessions.knows(id(7)) && told(&seen).is_empty());
        });
    }

    #[test]
    fn only_a_session_that_was_listed_can_be_missing() {
        let (sessions, seen) = sessions();
        open(&sessions, client(5), 7);
        let none = BTreeSet::new();
        sessions.reported(CAMERA, &none, false);
        assert!(told(&seen).is_empty());
        sessions.reported(CAMERA, &BTreeSet::from([7]), false);
        sessions.reported((1, 11), &none, false);
        assert!(told(&seen).is_empty());
        sessions.reported(CAMERA, &none, true);
        assert_eq!(told(&seen), one("camera_restarted", Some(5)));

        // Listed before the camera has answered the offer.
        let opening = sessions.opening(CAMERA, client(5)).unwrap();
        sessions.reported(CAMERA, &BTreeSet::from([8]), false);
        opening.has_id(8, None);
        opening.keep().unwrap();
        drop(opening);
        sessions.reported(CAMERA, &none, false);
        assert_eq!(told(&seen), one("camera_dropped", Some(5)));
    }

    #[test]
    fn an_id_that_comes_back_names_the_new_session() {
        let (sessions, seen) = sessions();
        open(&sessions, client(5), 0);
        let slow = sessions.opening(CAMERA, client(6)).unwrap();
        slow.has_id(0, None);
        assert_eq!(told(&seen), one("camera_restarted", Some(5)));
        open(&sessions, client(7), 0);
        assert_eq!(slow.keep(), Err(Refusal::Superseded));
        drop(slow);
        signal(&sessions, 0, "answer", json!({ "sdp": "" }));
        assert_eq!(told(&seen), one("answer", Some(7)));
    }

    #[test]
    fn a_key_names_a_session_of_one_connection() {
        let (sessions, _seen) = sessions();
        open(&sessions, client(5), 7);
        assert_eq!(sessions.open_as(CAMERA, 5, "k"), Some(7));
        assert_eq!(sessions.open_as(CAMERA, 6, "k"), None);
        assert_eq!(sessions.open_as((1, 11), 5, "k"), None);
        assert!(sessions.opening((2, 1), client(5)).is_err());

        let opening = sessions.opening(CAMERA, client(6)).unwrap();
        let given_up = sessions.cancel(CAMERA, 6, "k").unwrap();
        assert_eq!(opening.claim(), Some(Claim::Stopped));
        opening.has_id(8, None);
        assert_eq!(opening.keep(), Err(Refusal::Claimed(Claim::Stopped)));
        opening.ended(Ok(true));
        assert!(given_up.try_recv().is_err());
        drop(opening);
        assert!(given_up.try_recv().unwrap().unwrap());
        assert!(sessions.cancel(CAMERA, 5, "k").is_none(), "it is open");
    }

    #[test]
    fn a_connection_that_closes_takes_its_sessions_along() {
        let (sessions, _seen) = sessions();
        open(&sessions, client(5), 7);
        open(&sessions, client(6), 8);
        open(&sessions, None, 9);
        let opening = sessions
            .opening(
                CAMERA,
                Some(Owner {
                    connection_id: 5,
                    key: None,
                }),
            )
            .unwrap();
        let released = sessions.release(Some(5));
        assert_eq!(released.open, [id(7)]);
        assert_eq!(released.opening.len(), 1);
        assert_eq!(opening.claim(), Some(Claim::Released));
        assert_eq!(sessions.release(None).open, [id(7), id(8)]);
    }

    #[test]
    fn a_removed_node_ends_its_sessions() {
        let (sessions, seen) = sessions();
        open(&sessions, client(5), 7);
        let opening = sessions.opening(CAMERA, client(6)).unwrap();
        opening.has_id(8, None);
        sessions.node_removed(2);
        assert!(told(&seen).is_empty());
        sessions.node_removed(CAMERA.0);
        assert_eq!(told(&seen), one("node_removed", Some(5)));
        assert_eq!(opening.keep(), Err(Refusal::AlreadyEnded));
    }
}
