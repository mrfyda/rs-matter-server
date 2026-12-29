//! Sessions, from the offer that opens one to the command that ends it.

use futures_util::future::join_all;
use serde_json::Value;

use crate::monitor::unreachable;
use crate::protocol::error::ApiError;
use crate::state::ServerContext;

use super::device::{Camera, EndReason};
use super::errors::{private, Incompatible, Mismatch};
use super::policy::{AudioHints, Track, VideoHints};
use super::provider::ProviderRequest;
use super::sdp::{decode_limits, DecodeLimits, NoVideoCodec, Offer};
use super::sessions::{Claim, End, EndOutcome, Opening, Owner, Place, Refusal};
use super::state::{provider_revision, CameraState, WEBRTC_PROVIDER};
use super::streams::{names, within_limit, Audio, Streams, Video, VideoWanted};
use super::types::{value_of, Feature, VIDEO_CODECS};

/// What a client says of the video it wants.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct VideoAsked {
    /// Names as in `VIDEO_CODECS`, the best one first.
    pub codecs: Option<Vec<String>>,
    pub hints: VideoHints,
}

pub struct StartRequest {
    pub owner: Owner,
    pub usage: u32,
    /// The client's offer. `None` if the camera is to make one.
    pub offer: Option<Offer>,
    /// What to send, but for the streams.
    pub request: ProviderRequest,
    pub video: Track<VideoAsked>,
    pub audio: Track<AudioHints>,
    pub allow_eviction: bool,
    pub talkback: bool,
}

#[derive(Debug)]
pub struct Started {
    pub session_id: u16,
    pub video: Option<Video>,
    pub audio: Option<Audio>,
    /// Whether the client's sound reaches the camera's speaker.
    pub talkback: bool,
}

/// Open a session for a client, with streams that suit both.
pub async fn start(camera: Camera<'_>, request: StartRequest) -> Result<Started, ApiError> {
    let cameras = &camera.server.cameras;
    let opening = cameras
        .sessions
        .opening(camera.place, Some(request.owner.clone()))?;
    let _turn = cameras.turns.take(camera.place).await;
    unless_claimed(&opening)?;
    let mut streams = Streams::new(camera, camera.streaming_state()?);
    let started = establish(camera, &opening, request, &mut streams).await;
    streams.settle(started.is_ok()).await;
    started
}

async fn establish(
    camera: Camera<'_>,
    opening: &Opening<'_>,
    request: StartRequest,
    streams: &mut Streams<'_>,
) -> Result<Started, ApiError> {
    let offer = request.offer.as_ref();
    let video = choose_video(&request, streams).await?;
    unless_claimed(opening)?;
    let audio = match &request.audio {
        Track::Declined => None,
        track => {
            let hints = track.hints().cloned().unwrap_or_default();
            let refused = offer.is_some_and(|offer| !offer.audio.receives());
            let found = if refused {
                let requested = hints.codecs.clone().unwrap_or_default();
                Err(unavailable("audio", Mismatch::Offer, requested))
            } else {
                let offered = offer.and_then(|offer| offer.audio.codecs());
                streams.audio(request.usage, offered, &hints).await
            };
            unless_left_to_server(track, found)?
        }
    };
    if video.is_none() && audio.is_none() {
        return Err(Incompatible::new(Mismatch::NoMedia).into());
    }
    unless_claimed(opening)?;

    let mut message = request.request;
    let revision = provider_revision(&camera.attributes()?, camera.place.1);
    let video_id = video.as_ref().map(|video| video.id);
    let audio_id = audio.as_ref().map(|audio| audio.id);
    message.set_streams(video_id, audio_id, revision)?;
    let answer = camera.offer(&message).await;
    let (session_id, _) = answer.map_err(|error| {
        let privacy = camera.state().map(|state| state.privacy);
        let privacy = privacy.unwrap_or(streams.state.privacy);
        private(error, &privacy.forbids_session(request.usage))
    })?;
    opening.has_id(session_id, message.sdp());
    keep(camera, opening, session_id).await?;
    let speaks = offer.is_some_and(|offer| !offer.sending_audio.is_empty());
    let hears = matches!(streams.state.talk_support, Some(1 | 2));
    Ok(Started {
        session_id,
        talkback: request.talkback && speaks && hears && audio.is_some(),
        video,
        audio,
    })
}

async fn choose_video(
    request: &StartRequest,
    streams: &mut Streams<'_>,
) -> Result<Option<Video>, ApiError> {
    if request.video == Track::Declined {
        return Ok(None);
    }
    let asked = request.video.hints().cloned().unwrap_or_default();
    let offer = request.offer.as_ref();
    let missing = if offer.is_some_and(|offer| !offer.video.receives()) {
        Some(Mismatch::Offer)
    } else if streams.state.features.lacks(Feature::Video) {
        Some(Mismatch::Feature(Feature::Video))
    } else {
        None
    };
    if let Some(reason) = missing {
        let requested = asked.codecs.unwrap_or_default();
        return unless_left_to_server(&request.video, Err(unavailable("video", reason, requested)));
    }
    let codec = choose_codec(&streams.state, offer, asked.codecs.as_deref())?;
    let wanted = VideoWanted {
        usage: request.usage,
        codec,
        limits: decode_limits(offer, codec).unwrap_or_else(DecodeLimits::default),
        hints: asked.hints,
        allow_eviction: request.allow_eviction,
    };
    streams.video(&wanted).await.map(Some)
}

/// The camera's first codec that the offer can decode, or the client's first one if
/// it has named any.
fn choose_codec(
    state: &CameraState,
    offer: Option<&Offer>,
    stated: Option<&[String]>,
) -> Result<u32, ApiError> {
    let mut codecs = state.video_codecs();
    if codecs.is_empty() {
        codecs = (0..VIDEO_CODECS.len() as u32).collect();
    }
    let none = |reason, camera: &[u32], requested: Vec<String>| Incompatible {
        track: Some("video"),
        device: names(VIDEO_CODECS, camera),
        requested,
        ..Incompatible::new(reason)
    };
    if let Some(offer) = offer {
        codecs = offer
            .decodable_video(&codecs)
            .map_err(|refused| match refused {
                NoVideoCodec::NotOffered(offered) => none(Mismatch::Codec, &codecs, offered),
                NoVideoCodec::UnreadableLimit(offered) => none(Mismatch::Level, &codecs, offered),
            })?;
    }
    let Some(stated) = stated else {
        return Ok(codecs[0]);
    };
    let stated_codecs = stated
        .iter()
        .filter_map(|name| value_of(VIDEO_CODECS, name));
    let mut usable = stated_codecs.filter(|codec| codecs.contains(codec));
    let found = usable.next();
    found.ok_or_else(|| none(Mismatch::Codec, &codecs, stated.to_vec()).into())
}

fn unavailable(track: &'static str, reason: Mismatch, requested: Vec<String>) -> ApiError {
    Incompatible {
        track: Some(track),
        requested,
        ..Incompatible::new(reason)
    }
    .into()
}

/// A session goes without a track that its client did not ask for, if the camera
/// has none to give.
fn unless_left_to_server<Hints, T>(
    track: &Track<Hints>,
    found: Result<T, ApiError>,
) -> Result<Option<T>, ApiError> {
    match found {
        Ok(found) => Ok(Some(found)),
        Err(error) if matches!(track, Track::LeftToServer) && !unreachable(&error) => {
            log::info!("A session starts without one of its tracks: {error}");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn unless_claimed(opening: &Opening<'_>) -> Result<(), ApiError> {
    match opening.claim() {
        Some(claim) => Err(ApiError::sdk(format!(
            "The session was given up before the offer: {}",
            why_claimed(claim)
        ))),
        None => Ok(()),
    }
}

fn why_claimed(claim: Claim) -> &'static str {
    match claim {
        Claim::Released => "its connection has closed, or the server is stopping",
        Claim::Stopped => "camera_stop_stream has named its client_session_key",
    }
}

/// Keep a session that the camera has opened, or end it if it is not wanted.
async fn keep(camera: Camera<'_>, opening: &Opening<'_>, id: u16) -> Result<(), ApiError> {
    let why = match opening.keep() {
        Ok(()) => return Ok(()),
        Err(Refusal::Superseded) => {
            return Err(ApiError::sdk(format!(
                "The camera has given the id {id} of the new session to another one"
            )))
        }
        Err(Refusal::AlreadyEnded) => "it has ended",
        Err(Refusal::Claimed(claim)) => why_claimed(claim),
    };
    let ending = end(camera, id, End::Released);
    let too_late = || {
        Err(ApiError::sdk(
            "The camera did not answer EndSession in time",
        ))
    };
    let outcome = within_limit(ending).await.unwrap_or_else(too_late);
    let mut details = format!("Session {id} was given up while it was opened: {why}");
    if let Err(error) = &outcome {
        details = format!("{details}. The camera may still have it: {}", error.details);
        camera.server.cameras.watch.look_again(camera.place);
    }
    opening.ended(outcome);
    Err(ApiError::sdk(details))
}

/// Send `EndSession`, or wait for the one that is under way.
pub async fn end(camera: Camera<'_>, id: u16, end: End) -> EndOutcome {
    let sessions = &camera.server.cameras.sessions;
    let send = camera.end_session(id, EndReason::UserHangup);
    sessions.stop(camera.session(id), end, send).await
}

/// End the session that a client knows by a key of its own, also while it is being
/// opened.
pub async fn stop_by_key(camera: Camera<'_>, connection_id: u64, key: &str) -> EndOutcome {
    let sessions = &camera.server.cameras.sessions;
    if let Some(id) = sessions.open_as(camera.place, connection_id, key) {
        return end(camera, id, End::By(connection_id)).await;
    }
    match sessions.cancel(camera.place, connection_id, key) {
        Some(given_up) => given_up.recv().await.unwrap_or(Ok(false)),
        None => Ok(false),
    }
}

/// End the sessions of a connection that has closed, or of all as the server stops.
pub async fn release(server: &ServerContext, connection_id: Option<u64>) {
    let released = server.cameras.sessions.release(connection_id);
    if released.open.is_empty() && released.opening.is_empty() {
        return;
    }
    let ends = released.open.into_iter().map(|session| async move {
        let camera = Camera::new(server, session.place);
        if let Err(error) = end(camera, session.id, End::Released).await {
            let (node_id, id) = (session.place.0, session.id);
            log::warn!("Could not end session {id} of node {node_id}: {error}");
        }
    });
    let opening = released.opening.iter().map(|given_up| given_up.recv());
    let all = futures_lite::future::zip(join_all(ends), join_all(opening));
    if within_limit(all).await.is_none() {
        log::warn!("Not all cameras have ended their sessions in time");
    }
}

/// Send a command that a client has worded itself. The answer to an offer is what
/// the camera says, and to anything else nothing.
pub async fn provide(
    server: &ServerContext,
    place: Place,
    mut request: ProviderRequest,
) -> Result<Value, ApiError> {
    let camera = Camera::new(server, place);
    let attributes = camera.attributes()?;
    if super::state::missing_clusters(&attributes, place.1).contains(&WEBRTC_PROVIDER) {
        return Err(ApiError::invalid_args(format!(
            "Endpoint {} has no WebRTC Transport Provider cluster",
            place.1
        )));
    }
    if !request.command.is_offer() {
        return camera.provide(&request).await.map(|_| Value::Null);
    }
    request.select_streams(provider_revision(&attributes, place.1))?;

    let sessions = &server.cameras.sessions;
    let known = request.session_id().map(|id| camera.session(id));
    if let Some(session) = known.filter(|session| sessions.knows(*session)) {
        let before = sessions.offered(session, request.sdp().map(str::to_string));
        let answer = camera.offer(&request).await;
        if answer.is_err() {
            sessions.offered(session, before);
        }
        return answer.map(|(_, answer)| answer);
    }
    let opening = sessions.opening(place, None)?;
    if let Some(session) = known {
        opening.has_id(session.id, request.sdp());
    }
    let (id, answer) = camera.offer(&request).await?;
    if known.is_none() {
        opening.has_id(id, request.sdp());
    }
    opening
        .keep()
        .map_err(|_| ApiError::sdk(format!("Session {id} has ended while it was opened")))?;
    Ok(answer)
}
