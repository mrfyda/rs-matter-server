//! The `camera_*` commands: what clients say and get, in the protocol's terms.

use serde_json::{json, Value};

use crate::camera::candidates::{self, Name};
use crate::camera::capture::{self, SnapshotRequest};
use crate::camera::device::Camera;
use crate::camera::errors::{in_use, status_of, INVALID_IN_STATE, NOT_FOUND};
use crate::camera::policy::{AudioHints, Track, VideoHints};
use crate::camera::provider::{unknown_key, ProviderCommand, ProviderRequest};
use crate::camera::sdp::{without_talkback, Offer};
use crate::camera::sessions::{End, Owner};
use crate::camera::snapshots::SnapshotHints;
use crate::camera::start::{self, StartRequest, VideoAsked};
use crate::camera::state::{sessions, CameraState};
use crate::camera::streams::{names, Audio, Video};
use crate::camera::types::{
    name_of, value_of, Feature, Overlays, Resolution, ResolutionTarget, StreamKind, AUDIO_CODECS,
    IMAGE_CODECS, STREAM_USAGES, TALK_SUPPORT, USAGE_INTERNAL, VIDEO_CODECS,
};
use crate::protocol::error::{ApiError, ApiResult};
use crate::protocol::message::Args;

use super::read::require_device;
use super::CallContext;

const NODE: &str = "node_id";
const ENDPOINT: &str = "endpoint_id";
const SESSION: &str = "webrtc_session_id";
const KEY: &str = "client_session_key";

pub async fn get_capabilities(args: &Args, context: CallContext<'_>) -> ApiResult {
    let camera = target(args, context, "camera_get_capabilities", &[])?;
    let state = camera.state()?;
    let listed = sessions(&camera.attributes()?, camera.place.1).unwrap_or_default();
    let own_id = context.server.own_node_id();
    let listed = listed.iter().map(|session| {
        json!({
            "webrtc_session_id": session.id,
            "peer_node_id": session.peer_node_id,
            "peer_endpoint_id": session.peer_endpoint_id,
            "stream_usage": name_of(STREAM_USAGES, session.usage),
            "video_stream_ids": session.videos,
            "audio_stream_ids": session.audios,
            "established_by_this_server": Some(session.peer_node_id) == own_id,
        })
    });
    let mut wire = json!({
        "privacy": present([
            ("soft_recording_mode_enabled", state.privacy.soft_recording.map(Value::from)),
            ("soft_livestream_mode_enabled", state.privacy.soft_livestream.map(Value::from)),
            ("hard_mode_on", state.privacy.hard.map(Value::from)),
        ]),
        "video": video_capabilities(&state),
        "audio": audio_capabilities(&state),
        "snapshot": { "capabilities": state.snapshot_capabilities.iter().map(|capability| json!({
            "resolution": capability.resolution.to_json(),
            "max_frame_rate": capability.max_frame_rate,
            "image_codec": name_of(IMAGE_CODECS, capability.codec),
            "requires_encoded_pixels": capability.requires_encoded_pixels,
            "requires_hardware_encoder": capability.requires_hardware_encoder,
        })).collect::<Vec<_>>() },
        "limits": limits(&state),
        "allocated": allocated(&camera, &state),
        "sessions": listed.collect::<Vec<_>>(),
    });
    if let Some(features) = state.features.names() {
        wire["features"] = features.into();
    }
    Ok(wire)
}

/// An object without the members that the camera says nothing of.
fn present<const N: usize>(members: [(&str, Option<Value>); N]) -> Value {
    let members = members.into_iter();
    let stated = members.filter_map(|(name, value)| Some((name.to_string(), value?)));
    Value::Object(stated.collect())
}

fn video_capabilities(state: &CameraState) -> Value {
    let sensor = state.sensor.as_ref();
    let hdr = state.features.has(Feature::HighDynamicRange);
    let points = state.rate_distortion_points.iter().map(|point| {
        json!({
            "codec": name_of(VIDEO_CODECS, point.codec),
            "resolution": point.resolution.to_json(),
            "min_bit_rate": point.min_bit_rate,
        })
    });
    let max_hdr_fps = sensor.and_then(|sensor| sensor.max_hdr_fps);
    present([
        ("sensor", sensor.map(|sensor| sensor.resolution.to_json())),
        ("min_viewport", state.min_viewport.map(Resolution::to_json)),
        ("max_fps", sensor.map(|sensor| sensor.max_fps.into())),
        ("max_hdr_fps", max_hdr_fps.map(Value::from)),
        ("hdr_capable", sensor.map(|_| hdr.unwrap_or(false).into())),
        ("rate_distortion_points", Some(points.collect())),
        (
            "codecs",
            Some(names(VIDEO_CODECS, &state.video_codecs()).into()),
        ),
    ])
}

fn audio_capabilities(state: &CameraState) -> Value {
    let microphone = state.microphone.clone().unwrap_or_default();
    let channels = state.microphone.as_ref();
    let channels = channels.map(|microphone| microphone.channels.into());
    let talk = state.talk_support;
    present([
        (
            "codecs",
            Some(names(AUDIO_CODECS, &microphone.codecs).into()),
        ),
        ("channels", channels),
        ("sample_rates", Some(microphone.sample_rates.into())),
        ("bit_depths", Some(microphone.bit_depths.into())),
        (
            "two_way_talk_support",
            talk.map(|talk| name_of(TALK_SUPPORT, talk).into()),
        ),
    ])
}

fn limits(state: &CameraState) -> Value {
    let usages = |usages: &[u32]| Some(names(STREAM_USAGES, usages).into());
    present([
        (
            "max_encoded_pixel_rate",
            state.max_encoded_pixel_rate.map(Value::from),
        ),
        (
            "max_concurrent_encoders",
            state.max_concurrent_encoders.map(Value::from),
        ),
        (
            "max_network_bandwidth",
            state.max_network_bandwidth.map(Value::from),
        ),
        ("supported_stream_usages", usages(&state.supported_usages)),
        ("stream_usage_priorities", usages(&state.usage_priorities)),
    ])
}

fn allocated(camera: &Camera<'_>, state: &CameraState) -> Value {
    let leases = &camera.server.cameras.leases;
    let own = |kind, id| leases.has(camera.place, kind, id);
    let video = state.videos.iter().map(|stream| {
        let range = &stream.range;
        json!({
            "video_stream_id": stream.id,
            "stream_usage": name_of(STREAM_USAGES, stream.usage),
            "video_codec": name_of(VIDEO_CODECS, range.codec),
            "min_resolution": range.min_resolution.to_json(),
            "max_resolution": range.max_resolution.to_json(),
            "min_frame_rate": range.min_frame_rate,
            "max_frame_rate": range.max_frame_rate,
            "min_bit_rate": range.min_bit_rate,
            "max_bit_rate": range.max_bit_rate,
            "reference_count": stream.reference_count,
            "allocated_by_server": own(StreamKind::Video, stream.id),
            "watermark_enabled": range.overlays.watermark.unwrap_or(false),
            "osd_enabled": range.overlays.osd.unwrap_or(false),
        })
    });
    let audio = state.audios.iter().map(|stream| {
        let settings = &stream.settings;
        json!({
            "audio_stream_id": stream.id,
            "stream_usage": name_of(STREAM_USAGES, stream.usage),
            "audio_codec": name_of(AUDIO_CODECS, settings.codec),
            "channel_count": settings.channel_count,
            "sample_rate": settings.sample_rate,
            "bit_rate": settings.bit_rate,
            "bit_depth": settings.bit_depth,
            "reference_count": stream.reference_count,
            "allocated_by_server": own(StreamKind::Audio, stream.id),
        })
    });
    let snapshot = state.snapshots.iter().map(|stream| {
        json!({
            "snapshot_stream_id": stream.id,
            "image_codec": name_of(IMAGE_CODECS, stream.codec),
            "min_resolution": stream.min_resolution.to_json(),
            "max_resolution": stream.max_resolution.to_json(),
            "reference_count": stream.reference_count,
            "allocated_by_server": own(StreamKind::Snapshot, stream.id),
            "frame_rate": stream.frame_rate,
            "encoded_pixels": stream.encoded_pixels,
            "hardware_encoder": stream.hardware_encoder,
            "watermark_enabled": stream.overlays.watermark.unwrap_or(false),
            "osd_enabled": stream.overlays.osd.unwrap_or(false),
        })
    });
    json!({
        "video": video.collect::<Vec<_>>(),
        "audio": audio.collect::<Vec<_>>(),
        "snapshot": snapshot.collect::<Vec<_>>(),
    })
}

pub async fn start_stream(args: &Args, context: CallContext<'_>) -> ApiResult {
    let keys = [
        "stream_usage",
        "sdp",
        "video",
        "audio",
        "ice_servers",
        "ice_transport_policy",
        "metadata_enabled",
        "allow_eviction",
        "talkback",
        KEY,
    ];
    let camera = target(args, context, "camera_start_stream", &keys)?;
    let started = start::start(camera, start_request(args, context)?).await?;
    let mode = match args.str("sdp")? {
        Some(_) => "provide_offer",
        None => "solicit_offer",
    };
    Ok(json!({
        "webrtc_session_id": started.session_id,
        "mode": mode,
        "video": started.video.as_ref().map(video_to_json),
        "audio": started.audio.as_ref().map(audio_to_json),
        "talkback": started.talkback,
    }))
}

fn start_request(args: &Args, context: CallContext<'_>) -> Result<StartRequest, ApiError> {
    let usage = args.req_str("stream_usage")?;
    let usage = value_of(STREAM_USAGES, usage)
        .filter(|usage| *usage != USAGE_INTERNAL)
        .ok_or_else(|| {
            ApiError::invalid_args(format!(
                "stream_usage must be Recording, Analysis or LiveView, not '{usage}'"
            ))
        })?;
    let sdp = args.str("sdp")?;
    let talkback = args.bool_or("talkback", false)?;
    if talkback && sdp.is_none() {
        return Err(ApiError::invalid_args(
            "talkback needs an sdp: without one, the answer decides who talks",
        ));
    }
    let offer = sdp.map(Offer::read);
    let mut message = json!({
        "streamUsage": usage,
        "metadataEnabled": args.bool_or("metadata_enabled", false)?,
    });
    for name in ["ice_servers", "ice_transport_policy"] {
        if let Some(value) = args.value(name) {
            message[name] = value;
        }
    }
    let command = match (sdp, &offer) {
        (Some(sdp), Some(offer)) => {
            let silent = talkback || offer.sending_audio.is_empty();
            message["webRtcSessionId"] = Value::Null;
            message["sdp"] = match silent {
                true => sdp.into(),
                false => without_talkback(sdp).into(),
            };
            ProviderCommand::ProvideOffer
        }
        _ => ProviderCommand::SolicitOffer,
    };
    Ok(StartRequest {
        owner: Owner {
            connection_id: context.connection_id,
            key: session_key(args)?,
        },
        usage,
        offer,
        request: ProviderRequest::parse(command, &message)?,
        video: track(args, "video", video_asked)?,
        audio: track(args, "audio", audio_hints)?,
        allow_eviction: args.bool_or("allow_eviction", true)?,
        talkback,
    })
}

/// What a client says of a track: `false`, an object, or nothing.
fn track<Hints>(
    args: &Args,
    name: &str,
    hints: impl Fn(&Args) -> Result<Hints, ApiError>,
) -> Result<Track<Hints>, ApiError> {
    match args.value(name) {
        None => Ok(Track::LeftToServer),
        Some(Value::Bool(false)) => Ok(Track::Declined),
        Some(stated @ Value::Object(_)) => hints(&Args::new(stated)).map(Track::Asked),
        Some(_) => Err(ApiError::invalid_args(format!(
            "{name} must be an object or false"
        ))),
    }
}

fn video_asked(args: &Args) -> Result<VideoAsked, ApiError> {
    let keys = [
        "codecs",
        "min_resolution",
        "max_resolution",
        "min_frame_rate",
        "max_frame_rate",
        "min_bit_rate",
        "max_bit_rate",
        "watermark_enabled",
        "osd_enabled",
    ];
    refuse_others(args, "video", &keys)?;
    Ok(VideoAsked {
        codecs: codecs(args)?,
        hints: VideoHints {
            min_resolution: resolution(args, "min_resolution")?,
            max_resolution: resolution(args, "max_resolution")?,
            min_frame_rate: positive(args, "min_frame_rate", u16::MAX.into())?,
            max_frame_rate: positive(args, "max_frame_rate", u16::MAX.into())?,
            min_bit_rate: positive(args, "min_bit_rate", u32::MAX)?,
            max_bit_rate: positive(args, "max_bit_rate", u32::MAX)?,
            overlays: overlays(args)?,
        },
    })
}

fn audio_hints(args: &Args) -> Result<AudioHints, ApiError> {
    let keys = ["codecs", "channel_count", "sample_rate", "bit_rate"];
    refuse_others(args, "audio", &keys)?;
    Ok(AudioHints {
        codecs: codecs(args)?,
        channel_count: positive(args, "channel_count", 8)?,
        sample_rate: positive(args, "sample_rate", u32::MAX)?,
        bit_rate: positive(args, "bit_rate", u32::MAX)?,
    })
}

fn video_to_json(video: &Video) -> Value {
    let range = &video.range;
    let mut wire = json!({
        "stream_id": video.id,
        "codec": name_of(VIDEO_CODECS, range.codec),
        "resolution": {
            "min": range.min_resolution.to_json(),
            "max": range.max_resolution.to_json(),
        },
        "frame_rate": { "min": range.min_frame_rate, "max": range.max_frame_rate },
        "bit_rate": { "min": range.min_bit_rate, "max": range.max_bit_rate },
        "provenance": video.provenance.name(),
        "watermark_enabled": range.overlays.watermark.unwrap_or(false),
        "osd_enabled": range.overlays.osd.unwrap_or(false),
        "degraded": video.degraded,
    });
    if !video.evicted.is_empty() {
        wire["evicted_stream_ids"] = video.evicted.clone().into();
    }
    if let Some(narrowed) = &video.narrowed {
        let size = narrowed.max_resolution.map(Resolution::to_json);
        wire["narrowed_by_encoder_budget"] = present([
            ("max_frame_rate", narrowed.max_frame_rate.map(Value::from)),
            ("max_resolution", size),
        ]);
    }
    wire
}

fn audio_to_json(audio: &Audio) -> Value {
    let settings = &audio.settings;
    json!({
        "stream_id": audio.id,
        "codec": name_of(AUDIO_CODECS, settings.codec),
        "channel_count": settings.channel_count,
        "sample_rate": settings.sample_rate,
        "bit_rate": settings.bit_rate,
        "bit_depth": settings.bit_depth,
        "provenance": audio.provenance.name(),
    })
}

pub async fn stop_stream(args: &Args, context: CallContext<'_>) -> ApiResult {
    let camera = target(args, context, "camera_stop_stream", &[SESSION, KEY])?;
    let connection_id = context.connection_id;
    let ended = match session_name(args, context)? {
        Name::Id(id) => start::end(camera, id, End::By(connection_id)).await?,
        Name::Key(_, key) => start::stop_by_key(camera, connection_id, &key).await?,
    };
    Ok(json!({ "ended": ended }))
}

pub async fn provide_answer(args: &Args, context: CallContext<'_>) -> ApiResult {
    let camera = target(args, context, "camera_provide_answer", &[SESSION, "sdp"])?;
    let message = json!({
        SESSION: args.req_u16(SESSION)?,
        "sdp": args.req_str("sdp")?,
    });
    let request = ProviderRequest::parse(ProviderCommand::ProvideAnswer, &message)?;
    start::provide(context.server, camera.place, request).await
}

pub async fn provide_ice_candidates(args: &Args, context: CallContext<'_>) -> ApiResult {
    let keys = [SESSION, KEY, "ice_candidates"];
    let camera = target(args, context, "camera_provide_ice_candidates", &keys)?;
    let name = session_name(args, context)?;
    // The id is filled in when they are sent.
    let message = json!({
        SESSION: 0,
        "ice_candidates": args.req_array("ice_candidates")?,
    });
    let command = ProviderCommand::ProvideIceCandidates;
    let candidates = ProviderRequest::parse(command, &message)?.take_candidates();
    candidates::send(camera, name, candidates).await?;
    Ok(Value::Null)
}

pub async fn snapshot(args: &Args, context: CallContext<'_>) -> ApiResult {
    let keys = [
        "max_resolution",
        "resolution",
        "codec",
        "watermark_enabled",
        "osd_enabled",
    ];
    let camera = target(args, context, "camera_snapshot", &keys)?;
    let codec = args.str("codec")?.map(|name| {
        let codec = value_of(IMAGE_CODECS, name);
        codec.ok_or_else(|| {
            ApiError::invalid_args(format!("codec must be JPEG or HEIC, not {name}"))
        })
    });
    let request = SnapshotRequest {
        hints: SnapshotHints {
            codec: codec.transpose()?,
            max_resolution: resolution(args, "max_resolution")?,
            target: resolution_target(args, "resolution")?,
        },
        overlays: overlays(args)?,
    };
    let taken = capture::snapshot(camera, &request).await?;
    Ok(json!({
        "data": taken.picture.data,
        "codec": name_of(IMAGE_CODECS, taken.picture.codec),
        "resolution": taken.picture.resolution.to_json(),
        "degraded": taken.degraded,
        "stream_id": taken.stream_id,
        "provenance": taken.provenance.name(),
    }))
}

pub async fn release_stream(args: &Args, context: CallContext<'_>) -> ApiResult {
    let camera = target(
        args,
        context,
        "camera_release_stream",
        &["kind", "stream_id"],
    )?;
    let kind = args.req_str("kind")?;
    let kind = StreamKind::named(kind).ok_or_else(|| {
        ApiError::invalid_args(format!(
            "kind must be video, audio or snapshot, not '{kind}'"
        ))
    })?;
    let id = args.req_u16("stream_id")?;
    let cameras = &context.server.cameras;
    let _turn = cameras.turns.take(camera.place).await;
    let references = camera.state()?.references(kind, id).unwrap_or(0);
    let released = camera.deallocate(kind, id).await;
    if released.is_ok() || released.as_ref().err().and_then(status_of) == Some(NOT_FOUND) {
        cameras.leases.forget(camera.place, kind, id);
    }
    match released {
        Ok(()) => Ok(Value::Null),
        Err(error) if status_of(&error) == Some(INVALID_IN_STATE) => {
            Err(in_use(id, references, error.status))
        }
        Err(error) => Err(error),
    }
}

/// The camera that a command is for. `keys` are what it takes besides.
fn target<'a>(
    args: &Args,
    context: CallContext<'a>,
    command: &str,
    keys: &[&'static str],
) -> Result<Camera<'a>, ApiError> {
    let keys: Vec<&'static str> = [NODE, ENDPOINT].iter().chain(keys).copied().collect();
    refuse_others(args, command, &keys)?;
    let place = (require_device(args, context)?, args.req_u16(ENDPOINT)?);
    Ok(Camera::new(context.server, place))
}

/// Refuse what a client may take to have an effect.
pub fn refuse_others(args: &Args, subject: &str, keys: &[&'static str]) -> Result<(), ApiError> {
    let stated = args.raw().as_object().into_iter().flatten();
    let mut others = stated.filter(|(key, _)| !keys.contains(&key.as_str()));
    match others.next() {
        Some((key, _)) => Err(unknown_key(subject, key, keys.iter().copied())),
        None => Ok(()),
    }
}

fn session_name(args: &Args, context: CallContext<'_>) -> Result<Name, ApiError> {
    match (args.u16(SESSION)?, session_key(args)?) {
        (Some(id), None) => Ok(Name::Id(id)),
        (None, Some(key)) => Ok(Name::Key(context.connection_id, key)),
        _ => Err(ApiError::invalid_args(format!(
            "Name the session by either {SESSION} or {KEY}"
        ))),
    }
}

fn session_key(args: &Args) -> Result<Option<String>, ApiError> {
    let Some(key) = args.str(KEY)? else {
        return Ok(None);
    };
    match key.chars().count() {
        1..=128 => Ok(Some(key.into())),
        _ => Err(ApiError::invalid_args(format!(
            "{KEY} must have 1 to 128 characters"
        ))),
    }
}

/// Codec names, spelled as in an SDP.
fn codecs(args: &Args) -> Result<Option<Vec<String>>, ApiError> {
    let Some(stated) = args.array("codecs")? else {
        return Ok(None);
    };
    let names = stated.iter().map(|name| {
        let name = name.as_str().map(str::to_ascii_uppercase);
        name.ok_or_else(|| ApiError::invalid_args("codecs must be a list of names"))
    });
    names.collect::<Result<_, _>>().map(Some)
}

fn positive(args: &Args, name: &str, most: u32) -> Result<Option<u32>, ApiError> {
    match args.u64(name)? {
        None => Ok(None),
        Some(value) if (1..=u64::from(most)).contains(&value) => Ok(Some(value as u32)),
        Some(value) => Err(ApiError::invalid_args(format!(
            "{name} must be from 1 to {most}, not {value}"
        ))),
    }
}

fn overlays(args: &Args) -> Result<Overlays, ApiError> {
    Ok(Overlays {
        watermark: args.bool("watermark_enabled")?,
        osd: args.bool("osd_enabled")?,
    })
}

fn resolution(args: &Args, name: &str) -> Result<Option<Resolution>, ApiError> {
    match resolution_target(args, name)? {
        None => Ok(None),
        Some(ResolutionTarget {
            width: Some(width),
            height: Some(height),
        }) => Ok(Some(Resolution { width, height })),
        Some(_) => Err(ApiError::invalid_args(format!(
            "{name} needs a width and a height"
        ))),
    }
}

fn resolution_target(args: &Args, name: &str) -> Result<Option<ResolutionTarget>, ApiError> {
    let Some(stated) = args.value(name) else {
        return Ok(None);
    };
    let sides = Args::new(stated);
    refuse_others(&sides, name, &["width", "height"])?;
    let target = ResolutionTarget {
        width: positive(&sides, "width", u16::MAX.into())?,
        height: positive(&sides, "height", u16::MAX.into())?,
    };
    if target.width.or(target.height).is_none() {
        return Err(ApiError::invalid_args(format!(
            "{name} must be an object with a width, a height, or both"
        )));
    }
    Ok(Some(target))
}
