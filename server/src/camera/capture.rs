//! Pictures, from a snapshot stream that the camera has or that is allocated.

use crate::protocol::error::ApiError;

use super::device::{Camera, Picture};
use super::errors::{private, status_of, Incompatible, Mismatch, NOT_FOUND};
use super::leases::Stream;
use super::search::Refusal;
use super::snapshots::{
    choose_capabilities, encoders_exhausted, find_adoptable, is_degraded, requested_resolution,
    uses_hardware_encoder, SnapshotHints, Unmet, QUALITY,
};
use super::streams::{names, reaction, unlisted, Provenance, Reaction, Streams};
use super::types::{
    Feature, Overlays, SnapshotCapability, SnapshotStream, StreamKind, IMAGE_CODECS,
};

#[derive(Clone, Copy, Debug, Default)]
pub struct SnapshotRequest {
    pub hints: SnapshotHints,
    pub overlays: Overlays,
}

#[derive(Debug)]
pub struct Snapshot {
    pub picture: Picture,
    pub stream_id: u16,
    pub provenance: Provenance,
    /// Whether it is smaller than what the camera could give with an encoder free.
    pub degraded: bool,
}

pub async fn snapshot(camera: Camera<'_>, request: &SnapshotRequest) -> Result<Snapshot, ApiError> {
    let _turn = camera.server.cameras.turns.take(camera.place).await;
    let mut streams = Streams::new(camera, camera.state()?);
    let taken = take(camera, request, &mut streams).await;
    streams.settle(taken.is_ok()).await;
    taken
}

async fn take(
    camera: Camera<'_>,
    request: &SnapshotRequest,
    streams: &mut Streams<'_>,
) -> Result<Snapshot, ApiError> {
    let SnapshotRequest { hints, overlays } = request;
    let state = &streams.state;
    let mut device = Vec::new();
    for name in state.snapshot_capabilities.iter() {
        let name = names(IMAGE_CODECS, &[name.codec]).remove(0);
        if !device.contains(&name) {
            device.push(name);
        }
    }
    let requested: Vec<u32> = hints.codec.into_iter().collect();
    let incompatible = |reason| Incompatible {
        device: match reason {
            Mismatch::Feature(_) => Vec::new(),
            _ => device.clone(),
        },
        requested: names(IMAGE_CODECS, &requested),
        ..Incompatible::new(reason)
    };
    if state.features.lacks(Feature::Snapshot) {
        return Err(incompatible(Mismatch::Feature(Feature::Snapshot)).into());
    }
    let resolved = overlays.resolve(state.features);
    let resolved = resolved.map_err(|feature| incompatible(Mismatch::Feature(feature)))?;
    let exhausted = encoders_exhausted(
        state.max_concurrent_encoders,
        &state.videos,
        &state.snapshots,
    );
    let choice = choose_capabilities(&state.snapshot_capabilities, hints, exhausted);
    let choice = choice.map_err(|unmet| match unmet {
        Unmet::Codec => incompatible(Mismatch::Codec),
        Unmet::MaxResolution => incompatible(Mismatch::Bounds(None)),
    })?;
    let first = choice.capabilities.first();
    let first = first.ok_or_else(|| incompatible(Mismatch::Capability))?;

    let refused = |streams: &Streams<'_>, error: ApiError| match reaction(&error) {
        Reaction::Ask(Refusal::Capacity) => streams.exhausted(),
        Reaction::Ask(Refusal::Unservable) | Reaction::Invalid => Incompatible {
            device_status: status_of(&error),
            ..incompatible(Mismatch::Bounds(None))
        }
        .into(),
        Reaction::Fail => {
            let privacy = camera.state().map(|state| state.privacy);
            let privacy = privacy.unwrap_or(streams.state.privacy);
            private(error, &privacy.forbids_snapshot())
        }
    };
    let done = |picture: Picture, stream_id, provenance| Snapshot {
        degraded: is_degraded(picture.resolution, choice.best, hints.target),
        picture,
        stream_id,
        provenance,
    };

    if let Some(found) = find_adoptable(&state.snapshots, first, hints, resolved) {
        let size = requested_resolution(found.max_resolution, hints.target);
        match camera.capture(found.id, size).await {
            Ok(picture) => {
                let origin = streams.origin(StreamKind::Snapshot, found.id);
                return Ok(done(picture, found.id, origin));
            }
            // What the camera has reported is not true any more.
            Err(error) if status_of(&error) == Some(NOT_FOUND) => {
                streams.state.forget(StreamKind::Snapshot, found.id);
            }
            Err(error) => return Err(refused(streams, error)),
        }
    }

    let (wanted, capability) = allocate(camera, &choice.capabilities, resolved)
        .await
        .map_err(|error| match reaction(&error) {
            Reaction::Fail => error,
            _ => refused(streams, error),
        })?;
    let size = requested_resolution(capability.resolution, hints.target);
    let capture = |streams: &Streams<'_>, picture: Result<Picture, ApiError>| {
        picture.map_err(|error| refused(streams, error))
    };
    if !streams.state.lists(StreamKind::Snapshot, wanted.id) {
        streams.allocated(Stream::Snapshot(wanted));
        let picture = camera.capture(wanted.id, size).await;
        let picture = capture(streams, picture)?;
        return Ok(done(picture, wanted.id, Provenance::Allocated));
    }
    // It has answered with a stream that it had.
    let state = camera.state()?;
    let current = state.snapshots.iter().find(|stream| stream.id == wanted.id);
    let current = current.ok_or_else(|| unlisted(StreamKind::Snapshot, wanted.id))?;
    let other_codec = hints.codec.is_some_and(|codec| codec != current.codec);
    if other_codec || !current.overlays.satisfy(*overlays) {
        return Err(incompatible(Mismatch::Bounds(None)).into());
    }
    let picture = camera.capture(wanted.id, size).await;
    let picture = capture(streams, picture)?;
    let fits = |max| picture.resolution.fits_in(max);
    if !hints.max_resolution.is_none_or(fits) {
        return Err(incompatible(Mismatch::Bounds(None)).into());
    }
    let origin = streams.origin(StreamKind::Snapshot, wanted.id);
    Ok(done(picture, wanted.id, origin))
}

/// Allocate a stream for the first capability that the camera has room for.
async fn allocate<'c>(
    camera: Camera<'_>,
    capabilities: &'c [SnapshotCapability],
    overlays: Overlays,
) -> Result<(SnapshotStream, &'c SnapshotCapability), ApiError> {
    let mut last = ApiError::sdk("The camera states no snapshot capability");
    for capability in capabilities {
        let wanted = SnapshotStream {
            id: 0,
            codec: capability.codec,
            frame_rate: capability.max_frame_rate,
            min_resolution: capability.resolution,
            max_resolution: capability.resolution,
            quality: QUALITY,
            reference_count: 0,
            encoded_pixels: capability.requires_encoded_pixels,
            hardware_encoder: uses_hardware_encoder(capability),
            overlays,
        };
        match camera.allocate_snapshot(&wanted).await {
            Ok(id) => return Ok((SnapshotStream { id, ..wanted }, capability)),
            Err(error) => match reaction(&error) {
                Reaction::Ask(_) => last = error,
                Reaction::Invalid | Reaction::Fail => return Err(error),
            },
        }
    }
    Err(last)
}
