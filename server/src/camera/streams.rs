//! The streams for one request: which of the camera's to use, and which to
//! allocate, with room made for it if there is none.

use std::collections::BTreeSet;
use std::time::Duration;

use futures_lite::future::or;
use serde_json::json;

use crate::protocol::error::ApiError;
use crate::protocol::events::Event;

use super::device::Camera;
use super::errors::{
    exhausted, status_of, Incompatible, Mismatch, CONSTRAINT_ERROR, DYNAMIC_CONSTRAINT_ERROR,
    NOT_FOUND, RESOURCE_EXHAUSTED,
};
use super::leases::Stream;
use super::policy::{
    choose_audio, choose_victim, encoders_pinned, find_degraded, find_reusable, is_deallocatable,
    AudioCapabilities, AudioHints, OutOfReach, PixelBudget, VideoBounds, VideoCapabilities,
    VideoHints, VideoPlan,
};
use super::sdp::DecodeLimits;
use super::search::{first_range, Move, Narrowed, Refusal, VideoSearch, MAX_ASKS};
use super::snapshots;
use super::state::CameraState;
use super::types::{
    name_of, AudioSettings, AudioStream, Feature, Resolution, SnapshotStream, StreamKind,
    VideoRange, VideoStream, AUDIO_CODECS, VIDEO_CODECS,
};

/// How long a request, a client that leaves, and a shutdown wait for a camera to be
/// left as it was.
pub const CLEAN_UP_WITHIN: Duration = Duration::from_secs(10);

/// Run some cleaning up. `None` if it took too long.
pub async fn within_limit<T>(work: impl std::future::Future<Output = T>) -> Option<T> {
    let done = async { Some(work.await) };
    let too_long = async {
        async_io::Timer::after(CLEAN_UP_WITHIN).await;
        None
    };
    or(done, too_long).await
}

/// Where a stream comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Provenance {
    Allocated,
    /// Allocated by this server before.
    Reused,
    /// Allocated by another controller, or before this server started.
    Adopted,
}

impl Provenance {
    pub fn name(self) -> &'static str {
        match self {
            Self::Allocated => "allocated",
            Self::Reused => "reused",
            Self::Adopted => "adopted",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Video {
    pub id: u16,
    pub range: VideoRange,
    pub provenance: Provenance,
    /// Whether it is less than what the server would have asked for.
    pub degraded: bool,
    pub narrowed: Option<Narrowed>,
    /// The video streams that made room for it.
    pub evicted: Vec<u16>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Audio {
    pub id: u16,
    pub settings: AudioSettings,
    pub provenance: Provenance,
}

/// What a video stream is wanted for.
#[derive(Clone, Debug)]
pub struct VideoWanted {
    pub usage: u32,
    pub codec: u32,
    pub limits: DecodeLimits,
    pub hints: VideoHints,
    pub allow_eviction: bool,
}

/// How a camera's refusal of an allocation is to be taken.
pub enum Reaction {
    Ask(Refusal),
    /// Nothing else would do either.
    Invalid,
    /// Not about the request.
    Fail,
}

pub fn reaction(error: &ApiError) -> Reaction {
    match status_of(error) {
        Some(DYNAMIC_CONSTRAINT_ERROR) => Reaction::Ask(Refusal::Unservable),
        Some(RESOURCE_EXHAUSTED) => Reaction::Ask(Refusal::Capacity),
        Some(CONSTRAINT_ERROR) => Reaction::Invalid,
        _ => Reaction::Fail,
    }
}

enum Undo {
    /// Allocated for this request, to be given back if that fails.
    GiveBack(StreamKind, u16),
    /// Freed for this request, to be allocated again unless the room was needed.
    Restore { stream: Stream, spent: bool },
}

/// The camera's streams as one request sees and changes them. Nothing else changes
/// them meanwhile: the request has the camera's turn.
pub struct Streams<'a> {
    camera: Camera<'a>,
    pub state: CameraState,
    undo: Vec<Undo>,
}

impl<'a> Streams<'a> {
    pub fn new(camera: Camera<'a>, state: CameraState) -> Self {
        Self {
            camera,
            state,
            undo: Vec::new(),
        }
    }

    /// Undo what the request does not need any more: all of it, if it has failed.
    pub async fn settle(mut self, succeeded: bool) {
        let undone = within_limit(async {
            while let Some(undo) = self.undo.pop() {
                match undo {
                    Undo::GiveBack(kind, id) if !succeeded => self.give_back(kind, id).await,
                    Undo::Restore { stream, spent } if !(spent && succeeded) => {
                        self.restore(stream).await;
                    }
                    _ => {}
                }
            }
        });
        if undone.await.is_none() {
            let (node_id, endpoint) = self.camera.place;
            log::warn!("Node {node_id} endpoint {endpoint} did not take its streams back in time");
        }
    }

    async fn give_back(&self, kind: StreamKind, id: u16) {
        match self.camera.deallocate(kind, id).await {
            Err(error) if status_of(&error) != Some(NOT_FOUND) => {
                let (node_id, name) = (self.camera.place.0, kind.name());
                log::warn!("Could not give back {name} stream {id} of node {node_id}: {error}");
            }
            _ => self.forget_lease(kind, id),
        }
    }

    /// Allocate a stream like one that was freed. It has another id.
    async fn restore(&mut self, freed: Stream) -> Option<Stream> {
        let id = match &freed {
            Stream::Video(stream) => {
                let camera = &self.camera;
                camera.allocate_video(stream.usage, &stream.range).await
            }
            Stream::Snapshot(stream) => self.camera.allocate_snapshot(stream).await,
            // None is freed.
            Stream::Audio(_) => return None,
        };
        let (kind, node_id) = (freed.kind(), self.camera.place.0);
        let id = match id {
            Ok(id) => id,
            Err(error) => {
                let (name, id) = (kind.name(), freed.id());
                log::warn!("Node {node_id} has lost {name} stream {id} for good: {error}");
                return None;
            }
        };
        if self.state.lists(kind, id) {
            return None;
        }
        let restored = match freed {
            Stream::Video(stream) => Stream::Video(VideoStream { id, ..stream }),
            Stream::Snapshot(stream) => Stream::Snapshot(SnapshotStream { id, ..stream }),
            Stream::Audio(stream) => Stream::Audio(AudioStream { id, ..stream }),
        };
        self.server_leases().record(self.camera.place, restored);
        Some(restored)
    }

    fn server_leases(&self) -> &'a super::leases::Leases {
        &self.camera.server.cameras.leases
    }

    fn forget_lease(&self, kind: StreamKind, id: u16) {
        self.server_leases().forget(self.camera.place, kind, id);
    }

    /// Take note of a stream that was allocated for this request.
    pub fn allocated(&mut self, stream: Stream) {
        self.server_leases().record(self.camera.place, stream);
        self.undo.push(Undo::GiveBack(stream.kind(), stream.id()));
    }

    pub fn origin(&self, kind: StreamKind, id: u16) -> Provenance {
        match self.server_leases().has(self.camera.place, kind, id) {
            true => Provenance::Reused,
            false => Provenance::Adopted,
        }
    }

    /// Error 103, with what takes up the camera's encoders.
    pub fn exhausted(&self) -> ApiError {
        let videos = self.state.videos.iter();
        let videos = videos.map(|stream| (StreamKind::Video, stream.id, stream.reference_count));
        let snapshots = self.state.snapshots.iter();
        let snapshots = snapshots
            .filter(|stream| stream.hardware_encoder)
            .map(|stream| (StreamKind::Snapshot, stream.id, stream.reference_count));
        self.exhausted_by(videos.chain(snapshots))
    }

    fn exhausted_by(&self, streams: impl Iterator<Item = (StreamKind, u16, u32)>) -> ApiError {
        let streams: Vec<_> = streams
            .map(|(kind, id, count)| (kind.name(), id, count))
            .collect();
        let state = &self.state;
        exhausted(
            &streams,
            state.max_concurrent_encoders,
            state.max_encoded_pixel_rate,
        )
    }

    // -- video ----------------------------------------------------------------

    /// The best video stream to be had: one that is there, a new one, or a lesser
    /// one that is there.
    pub async fn video(&mut self, wanted: &VideoWanted) -> Result<Video, ApiError> {
        let codecs = self.state.video_codecs();
        let incompatible = |reason| Incompatible {
            track: Some("video"),
            device: names(VIDEO_CODECS, &codecs),
            requested: names(VIDEO_CODECS, &[wanted.codec]),
            ..Incompatible::new(reason)
        };
        if !codecs.is_empty() && !codecs.contains(&wanted.codec) {
            return Err(incompatible(Mismatch::Codec).into());
        }
        let overlays = wanted.hints.overlays.resolve(self.state.features);
        let overlays = overlays.map_err(|feature| incompatible(Mismatch::Feature(feature)))?;
        let bounds = VideoBounds::new(wanted.codec, wanted.limits, wanted.hints);
        let plan = VideoPlan::new(&capabilities(&self.state), &bounds, overlays);
        let mut plan = plan.map_err(|bound| incompatible(out_of_reach(bound)))?;

        let first = |stream: &VideoStream| first_range(&plan, self.budget(Some(stream.id)));
        let reused = find_reusable(&self.state.videos, &plan, &bounds, first, wanted.usage);
        if let Some(reused) = reused {
            return Ok(self.existing(&reused, false));
        }

        // Other than its own, the server frees only what is of no use here.
        let can_free = |stream: &VideoStream| {
            let own = self.origin(StreamKind::Video, stream.id) == Provenance::Reused;
            wanted.allow_eviction
                && is_deallocatable(stream)
                && (own || !bounds.admit(&stream.range))
        };
        let pinned = encoders_pinned(
            self.state.max_concurrent_encoders,
            &self.state.videos,
            &self.state.snapshots,
            can_free,
            |stream| wanted.allow_eviction && stream.reference_count == 0,
        );
        // The camera may still answer with a stream that it has.
        let max_asks = if pinned { 1 } else { MAX_ASKS };
        if pinned {
            plan.certification = None;
        }

        let mut search = VideoSearch::new(&plan, self.budget(None), max_asks);
        let mut kept = BTreeSet::new();
        let mut last_status = None;
        let mut outside = None;
        loop {
            let range = match search.next() {
                Move::Ask(range) => range,
                Move::MakeRoom => {
                    let may = wanted.allow_eviction && search.asks_left() > 0;
                    match may && self.make_room(&bounds, &mut kept).await {
                        true => search.room_made(self.budget(None)),
                        false => search.no_room(),
                    }
                    continue;
                }
                Move::GiveUp => break,
            };
            let id = match self.camera.allocate_video(wanted.usage, &range).await {
                Ok(id) => id,
                Err(error) => {
                    last_status = status_of(&error);
                    match reaction(&error) {
                        Reaction::Ask(refusal) => search.refused(refusal),
                        Reaction::Invalid => {
                            return Err(Incompatible {
                                device_status: last_status,
                                ..incompatible(Mismatch::Bounds(None))
                            }
                            .into())
                        }
                        Reaction::Fail => return Err(error),
                    }
                    continue;
                }
            };
            if !self.state.lists(StreamKind::Video, id) {
                let stream = VideoStream {
                    id,
                    usage: wanted.usage,
                    range,
                    reference_count: 0,
                };
                self.allocated(Stream::Video(stream));
                for undo in &mut self.undo {
                    if let Undo::Restore { spent, .. } = undo {
                        *spent = true;
                    }
                }
                return Ok(Video {
                    id,
                    range,
                    provenance: Provenance::Allocated,
                    degraded: false,
                    narrowed: search.narrowed(&range),
                    evicted: self.evicted(),
                });
            }
            // It has answered with a stream that it had.
            let state = self.camera.state()?;
            let current = state.videos.iter().find(|stream| stream.id == id).copied();
            let current = current.ok_or_else(|| unlisted(StreamKind::Video, id))?;
            if !bounds.admit(&current.range) {
                outside = Some(id);
                break;
            }
            let asked = |_: &VideoStream| Some(range);
            let good = find_reusable(&[current], &plan, &bounds, asked, wanted.usage).is_some();
            return Ok(self.existing(&current, !good));
        }

        let others = self.state.videos.iter();
        let others = others.filter(|stream| Some(stream.id) != outside).copied();
        let others: Vec<VideoStream> = others.collect();
        if let Some(lesser) = find_degraded(&others, &bounds, wanted.usage) {
            return Ok(self.existing(&lesser, true));
        }
        if let Some(restored) = self.restore_lesser(&bounds, wanted.usage).await {
            return Ok(Video {
                provenance: Provenance::Allocated,
                ..self.existing(&restored, true)
            });
        }
        if outside.is_some() || (!pinned && search.outcome() == Refusal::Unservable) {
            return Err(Incompatible {
                device_status: last_status.filter(|_| outside.is_none()),
                ..incompatible(Mismatch::Bounds(None))
            }
            .into());
        }
        Err(self.exhausted())
    }

    fn existing(&self, stream: &VideoStream, degraded: bool) -> Video {
        Video {
            id: stream.id,
            range: stream.range,
            provenance: self.origin(StreamKind::Video, stream.id),
            degraded,
            narrowed: None,
            evicted: self.evicted(),
        }
    }

    /// What is left of the camera's pixel rate, `without` one of its streams.
    fn budget(&self, without: Option<u16>) -> PixelBudget {
        let videos = self.state.videos.iter();
        let videos = videos.filter(|stream| Some(stream.id) != without);
        let max = self.state.max_encoded_pixel_rate;
        PixelBudget::new(max, videos, &self.state.snapshots)
    }

    /// Free a stream. The ones that nobody misses go first: this server's own, and
    /// of those the ones that could not serve this client.
    async fn make_room(
        &mut self,
        bounds: &VideoBounds,
        kept: &mut BTreeSet<(StreamKind, u16)>,
    ) -> bool {
        const ORDER: [(StreamKind, bool, bool); 5] = [
            (StreamKind::Snapshot, true, false),
            (StreamKind::Video, true, false),
            (StreamKind::Video, true, true),
            (StreamKind::Snapshot, false, false),
            (StreamKind::Video, false, false),
        ];
        for (kind, own, servable) in ORDER {
            while let Some(victim) = self.victim(kind, own, servable, bounds, kept) {
                if self.free(victim).await {
                    return true;
                }
                kept.insert((victim.kind(), victim.id()));
            }
        }
        false
    }

    fn victim(
        &self,
        kind: StreamKind,
        own: bool,
        servable: bool,
        bounds: &VideoBounds,
        kept: &BTreeSet<(StreamKind, u16)>,
    ) -> Option<Stream> {
        let (leases, place) = (self.server_leases(), self.camera.place);
        if kind == StreamKind::Snapshot {
            let snapshots = self.state.snapshots.iter().filter(|stream| {
                !kept.contains(&(kind, stream.id)) && leases.has_snapshot(place, stream) == own
            });
            let snapshots: Vec<SnapshotStream> = snapshots.copied().collect();
            let states_rate = self.state.max_encoded_pixel_rate.is_some();
            return snapshots::choose_victim(&snapshots, states_rate).map(Stream::Snapshot);
        }
        let videos = self.state.videos.iter().filter(|stream| {
            !kept.contains(&(kind, stream.id))
                && leases.has(place, kind, stream.id) == own
                && bounds.admit(&stream.range) == servable
        });
        let videos: Vec<VideoStream> = videos.copied().collect();
        choose_victim(&videos, &self.state.usage_priorities, |_| own).map(Stream::Video)
    }

    /// Returns whether the stream is gone.
    async fn free(&mut self, victim: Stream) -> bool {
        let (kind, id) = (victim.kind(), victim.id());
        let (node_id, endpoint) = self.camera.place;
        match self.camera.deallocate(kind, id).await {
            Ok(()) => {
                log::info!(
                    "Freed {} stream {id} of node {node_id} endpoint {endpoint}, which nobody used, for a video stream",
                    kind.name()
                );
                let evicted = json!({
                    "node_id": node_id,
                    "endpoint_id": endpoint,
                    "kind": kind.name(),
                    "stream_id": id,
                });
                let events = &self.camera.server.events;
                events.publish(Event::camera("camera_stream_evicted", evicted));
                self.undo.push(Undo::Restore {
                    stream: victim,
                    spent: false,
                });
            }
            Err(error) if status_of(&error) == Some(NOT_FOUND) => {}
            Err(error) => {
                let name = kind.name();
                log::info!("Node {node_id} did not free {name} stream {id}: {error}");
                return false;
            }
        }
        self.forget_lease(kind, id);
        self.state.forget(kind, id);
        true
    }

    fn evicted(&self) -> Vec<u16> {
        let freed = self.undo.iter().filter_map(|undo| match undo {
            Undo::Restore {
                stream: Stream::Video(stream),
                ..
            } => Some(stream.id),
            _ => None,
        });
        freed.collect()
    }

    /// Bring back the best of the freed streams that could have served the client.
    async fn restore_lesser(&mut self, bounds: &VideoBounds, usage: u32) -> Option<VideoStream> {
        let freed = self.undo.iter().filter_map(|undo| match undo {
            Undo::Restore {
                stream: Stream::Video(stream),
                ..
            } => Some(*stream),
            _ => None,
        });
        let freed: Vec<VideoStream> = freed.collect();
        let best = Stream::Video(find_degraded(&freed, bounds, usage)?);
        let is_best = |undo: &Undo| matches!(undo, Undo::Restore { stream, .. } if *stream == best);
        let place = self.undo.iter().position(is_best)?;
        // It stays, whatever comes of the request.
        self.undo.remove(place);
        match self.restore(best).await? {
            Stream::Video(stream) => Some(stream),
            _ => None,
        }
    }

    // -- audio ----------------------------------------------------------------

    /// An audio stream for a client. `offered` are the codecs that its offer names.
    pub async fn audio(
        &mut self,
        usage: u32,
        offered: Option<&[String]>,
        hints: &AudioHints,
    ) -> Result<Audio, ApiError> {
        let requested = hints.codecs.clone().unwrap_or_default();
        let microphone = self.state.microphone.as_ref();
        let microphone = microphone.filter(|microphone| {
            !(microphone.codecs.is_empty()
                || microphone.sample_rates.is_empty()
                || microphone.bit_depths.is_empty())
        });
        let incompatible = |reason, device: Vec<String>| Incompatible {
            track: Some("audio"),
            device,
            requested: requested.clone(),
            ..Incompatible::new(reason)
        };
        if self.state.features.lacks(Feature::Audio) {
            return Err(incompatible(Mismatch::Feature(Feature::Audio), Vec::new()).into());
        }
        let Some(microphone) = microphone else {
            return Err(incompatible(Mismatch::Capability, Vec::new()).into());
        };
        let device = names(AUDIO_CODECS, &microphone.codecs);
        let microphone = AudioCapabilities {
            codecs: microphone.codecs.clone(),
            max_channels: microphone.channels,
            sample_rates: microphone.sample_rates.clone(),
            bit_depths: microphone.bit_depths.clone(),
        };
        let settings = choose_audio(&microphone, offered, hints)
            .map_err(|bound| incompatible(out_of_reach(bound), device.clone()))?
            .ok_or_else(|| incompatible(Mismatch::Codec, device.clone()))?;

        let fits = |stream: &&AudioStream| {
            let found = &stream.settings;
            hints.admit(found)
                && found.codec == settings.codec
                && found.channel_count == settings.channel_count
                && found.sample_rate == settings.sample_rate
        };
        let existing = self.state.audios.iter().filter(fits);
        if let Some(existing) = existing.min_by_key(|stream| stream.usage != usage) {
            return Ok(self.existing_audio(existing));
        }
        let id = self.camera.allocate_audio(usage, &settings).await;
        let id = id.map_err(|error| match reaction(&error) {
            Reaction::Fail => error,
            Reaction::Ask(Refusal::Capacity) => {
                let audios = self.state.audios.iter();
                self.exhausted_by(audios.map(|s| (StreamKind::Audio, s.id, s.reference_count)))
            }
            Reaction::Ask(Refusal::Unservable) | Reaction::Invalid => Incompatible {
                device_status: status_of(&error),
                ..incompatible(Mismatch::Bounds(None), device.clone())
            }
            .into(),
        })?;
        if self.state.lists(StreamKind::Audio, id) {
            let state = self.camera.state()?;
            let current = state.audios.iter().find(|stream| stream.id == id);
            let current = current.ok_or_else(|| unlisted(StreamKind::Audio, id))?;
            if current.settings.codec != settings.codec || !hints.admit(&current.settings) {
                return Err(incompatible(Mismatch::Bounds(None), device).into());
            }
            return Ok(self.existing_audio(current));
        }
        self.allocated(Stream::Audio(AudioStream {
            id,
            usage,
            settings,
            reference_count: 0,
        }));
        Ok(Audio {
            id,
            settings,
            provenance: Provenance::Allocated,
        })
    }

    fn existing_audio(&self, stream: &AudioStream) -> Audio {
        Audio {
            id: stream.id,
            settings: stream.settings,
            provenance: self.origin(StreamKind::Audio, stream.id),
        }
    }
}

/// What a camera that does not say is taken to have.
fn capabilities(state: &CameraState) -> VideoCapabilities {
    const USUAL: Resolution = Resolution {
        width: 1920,
        height: 1080,
    };
    let sensor = state.sensor.as_ref();
    VideoCapabilities {
        sensor: sensor.map_or(USUAL, |sensor| sensor.resolution),
        max_frame_rate: sensor.map_or(30, |sensor| sensor.max_fps),
        min_viewport: state.min_viewport,
        points: state.rate_distortion_points.clone(),
        max_network_bandwidth: state.max_network_bandwidth,
    }
}

fn out_of_reach(bound: OutOfReach) -> Mismatch {
    Mismatch::Bounds(Some(json!({
        "field": bound.field,
        "requested": bound.requested,
        "limit": bound.limit,
    })))
}

pub fn names(all: &'static [&'static str], values: &[u32]) -> Vec<String> {
    values.iter().map(|value| name_of(all, *value)).collect()
}

pub fn unlisted(kind: StreamKind, id: u16) -> ApiError {
    let name = kind.name();
    ApiError::sdk(format!(
        "The camera answered with its {name} stream {id}, which it does not list"
    ))
}
