//! Which stream to ask a camera for, which of its streams will do, and which one
//! to free for another.

use std::cmp::Reverse;

use super::sdp::DecodeLimits;
use super::types::{
    name_of, AudioSettings, Overlays, RateDistortionPoint, Resolution, SnapshotStream, VideoRange,
    VideoStream, AUDIO_CODECS, USAGE_INTERNAL,
};

/// A tested camera refused 2000, 3000, 3999, 5000 and 8000.
const KEY_FRAME_INTERVAL_MS: u32 = 4000;
const DEFAULT_MAX_BIT_RATE: u32 = 8_000_000;
const DEFAULT_AUDIO_BIT_RATE: u32 = 64_000;
/// Cameras accept rates that they cannot deliver: one took 640x480 at 90 and sent
/// black video.
const DEFAULT_MAX_FRAME_RATE: u32 = 30;
/// The lowest rate that the certification scripts ask for.
const CERTIFICATION_FRAME_RATE: u32 = 30;

/// What a client says of a track. One that it asks for cannot be left out without
/// an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Track<Hints> {
    Declined,
    LeftToServer,
    Asked(Hints),
}

impl<Hints> Track<Hints> {
    pub fn hints(&self) -> Option<&Hints> {
        match self {
            Self::Asked(hints) => Some(hints),
            Self::Declined | Self::LeftToServer => None,
        }
    }
}

/// What a client states of the video it wants. No stream goes outside of it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VideoHints {
    pub min_resolution: Option<Resolution>,
    pub max_resolution: Option<Resolution>,
    pub min_frame_rate: Option<u32>,
    pub max_frame_rate: Option<u32>,
    pub min_bit_rate: Option<u32>,
    pub max_bit_rate: Option<u32>,
    pub overlays: Overlays,
}

/// A stated value that cannot be met, under its name on the wire.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutOfReach {
    pub field: &'static str,
    pub requested: String,
    pub limit: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VideoCapabilities {
    pub sensor: Resolution,
    pub max_frame_rate: u32,
    pub min_viewport: Option<Resolution>,
    pub points: Vec<RateDistortionPoint>,
    pub max_network_bandwidth: Option<u32>,
}

/// What every stream for a client has to stay inside of.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct VideoBounds {
    pub codec: u32,
    pub limits: DecodeLimits,
    pub hints: VideoHints,
}

impl VideoBounds {
    /// Browsers offer H.264 level 3.1 and decode larger frames. So a stated
    /// `max_resolution` raises what the offer allows, at the offer's frame rate.
    pub fn new(codec: u32, offered: DecodeLimits, hints: VideoHints) -> Self {
        let mut limits = offered;
        if let (Some(size), Some(allowed @ 1..)) = (hints.max_resolution, offered.frame_size) {
            let stated = coded_pixels(size, offered);
            if stated > allowed {
                let raise = |rate| (rate as f64 * stated as f64 / allowed as f64) as u64;
                limits.frame_size = Some(stated);
                limits.pixel_rate = offered.pixel_rate.map(raise);
            }
        }
        Self {
            codec,
            limits,
            hints,
        }
    }

    pub fn admit(&self, stream: &VideoRange) -> bool {
        let Self { limits, hints, .. } = self;
        let size = stream.max_resolution;
        stream.codec == self.codec
            && stream.overlays.satisfy(hints.overlays)
            && at_most(coded_pixels(size, *limits), limits.frame_size)
            && at_most(stream.max_frame_rate, decodable_frame_rate(*limits, size))
            && at_most(u64::from(stream.max_bit_rate), limits.bit_rate)
            && hints
                .min_resolution
                .is_none_or(|min| min.fits_in(stream.min_resolution))
            && hints.max_resolution.is_none_or(|max| size.fits_in(max))
            && at_least(stream.min_frame_rate, hints.min_frame_rate)
            && at_most(stream.max_frame_rate, hints.max_frame_rate)
            && at_least(stream.min_bit_rate, hints.min_bit_rate)
            && at_most(stream.max_bit_rate, hints.max_bit_rate)
    }
}

/// The largest frame and the highest rate that a request may have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VideoCeiling {
    pub max_resolution: Resolution,
    pub max_frame_rate: u32,
}

/// The best request, and what the smaller ones after it are made from.
///
/// Each asks for one frame rate. Cameras refuse a range that goes below their
/// lowest rate, and no attribute states that rate.
#[derive(Clone, Debug, PartialEq)]
pub struct VideoPlan {
    pub best: VideoRange,
    pub frame_rate_floor: u32,
    pub frame_rate_ceiling: u32,
    /// The ceiling without the server's own default. A stream that already runs
    /// at this rate will do.
    pub allowed_frame_rate: u32,
    pub limits: DecodeLimits,
    /// Empty if the client states the least bit rate, which then is the floor.
    pub bit_rate_points: Vec<RateDistortionPoint>,
    /// The sizes that the camera states for the codec.
    pub frame_sizes: Vec<Resolution>,
    /// What the certification scripts (TC_AVSM) ask for, which a certified camera
    /// accepts.
    pub certification: Option<VideoRange>,
    /// The ceiling without the offer's limits, if these lower it.
    pub before_offer: Option<VideoCeiling>,
}

impl VideoPlan {
    /// `overlays` are the resolved ones, not those that the client states.
    pub fn new(
        camera: &VideoCapabilities,
        bounds: &VideoBounds,
        overlays: Overlays,
    ) -> Result<Self, OutOfReach> {
        let VideoBounds {
            codec,
            limits,
            hints,
        } = *bounds;

        let allowed_frame_rate = lower(camera.max_frame_rate, hints.max_frame_rate);
        let frame_rate_ceiling = match hints.max_frame_rate {
            Some(_) => allowed_frame_rate,
            None => {
                let default = DEFAULT_MAX_FRAME_RATE.max(hints.min_frame_rate.unwrap_or(0));
                allowed_frame_rate.min(default)
            }
        };
        // The client's ceiling goes first, or the pixels of the offer are spent on
        // sides that it cuts again.
        let ceiling = match hints.max_resolution {
            Some(max) => smaller_sides(camera.sensor, max),
            None => camera.sensor,
        };
        // At one frame a second, the pixel rate also limits the frame.
        let max_pixels = [limits.frame_size, limits.pixel_rate]
            .into_iter()
            .flatten()
            .min();
        let max_resolution = match max_pixels {
            Some(max) => scale_to_coded_pixels(ceiling, max, limits, hints.min_resolution),
            None => ceiling,
        };
        let decodable = decodable_frame_rate(limits, max_resolution);
        let max_frame_rate = lower(frame_rate_ceiling, decodable);
        let allowed_frame_rate = lower(allowed_frame_rate, decodable);

        if let Some(min) = hints.min_resolution {
            if !min.fits_in(max_resolution) {
                return Err(OutOfReach {
                    field: "min_resolution",
                    requested: size_text(min),
                    limit: size_text(max_resolution),
                });
            }
        }
        reach("min_frame_rate", hints.min_frame_rate, Some(max_frame_rate))?;

        let offered_bit_rate = limits
            .bit_rate
            .map(|rate| u32::try_from(rate).unwrap_or(u32::MAX));
        let bit_rate_ceiling = [
            hints.max_bit_rate,
            offered_bit_rate,
            camera.max_network_bandwidth,
        ]
        .into_iter()
        .flatten()
        .min();
        reach("min_bit_rate", hints.min_bit_rate, bit_rate_ceiling)?;
        // What the network carries is not what the encoder can do, so only the
        // client takes the start above the default.
        let start = match hints.max_bit_rate {
            Some(_) => bit_rate_ceiling.unwrap_or(DEFAULT_MAX_BIT_RATE),
            None => lower(DEFAULT_MAX_BIT_RATE, bit_rate_ceiling),
        };
        let max_bit_rate = start.max(hints.min_bit_rate.unwrap_or(0));

        let points: Vec<_> = camera
            .points
            .iter()
            .filter(|point| point.codec == codec)
            .copied()
            .collect();
        let min_bit_rate = hints
            .min_bit_rate
            .or_else(|| bit_rate_floor(&points, max_resolution, max_bit_rate))
            .unwrap_or(1);

        let smallest_point = points.iter().map(|point| point.resolution);
        let smallest = camera
            .min_viewport
            .or_else(|| smallest_point.min_by_key(|size| size.pixels()))
            .unwrap_or(max_resolution);
        let smallest = smaller_sides(smallest, max_resolution);
        let min_resolution = match hints.min_resolution {
            Some(min) => larger_sides(smallest, min),
            None => smallest,
        };

        let best = VideoRange {
            codec,
            min_resolution,
            max_resolution,
            min_frame_rate: max_frame_rate,
            max_frame_rate,
            min_bit_rate,
            max_bit_rate,
            key_frame_interval: KEY_FRAME_INTERVAL_MS,
            overlays,
        };
        let frame_rate_floor = hints.min_frame_rate.unwrap_or(max_frame_rate.min(1));
        // Only the bounds of the client and of its offer rule the point out. The
        // others are the server's own.
        let certification = points
            .first()
            .map(|point| VideoRange {
                min_frame_rate: CERTIFICATION_FRAME_RATE.max(frame_rate_floor),
                max_frame_rate: allowed_frame_rate,
                min_bit_rate: point.min_bit_rate,
                max_bit_rate: point.min_bit_rate,
                ..best
            })
            .filter(|range| {
                range.min_frame_rate <= range.max_frame_rate
                    && at_least(range.min_bit_rate, hints.min_bit_rate)
                    && at_most(range.max_bit_rate, hints.max_bit_rate)
                    && at_most(range.max_bit_rate, offered_bit_rate)
            });
        let before_offer = VideoCeiling {
            max_resolution: ceiling,
            max_frame_rate: frame_rate_ceiling,
        };
        let lowered = !ceiling.fits_in(max_resolution) || frame_rate_ceiling > max_frame_rate;
        Ok(Self {
            best,
            frame_rate_floor,
            frame_rate_ceiling,
            allowed_frame_rate,
            limits,
            frame_sizes: points.iter().map(|point| point.resolution).collect(),
            bit_rate_points: match hints.min_bit_rate {
                Some(_) => Vec::new(),
                None => points,
            },
            certification,
            before_offer: lowered.then_some(before_offer),
        })
    }

    /// The highest rate at a size: the offer allows more of smaller frames.
    pub fn frame_rate_at(&self, size: Resolution) -> u32 {
        lower(
            self.frame_rate_ceiling,
            decodable_frame_rate(self.limits, size),
        )
    }

    /// The least bit rate to ask for at a size.
    pub fn bit_rate_floor_at(&self, size: Resolution) -> u32 {
        bit_rate_floor(&self.bit_rate_points, size, self.best.max_bit_rate)
            .unwrap_or(self.best.min_bit_rate)
    }

    fn admits(&self, stream: &VideoRange) -> bool {
        let best = &self.best;
        let bit_rate_within = |min, max| stream.min_bit_rate >= min && stream.max_bit_rate <= max;
        stream.overlays.satisfy(best.overlays)
            && best.min_resolution.fits_in(stream.min_resolution)
            && stream.max_resolution.fits_in(best.max_resolution)
            && stream.min_frame_rate >= self.frame_rate_floor
            && stream.max_frame_rate <= self.allowed_frame_rate
            && (bit_rate_within(
                self.bit_rate_floor_at(stream.max_resolution),
                best.max_bit_rate,
            ) || self
                .certification
                .is_some_and(|range| bit_rate_within(range.min_bit_rate, range.max_bit_rate)))
    }
}

/// The camera's MaxEncodedPixelRate, and what its streams take of it. The spec
/// has no formula for a stream (§ 11.2.7.2); this one is the reference camera's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PixelBudget {
    /// `None` for a camera that states none.
    max: Option<u32>,
    taken: u64,
}

impl PixelBudget {
    pub fn new<'a>(
        max: Option<u32>,
        videos: impl IntoIterator<Item = &'a VideoStream>,
        snapshots: impl IntoIterator<Item = &'a SnapshotStream>,
    ) -> Self {
        let videos = videos.into_iter().map(|stream| {
            let range = stream.range;
            pixel_rate(range.max_resolution, range.max_frame_rate)
        });
        let snapshots = snapshots
            .into_iter()
            .filter(|stream| stream.encoded_pixels)
            .map(|stream| pixel_rate(stream.max_resolution, stream.frame_rate));
        let taken = videos.chain(snapshots).fold(0, u64::saturating_add);
        Self { max, taken }
    }

    /// Whether there is room for one more stream.
    pub fn carries(&self, range: &VideoRange) -> bool {
        let rate = pixel_rate(range.max_resolution, range.max_frame_rate);
        at_most(self.taken.saturating_add(rate), self.max.map(u64::from))
    }
}

/// A stream that is as good as a new one. `first` is what would be asked for if
/// the stream were not there, or `None` if the budget has no room for any.
pub fn find_reusable(
    streams: &[VideoStream],
    plan: &VideoPlan,
    bounds: &VideoBounds,
    first: impl Fn(&VideoStream) -> Option<VideoRange>,
    usage: u32,
) -> Option<VideoStream> {
    // A client that states a size wants that size, not a smaller stream.
    let sized = bounds.hints.max_resolution.is_some();
    let as_good = |stream: &VideoStream| {
        first(stream).is_none_or(|first| {
            let range = stream.range;
            range.max_frame_rate >= first.max_frame_rate
                && (!sized || first.max_resolution.fits_in(range.max_resolution))
        })
    };
    streams
        .iter()
        .filter(|stream| {
            bounds.admit(&stream.range) && plan.admits(&stream.range) && as_good(stream)
        })
        // To start an encoder is what costs, so one that runs goes first.
        .min_by_key(|stream| (stream.usage != usage, Reverse(stream.reference_count)))
        .copied()
}

/// The best stream inside the client's bounds, for when none can be allocated.
pub fn find_degraded(
    streams: &[VideoStream],
    bounds: &VideoBounds,
    usage: u32,
) -> Option<VideoStream> {
    streams
        .iter()
        .filter(|stream| bounds.admit(&stream.range))
        .min_by_key(|stream| {
            let pixels = stream.range.max_resolution.pixels();
            (stream.usage != usage, Reverse(pixels))
        })
        .copied()
}

/// Whether the camera would deallocate it (§ 11.2.8.7.2).
pub fn is_deallocatable(stream: &VideoStream) -> bool {
    stream.reference_count == 0 && stream.usage != USAGE_INTERNAL
}

/// Whether streams that cannot be freed hold every encoder (§ 11.2.7.1).
pub fn encoders_pinned(
    max_concurrent: Option<u32>,
    videos: &[VideoStream],
    snapshots: &[SnapshotStream],
    can_free_video: impl Fn(&VideoStream) -> bool,
    can_free_snapshot: impl Fn(&SnapshotStream) -> bool,
) -> bool {
    let videos = videos.iter().filter(|stream| !can_free_video(stream));
    // The reference camera counts a snapshot stream only if it has both.
    let snapshots = snapshots.iter().filter(|stream| {
        stream.encoded_pixels && stream.hardware_encoder && !can_free_snapshot(stream)
    });
    let pinned = videos.count() + snapshots.count();
    max_concurrent.is_some_and(|max| pinned >= max as usize)
}

/// The stream to free: first this server's own, then the last in the camera's
/// StreamUsagePriorities (§ 11.2.7.19).
pub fn choose_victim(
    streams: &[VideoStream],
    priorities: &[u32],
    ours: impl Fn(&VideoStream) -> bool,
) -> Option<VideoStream> {
    let rank = |stream: &VideoStream| priorities.iter().position(|usage| *usage == stream.usage);
    streams
        .iter()
        .filter(|stream| is_deallocatable(stream))
        .min_by_key(|stream| (!ours(stream), Reverse(rank(stream))))
        .copied()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AudioCapabilities {
    pub codecs: Vec<u32>,
    pub max_channels: u32,
    pub sample_rates: Vec<u32>,
    pub bit_depths: Vec<u32>,
}

/// What a client states of the audio it wants. These are exact values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AudioHints {
    /// Names as in `AUDIO_CODECS`.
    pub codecs: Option<Vec<String>>,
    pub channel_count: Option<u32>,
    pub sample_rate: Option<u32>,
    pub bit_rate: Option<u32>,
}

impl AudioHints {
    pub fn admit(&self, stream: &AudioSettings) -> bool {
        let same = |stated: Option<u32>, value| stated.is_none_or(|stated| stated == value);
        names_allow(self.codecs.as_deref(), stream.codec)
            && same(self.channel_count, stream.channel_count)
            && same(self.sample_rate, stream.sample_rate)
            && same(self.bit_rate, stream.bit_rate)
    }
}

/// What to ask the microphone for, or `None` if no codec suits everyone.
/// `offered` are the codecs that the peer receives, if it names any.
pub fn choose_audio(
    microphone: &AudioCapabilities,
    offered: Option<&[String]>,
    hints: &AudioHints,
) -> Result<Option<AudioSettings>, OutOfReach> {
    // These come before the codecs, as they are what the client can change.
    if let Some(rate) = hints.sample_rate {
        if !microphone.sample_rates.contains(&rate) {
            let rates: Vec<_> = microphone.sample_rates.iter().map(u32::to_string).collect();
            return Err(OutOfReach {
                field: "sample_rate",
                requested: rate.to_string(),
                limit: rates.join(", "),
            });
        }
    }
    reach(
        "channel_count",
        hints.channel_count,
        Some(microphone.max_channels),
    )?;

    let codec =
        microphone.codecs.iter().copied().find(|codec| {
            names_allow(offered, *codec) && names_allow(hints.codecs.as_deref(), *codec)
        });
    let (Some(codec), Some(sample_rate), Some(bit_depth)) = (
        codec,
        hints
            .sample_rate
            .or(microphone.sample_rates.iter().copied().max()),
        microphone.bit_depths.iter().copied().max(),
    ) else {
        return Ok(None);
    };
    Ok(Some(AudioSettings {
        codec,
        channel_count: hints.channel_count.unwrap_or(microphone.max_channels),
        sample_rate,
        bit_rate: hints.bit_rate.unwrap_or(DEFAULT_AUDIO_BIT_RATE),
        bit_depth,
    }))
}

fn names_allow(names: Option<&[String]>, codec: u32) -> bool {
    names.is_none_or(|names| names.contains(&name_of(AUDIO_CODECS, codec)))
}

fn at_most<T: PartialOrd>(value: T, max: Option<T>) -> bool {
    max.is_none_or(|max| value <= max)
}

fn at_least<T: PartialOrd>(value: T, min: Option<T>) -> bool {
    min.is_none_or(|min| value >= min)
}

fn lower(value: u32, max: Option<u32>) -> u32 {
    max.map_or(value, |max| value.min(max))
}

/// A stated floor above the ceiling fails; it is not lowered.
fn reach(
    field: &'static str,
    requested: Option<u32>,
    limit: Option<u32>,
) -> Result<(), OutOfReach> {
    match (requested, limit) {
        (Some(requested), Some(limit)) if requested > limit => Err(OutOfReach {
            field,
            requested: requested.to_string(),
            limit: limit.to_string(),
        }),
        _ => Ok(()),
    }
}

fn size_text(size: Resolution) -> String {
    format!("{}x{}", size.width, size.height)
}

fn smaller_sides(a: Resolution, b: Resolution) -> Resolution {
    Resolution {
        width: a.width.min(b.width),
        height: a.height.min(b.height),
    }
}

fn larger_sides(a: Resolution, b: Resolution) -> Resolution {
    Resolution {
        width: a.width.max(b.width),
        height: a.height.max(b.height),
    }
}

fn pixel_rate(size: Resolution, frame_rate: u32) -> u64 {
    size.pixels().saturating_mul(u64::from(frame_rate))
}

/// Both sides halved, as encoders do it, but not below `floor`.
pub(super) fn halve(size: Resolution, floor: Resolution) -> Resolution {
    larger_sides(scale_to_pixels(size, size.pixels() as f64 / 4.0), floor)
}

/// The same shape with fewer pixels, and even sides for the encoder.
fn scale_to_pixels(size: Resolution, max_pixels: f64) -> Resolution {
    let pixels = size.pixels() as f64;
    if pixels <= max_pixels {
        return size;
    }
    let factor = (max_pixels / pixels).sqrt();
    let even = |side: u32| ((f64::from(side) * factor / 2.0).floor() as u32 * 2).max(2);
    Resolution {
        width: even(size.width),
        height: even(size.height),
    }
}

/// Decoders count whole blocks (H.264 Table A-1, H.265 § A.4.1).
fn coded_pixels(size: Resolution, limits: DecodeLimits) -> u64 {
    let coded = |side| u64::from(side).next_multiple_of(u64::from(limits.block));
    coded(size.width).saturating_mul(coded(size.height))
}

/// Scale, then take blocks off one side at a time until the coded frame fits. A
/// step keeps `floor` if it can, then it fits if it can, then it is the larger one.
fn scale_to_coded_pixels(
    size: Resolution,
    max_pixels: u64,
    limits: DecodeLimits,
    floor: Option<Resolution>,
) -> Resolution {
    let fits = |size| coded_pixels(size, limits) <= max_pixels;
    let one_block_less = |side: u32| side.saturating_sub(1) / limits.block * limits.block;
    let mut scaled = scale_to_pixels(size, max_pixels as f64);
    while !fits(scaled) {
        let narrower = Resolution {
            width: one_block_less(scaled.width),
            ..scaled
        };
        let shorter = Resolution {
            height: one_block_less(scaled.height),
            ..scaled
        };
        let next = [narrower, shorter]
            .into_iter()
            .filter(|step| step.width > 0 && step.height > 0)
            .min_by_key(|step| {
                let keeps_floor = floor.is_none_or(|floor| floor.fits_in(*step));
                Reverse((keeps_floor, fits(*step), step.pixels()))
            });
        match next {
            Some(next) => scaled = next,
            None => break,
        }
    }
    scaled
}

/// The highest rate at which the peer decodes a size. It can be 0.
fn decodable_frame_rate(limits: DecodeLimits, size: Resolution) -> Option<u32> {
    let by_pixels = limits
        .pixel_rate
        .and_then(|rate| rate.checked_div(coded_pixels(size, limits)))
        .map(|rate| u32::try_from(rate).unwrap_or(u32::MAX));
    [by_pixels, limits.frame_rate].into_iter().flatten().min()
}

/// The bit rate of the largest point inside a size (§ 11.2.6.8), or the lowest of
/// all where the size is below each of them. One above `max_bit_rate` is no floor.
fn bit_rate_floor(
    points: &[RateDistortionPoint],
    size: Resolution,
    max_bit_rate: u32,
) -> Option<u32> {
    let inside = points.iter().filter(|point| point.resolution.fits_in(size));
    inside
        .min_by_key(|point| Reverse(point.resolution.pixels()))
        .map(|point| point.min_bit_rate)
        .or_else(|| points.iter().map(|point| point.min_bit_rate).min())
        .filter(|rate| *rate <= max_bit_rate)
}

#[cfg(test)]
mod tests {
    use super::super::types::{H264, H265, USAGE_ANALYSIS, USAGE_LIVE_VIEW, USAGE_RECORDING};
    use super::*;

    const HD: Resolution = size(1280, 720);
    const FULL_HD: Resolution = size(1920, 1080);

    const fn size(width: u32, height: u32) -> Resolution {
        Resolution { width, height }
    }

    fn unlimited(codec: u32) -> DecodeLimits {
        DecodeLimits {
            block: if codec == H264 { 16 } else { 8 },
            frame_size: None,
            pixel_rate: None,
            frame_rate: None,
            bit_rate: None,
        }
    }

    /// What browsers offer.
    fn level_3_1() -> DecodeLimits {
        DecodeLimits {
            frame_size: Some(3600 * 256),
            pixel_rate: Some(108_000 * 256),
            bit_rate: Some(14_000_000),
            ..unlimited(H264)
        }
    }

    fn point(codec: u32, resolution: Resolution, min_bit_rate: u32) -> RateDistortionPoint {
        RateDistortionPoint {
            codec,
            resolution,
            min_bit_rate,
        }
    }

    fn camera() -> VideoCapabilities {
        VideoCapabilities {
            sensor: size(2560, 1440),
            max_frame_rate: 30,
            min_viewport: Some(size(640, 360)),
            points: vec![
                point(H265, FULL_HD, 800_000),
                point(H265, HD, 400_000),
                point(H264, FULL_HD, 2_000_000),
            ],
            max_network_bandwidth: Some(8_000_000),
        }
    }

    fn reference_camera() -> VideoCapabilities {
        VideoCapabilities {
            sensor: FULL_HD,
            max_frame_rate: 120,
            min_viewport: Some(size(640, 480)),
            points: vec![point(H264, size(640, 480), 10_000)],
            max_network_bandwidth: Some(128_000_000),
        }
    }

    fn plan_for(
        camera: &VideoCapabilities,
        codec: u32,
        limits: DecodeLimits,
        hints: VideoHints,
    ) -> Result<VideoPlan, OutOfReach> {
        let bounds = VideoBounds::new(codec, limits, hints);
        VideoPlan::new(camera, &bounds, Overlays::default())
    }

    fn plan(camera: &VideoCapabilities, codec: u32, hints: VideoHints) -> VideoPlan {
        plan_for(camera, codec, unlimited(codec), hints).unwrap()
    }

    #[test]
    fn the_first_request_is_the_best_that_the_offer_decodes() {
        let hints = VideoHints::default();
        let plan = plan_for(&reference_camera(), H264, level_3_1(), hints).unwrap();
        let best = VideoRange {
            codec: H264,
            min_resolution: size(640, 480),
            max_resolution: HD,
            min_frame_rate: 30,
            max_frame_rate: 30,
            min_bit_rate: 10_000,
            max_bit_rate: 8_000_000,
            key_frame_interval: 4000,
            overlays: Overlays::default(),
        };
        assert_eq!(plan.best, best);
        assert_eq!(plan.frame_rate_floor, 1);
        let before_offer = VideoCeiling {
            max_resolution: FULL_HD,
            max_frame_rate: 30,
        };
        assert_eq!(plan.before_offer, Some(before_offer));
        let within = VideoHints {
            max_resolution: Some(HD),
            ..hints
        };
        let plan = plan_for(&reference_camera(), H264, level_3_1(), within).unwrap();
        assert_eq!(plan.before_offer, None);
    }

    #[test]
    fn a_stated_size_raises_the_offer_and_keeps_its_frame_rate() {
        let raised = |max_resolution, offered| {
            let hints = VideoHints {
                max_resolution: Some(max_resolution),
                ..VideoHints::default()
            };
            VideoBounds::new(H264, offered, hints).limits
        };
        let offered = level_3_1();
        let expected = DecodeLimits {
            frame_size: Some(1920 * 1088),
            pixel_rate: Some(1920 * 1088 * 30),
            ..offered
        };
        assert_eq!(raised(FULL_HD, offered), expected);
        assert_eq!(raised(HD, offered), offered);
        for frame_size in [None, Some(0)] {
            let offered = DecodeLimits {
                frame_size,
                ..offered
            };
            assert_eq!(raised(FULL_HD, offered), offered);
        }
    }

    #[test]
    fn a_frame_is_cut_until_its_coded_blocks_fit() {
        let min = |width, height| Some(size(width, height));
        for (codec, sensor, max_pixels, min_resolution, expected) in [
            (H264, size(2560, 1920), 3600 * 256, None, size(1104, 830)),
            (H264, FULL_HD, 8100 * 256, None, size(1920, 1072)),
            (H264, HD, 3600 * 256, None, HD),
            // The step that fits goes before the one that keeps more pixels.
            (H264, size(1922, 1086), 8154 * 256, None, size(1922, 1072)),
            // The one that keeps the client's minimum goes before both.
            (
                H264,
                size(1922, 1080),
                8109 * 256,
                min(1900, 1080),
                size(1904, 1080),
            ),
            (H264, size(4000, 16), 100 * 256, None, size(1600, 10)),
            (H264, FULL_HD, 100, None, size(12, 6)),
            (H265, FULL_HD, 8100 * 256, None, FULL_HD),
            (H265, size(2560, 1920), 3600 * 256, None, size(1104, 830)),
            (H265, size(2560, 1440), 1_000_000, None, size(1328, 750)),
            (H265, size(2560, 1440), 320 * 180, None, size(320, 176)),
        ] {
            let camera = VideoCapabilities { sensor, ..camera() };
            let limits = DecodeLimits {
                frame_size: Some(max_pixels),
                ..unlimited(codec)
            };
            let hints = VideoHints {
                min_resolution,
                ..VideoHints::default()
            };
            let plan = plan_for(&camera, codec, limits, hints).unwrap();
            assert_eq!(plan.best.max_resolution, expected, "{sensor:?}");
        }
    }

    #[test]
    fn the_frame_rate_is_what_the_offer_decodes_of_coded_frames() {
        let camera = VideoCapabilities {
            sensor: FULL_HD,
            ..camera()
        };
        for (codec, expected) in [(H264, 13), (H265, 14)] {
            let limits = DecodeLimits {
                pixel_rate: Some(1920 * 1080 * 14),
                ..unlimited(codec)
            };
            let plan = plan_for(&camera, codec, limits, VideoHints::default()).unwrap();
            assert_eq!(plan.best.max_frame_rate, expected);
        }
    }

    #[test]
    fn a_client_takes_the_frame_rate_past_the_default() {
        for (min_frame_rate, max_frame_rate, expected) in [
            (None, None, 30),
            (Some(60), None, 60),
            (None, Some(120), 90),
            (Some(15), Some(25), 25),
        ] {
            let hints = VideoHints {
                max_resolution: Some(size(640, 480)),
                min_frame_rate,
                max_frame_rate,
                ..VideoHints::default()
            };
            let plan = plan_for(&reference_camera(), H264, level_3_1(), hints).unwrap();
            assert_eq!(plan.best.min_frame_rate, expected);
            assert_eq!(plan.best.max_frame_rate, expected);
            assert_eq!(plan.frame_rate_floor, min_frame_rate.unwrap_or(1));
        }
    }

    #[test]
    fn a_stated_floor_out_of_reach_fails() {
        let hints = VideoHints::default();
        for (hints, field, requested, limit) in [
            (
                VideoHints {
                    min_resolution: Some(size(1440, 1440)),
                    max_resolution: Some(FULL_HD),
                    ..hints
                },
                "min_resolution",
                "1440x1440",
                "1920x1080",
            ),
            (
                VideoHints {
                    min_frame_rate: Some(60),
                    ..hints
                },
                "min_frame_rate",
                "60",
                "30",
            ),
            (
                VideoHints {
                    min_bit_rate: Some(50_000_000),
                    ..hints
                },
                "min_bit_rate",
                "50000000",
                "8000000",
            ),
        ] {
            let error = OutOfReach {
                field,
                requested: requested.into(),
                limit: limit.into(),
            };
            let plan = plan_for(&camera(), H265, unlimited(H265), hints);
            assert_eq!(plan, Err(error));
        }
    }

    #[test]
    fn only_the_client_starts_the_bit_rate_above_the_default() {
        const M: u32 = 1_000_000;
        for (network, offered, min_bit_rate, max_bit_rate, expected) in [
            (None, None, None, None, (800_000, 8 * M)),
            (Some(128 * M), None, None, None, (800_000, 8 * M)),
            (Some(20 * M), None, None, Some(30 * M), (800_000, 20 * M)),
            (Some(128 * M), None, Some(10 * M), None, (10 * M, 10 * M)),
            (None, Some(3_000_000), None, Some(50 * M), (800_000, 3 * M)),
            // The camera's point is no floor for a network that cannot carry it.
            (Some(500_000), None, None, None, (1, 500_000)),
        ] {
            let camera = VideoCapabilities {
                max_network_bandwidth: network,
                ..camera()
            };
            let limits = DecodeLimits {
                bit_rate: offered,
                ..unlimited(H265)
            };
            let hints = VideoHints {
                min_bit_rate,
                max_bit_rate,
                ..VideoHints::default()
            };
            let best = plan_for(&camera, H265, limits, hints).unwrap().best;
            assert_eq!((best.min_bit_rate, best.max_bit_rate), expected);
        }
    }

    #[test]
    fn the_least_bit_rate_is_that_of_the_point_inside_the_size() {
        let mut camera = camera();
        let floors = |camera: &VideoCapabilities, hints| {
            let plan = plan(camera, H265, hints);
            [size(2560, 1440), size(1600, 900), size(640, 360)]
                .map(|size| plan.bit_rate_floor_at(size))
        };
        let hints = VideoHints::default();
        assert_eq!(floors(&camera, hints), [800_000, 400_000, 400_000]);
        camera.points.reverse();
        assert_eq!(floors(&camera, hints), [800_000, 400_000, 400_000]);
        // As many pixels as 1920x1080, but it is not inside.
        camera.points = vec![
            point(H265, size(1440, 1440), 5_000_000),
            point(H265, HD, 400_000),
        ];
        camera.sensor = FULL_HD;
        assert_eq!(plan(&camera, H265, hints).best.min_bit_rate, 400_000);
        let stated = VideoHints {
            min_bit_rate: Some(3_000_000),
            ..hints
        };
        assert_eq!(floors(&camera, stated), [3_000_000; 3]);
    }

    #[test]
    fn the_certification_request_has_the_first_point_unless_a_bound_forbids_it() {
        let camera = VideoCapabilities {
            max_network_bandwidth: Some(500_000),
            max_frame_rate: 60,
            ..camera()
        };
        let certification = |hints| plan(&camera, H265, hints).certification;
        let hints = VideoHints::default();
        let range = certification(hints).unwrap();
        assert_eq!((range.min_frame_rate, range.max_frame_rate), (30, 60));
        assert_eq!((range.min_bit_rate, range.max_bit_rate), (800_000, 800_000));
        for hints in [
            VideoHints {
                max_bit_rate: Some(700_000),
                ..hints
            },
            VideoHints {
                max_frame_rate: Some(25),
                ..hints
            },
        ] {
            assert_eq!(certification(hints), None);
        }
    }

    fn stream(id: u16) -> VideoStream {
        VideoStream {
            id,
            usage: USAGE_LIVE_VIEW,
            range: VideoRange {
                codec: H265,
                min_resolution: size(640, 360),
                max_resolution: FULL_HD,
                min_frame_rate: 30,
                max_frame_rate: 30,
                min_bit_rate: 800_000,
                max_bit_rate: 4_000_000,
                key_frame_interval: 4000,
                overlays: Overlays::default(),
            },
            reference_count: 0,
        }
    }

    fn with(change: impl Fn(&mut VideoRange)) -> VideoStream {
        let mut stream = stream(1);
        change(&mut stream.range);
        stream
    }

    #[test]
    fn a_stream_outside_of_a_stated_bound_never_serves() {
        let admits = |change: fn(&mut VideoHints)| {
            let mut hints = VideoHints::default();
            change(&mut hints);
            let bounds = VideoBounds::new(H265, unlimited(H265), hints);
            find_degraded(&[stream(1)], &bounds, USAGE_LIVE_VIEW).is_some()
        };
        assert!(admits(|_| ()));
        assert!(admits(|hints| hints.max_resolution = Some(FULL_HD)));
        assert!(admits(|hints| hints.overlays.osd = Some(false)));
        let outside: [fn(&mut VideoHints); 7] = [
            |hints| hints.min_resolution = Some(size(600, 480)),
            |hints| hints.max_resolution = Some(size(1800, 1200)),
            |hints| hints.min_frame_rate = Some(31),
            |hints| hints.max_frame_rate = Some(29),
            |hints| hints.min_bit_rate = Some(800_001),
            |hints| hints.max_bit_rate = Some(3_999_999),
            |hints| hints.overlays.osd = Some(true),
        ];
        assert!(!outside.into_iter().any(admits));
    }

    #[test]
    fn a_stream_that_the_offer_does_not_decode_never_serves() {
        let admits = |codec, max_resolution, max_frame_rate, limits| {
            let stream = with(|range| {
                range.codec = codec;
                range.max_resolution = max_resolution;
                range.max_frame_rate = max_frame_rate;
            });
            VideoBounds::new(codec, limits, VideoHints::default()).admit(&stream.range)
        };
        let frame = |codec| DecodeLimits {
            frame_size: Some(3600 * 256),
            ..unlimited(codec)
        };
        assert!(!admits(H264, size(1108, 830), 30, frame(H264)));
        assert!(admits(H264, size(1104, 830), 30, frame(H264)));
        assert!(!admits(H264, size(1112, 824), 30, frame(H264)));
        assert!(admits(H265, size(1112, 824), 30, frame(H265)));
        let rate = |codec| DecodeLimits {
            pixel_rate: Some(1920 * 1080 * 14),
            ..unlimited(codec)
        };
        assert!(!admits(H264, FULL_HD, 14, rate(H264)));
        assert!(admits(H265, FULL_HD, 14, rate(H265)));
        let bit_rate = DecodeLimits {
            bit_rate: Some(3_999_999),
            ..unlimited(H265)
        };
        assert!(!admits(H265, HD, 30, bit_rate));
        let h264 = VideoBounds::new(H264, unlimited(H264), VideoHints::default());
        assert!(!h264.admit(&stream(1).range));
    }

    #[test]
    fn a_stream_is_reused_where_a_new_one_would_be_no_better() {
        let reused = |stream: VideoStream, hints: VideoHints, first: Option<(Resolution, u32)>| {
            let plan = plan(&camera(), H265, hints);
            let first = first.map(|(max_resolution, max_frame_rate)| VideoRange {
                max_resolution,
                max_frame_rate,
                ..plan.best
            });
            let bounds = VideoBounds::new(H265, unlimited(H265), hints);
            find_reusable(&[stream], &plan, &bounds, |_| first, USAGE_LIVE_VIEW).is_some()
        };
        let any = VideoHints::default();
        let sized = VideoHints {
            max_resolution: Some(FULL_HD),
            ..any
        };
        let best = Some((FULL_HD, 30));
        assert!(reused(stream(1), sized, best));

        let small = with(|range| range.max_resolution = HD);
        assert!(reused(small, any, best));
        assert!(!reused(small, sized, best));
        assert!(reused(small, sized, Some((HD, 30))));
        assert!(reused(small, sized, None));

        let slow = with(|range| (range.min_frame_rate, range.max_frame_rate) = (15, 15));
        assert!(!reused(slow, any, best));
        assert!(reused(slow, any, Some((FULL_HD, 15))));
        assert!(reused(slow, any, None));

        // The least bit rate is that of the stream's own size.
        let low = |max_resolution, max_bit_rate| {
            with(|range| {
                range.max_resolution = max_resolution;
                range.min_bit_rate = 400_000;
                range.max_bit_rate = max_bit_rate;
            })
        };
        assert!(reused(low(HD, 4_000_000), any, best));
        assert!(!reused(low(FULL_HD, 4_000_000), any, best));
        let certified = with(|range| range.max_bit_rate = 800_000);
        assert!(reused(certified, any, best));

        let watermarked = with(|range| range.overlays.watermark = Some(true));
        let bounds = VideoBounds::new(H265, unlimited(H265), any);
        let overlays = Overlays {
            watermark: Some(false),
            osd: None,
        };
        let plan = VideoPlan::new(&camera(), &bounds, overlays).unwrap();
        let found = find_reusable(&[watermarked], &plan, &bounds, |_| None, USAGE_LIVE_VIEW);
        assert_eq!(found, None);
    }

    #[test]
    fn a_stream_faster_than_the_default_is_reused() {
        let fast = with(|range| range.max_frame_rate = 60);
        for (max_frame_rate, expected) in [(60, Some(fast)), (50, None)] {
            let camera = VideoCapabilities {
                max_frame_rate,
                ..camera()
            };
            let plan = plan(&camera, H265, VideoHints::default());
            assert_eq!(plan.best.max_frame_rate, 30);
            let bounds = VideoBounds::new(H265, unlimited(H265), VideoHints::default());
            let first = |_: &VideoStream| Some(plan.best);
            let found = find_reusable(&[fast], &plan, &bounds, first, USAGE_LIVE_VIEW);
            assert_eq!(found, expected);
        }
    }

    #[test]
    fn a_stream_of_the_usage_goes_first_then_a_running_or_a_large_one() {
        let recording = VideoStream {
            usage: USAGE_RECORDING,
            reference_count: 2,
            ..stream(1)
        };
        let small = VideoStream {
            id: 3,
            reference_count: 1,
            ..with(|range| range.max_resolution = HD)
        };
        let streams = [recording, stream(2), small];
        let plan = plan(&camera(), H265, VideoHints::default());
        let bounds = VideoBounds::new(H265, unlimited(H265), VideoHints::default());
        let reused = |usage| find_reusable(&streams, &plan, &bounds, |_| None, usage);
        assert_eq!(reused(USAGE_LIVE_VIEW), Some(small));
        assert_eq!(reused(USAGE_ANALYSIS), Some(recording));
        let degraded = |usage| find_degraded(&streams, &bounds, usage);
        assert_eq!(degraded(USAGE_LIVE_VIEW), Some(stream(2)));
    }

    #[test]
    fn the_stream_to_free_is_our_own_then_the_least_important() {
        let used = |id, usage| VideoStream {
            usage,
            ..stream(id)
        };
        let priorities = [USAGE_LIVE_VIEW, USAGE_RECORDING, USAGE_ANALYSIS];
        let victim = |streams: &[VideoStream], ours: &[u16]| {
            let ours = |stream: &VideoStream| ours.contains(&stream.id);
            choose_victim(streams, &priorities, ours).map(|stream| stream.id)
        };
        let streams = [
            used(1, USAGE_RECORDING),
            used(2, USAGE_ANALYSIS),
            used(3, 9),
        ];
        assert_eq!(victim(&streams, &[]), Some(2));
        assert_eq!(victim(&streams, &[1, 3]), Some(1));
        assert_eq!(victim(&streams, &[3]), Some(3));
        let referenced = VideoStream {
            reference_count: 1,
            ..stream(4)
        };
        assert_eq!(
            victim(&[referenced, used(5, USAGE_INTERNAL)], &[4, 5]),
            None
        );
    }

    fn snapshot(encoded_pixels: bool, hardware_encoder: bool) -> SnapshotStream {
        SnapshotStream {
            id: 1,
            codec: 0,
            frame_rate: 15,
            min_resolution: HD,
            max_resolution: HD,
            quality: 90,
            reference_count: 0,
            encoded_pixels,
            hardware_encoder,
            overlays: Overlays::default(),
        }
    }

    #[test]
    fn encoders_are_pinned_by_streams_that_cannot_be_freed() {
        let pinned = |max, snapshots: &[SnapshotStream], free| {
            encoders_pinned(max, &[stream(1)], snapshots, |_| free, |_| free)
        };
        assert!(pinned(Some(1), &[], false));
        assert!(!pinned(Some(1), &[], true));
        assert!(!pinned(None, &[], false));
        assert!(pinned(Some(2), &[snapshot(true, true)], false));
        assert!(!pinned(Some(2), &[snapshot(true, false)], false));
        assert!(!pinned(Some(2), &[snapshot(false, true)], false));
    }

    #[test]
    fn the_budget_is_what_the_streams_leave() {
        let hd = with(|range| range.max_resolution = HD);
        let rate = 1280 * 720 * 30;
        let carries = |max, videos: &[VideoStream], snapshots: &[SnapshotStream]| {
            PixelBudget::new(max, videos, snapshots).carries(&hd.range)
        };
        assert!(carries(Some(rate), &[], &[snapshot(false, true)]));
        assert!(!carries(Some(rate), &[], &[snapshot(true, false)]));
        assert!(carries(Some(rate * 2), &[hd], &[]));
        assert!(!carries(Some(rate * 2 - 1), &[hd], &[]));
        assert!(!carries(Some(1000), &[hd], &[]));
        assert!(carries(None, &[hd], &[]));
    }

    fn microphone() -> AudioCapabilities {
        AudioCapabilities {
            codecs: vec![0, 1],
            max_channels: 2,
            sample_rates: vec![48_000, 16_000],
            bit_depths: vec![16],
        }
    }

    #[test]
    fn audio_takes_the_first_codec_that_suits_everyone() {
        let codec = |offered: Option<&[&str]>, stated: Option<&[&str]>| {
            let names = |names: &[&str]| names.iter().map(|name| name.to_string()).collect();
            let offered: Option<Vec<_>> = offered.map(names);
            let hints = AudioHints {
                codecs: stated.map(names),
                ..AudioHints::default()
            };
            let chosen = choose_audio(&microphone(), offered.as_deref(), &hints);
            chosen.unwrap().map(|settings| settings.codec)
        };
        assert_eq!(codec(None, None), Some(0));
        assert_eq!(codec(Some(&["PCMU", "AAC"]), None), Some(1));
        assert_eq!(codec(None, Some(&["AAC"])), Some(1));
        assert_eq!(codec(Some(&["OPUS"]), Some(&["AAC"])), None);
    }

    #[test]
    fn audio_values_are_the_stated_ones_or_the_best() {
        let settings = |hints: &AudioHints| choose_audio(&microphone(), None, hints);
        let best = AudioSettings {
            codec: 0,
            channel_count: 2,
            sample_rate: 48_000,
            bit_rate: 64_000,
            bit_depth: 16,
        };
        let hints = AudioHints::default();
        assert_eq!(settings(&hints), Ok(Some(best)));
        assert!(hints.admit(&best));
        let stated = AudioHints {
            codecs: None,
            channel_count: Some(1),
            sample_rate: Some(16_000),
            bit_rate: Some(32_000),
        };
        let chosen = settings(&stated).unwrap().unwrap();
        assert_eq!((chosen.channel_count, chosen.sample_rate), (1, 16_000));
        assert_eq!(chosen.bit_rate, 32_000);
        assert!(stated.admit(&chosen) && !stated.admit(&best));

        let unlisted = AudioHints {
            sample_rate: Some(44_100),
            ..AudioHints::default()
        };
        let error = settings(&unlisted).unwrap_err();
        assert_eq!(
            (error.field, &*error.limit),
            ("sample_rate", "48000, 16000")
        );
        let channels = AudioHints {
            channel_count: Some(8),
            ..AudioHints::default()
        };
        let error = settings(&channels).unwrap_err();
        assert_eq!((error.field, &*error.limit), ("channel_count", "2"));

        let silent = AudioCapabilities {
            sample_rates: Vec::new(),
            ..microphone()
        };
        assert_eq!(choose_audio(&silent, None, &hints), Ok(None));
    }
}
