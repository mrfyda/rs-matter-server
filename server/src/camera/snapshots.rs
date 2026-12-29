//! Which of a camera's snapshot capabilities to use, or which of its streams.

use std::cmp::Reverse;

use super::types::{
    Overlays, Resolution, ResolutionTarget, SnapshotCapability, SnapshotStream, VideoStream,
};

/// `SnapshotStreamAllocate` needs one (§ 11.2.8.8), and this is what the reference
/// camera's own app asks for.
pub const QUALITY: u32 = 90;

/// What a client states of the picture it wants.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotHints {
    pub codec: Option<u32>,
    pub max_resolution: Option<Resolution>,
    pub target: Option<ResolutionTarget>,
}

/// The hint that no capability of the camera meets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unmet {
    Codec,
    MaxResolution,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotChoice {
    /// In the order to try them. Empty only if the camera states none.
    pub capabilities: Vec<SnapshotCapability>,
    /// The one for the client if an encoder were free.
    pub best: Option<SnapshotCapability>,
}

pub fn choose_capabilities(
    capabilities: &[SnapshotCapability],
    hints: &SnapshotHints,
    encoders_exhausted: bool,
) -> Result<SnapshotChoice, Unmet> {
    let mut eligible = capabilities.to_vec();
    if let Some(codec) = hints.codec {
        eligible.retain(|capability| capability.codec == codec);
        if eligible.is_empty() && !capabilities.is_empty() {
            return Err(Unmet::Codec);
        }
    }
    if let Some(max) = hints.max_resolution {
        let any = !eligible.is_empty();
        eligible.retain(|capability| capability.resolution.fits_in(max));
        if eligible.is_empty() && any {
            return Err(Unmet::MaxResolution);
        }
    }
    eligible.sort_by_key(|capability| target_order(capability.resolution, hints.target));
    let best = eligible.first().copied();
    // The others stay in the list: the camera knows better which encoders are free.
    if encoders_exhausted {
        eligible.sort_by_key(uses_hardware_encoder);
    }
    Ok(SnapshotChoice {
        capabilities: eligible,
        best,
    })
}

/// § 11.2.6.9.5: the second field counts only with the first.
pub fn uses_hardware_encoder(capability: &SnapshotCapability) -> bool {
    capability.requires_encoded_pixels && capability.requires_hardware_encoder
}

/// Whether a new stream would find no encoder free. A camera that does not say how
/// many it has is taken to have one.
pub fn encoders_exhausted(
    max_concurrent: Option<u32>,
    videos: &[VideoStream],
    snapshots: &[SnapshotStream],
) -> bool {
    let videos = videos.iter().filter(|stream| stream.reference_count > 0);
    let snapshots = snapshots.iter().filter(|stream| stream.hardware_encoder);
    videos.count() + snapshots.count() >= max_concurrent.unwrap_or(1) as usize
}

/// The size to ask for: the target, in the shape of what is available and no
/// larger (§ 11.2.8.13.2).
pub fn requested_resolution(available: Resolution, target: Option<ResolutionTarget>) -> Resolution {
    let Some(target) = target else {
        return available;
    };
    let ratio = |wanted: Option<u32>, side: u32| {
        wanted.map_or(1.0, |wanted| f64::from(wanted) / f64::from(side))
    };
    let scale = ratio(target.width, available.width)
        .min(ratio(target.height, available.height))
        .min(1.0);
    let scaled = |side: u32| ((f64::from(side) * scale).round() as u32).max(1);
    Resolution {
        width: scaled(available.width),
        height: scaled(available.height),
    }
}

/// Whether a frame that the camera returned is less than the client could have.
/// Only the sides that the target states count, as the shape may differ.
pub fn is_degraded(
    frame: Resolution,
    best: Option<SnapshotCapability>,
    target: Option<ResolutionTarget>,
) -> bool {
    let Some(SnapshotCapability {
        resolution: best, ..
    }) = best
    else {
        return false;
    };
    let Some(target) = target else {
        return frame.pixels() < best.pixels();
    };
    let short = |frame: u32, wanted: Option<u32>, available: u32| {
        wanted.is_none_or(|wanted| frame < wanted.min(available))
    };
    short(frame.width, target.width, best.width) && short(frame.height, target.height, best.height)
}

/// The stream to free for a video stream. It has to give back an encoder, or a
/// part of MaxEncodedPixelRate if the camera states that.
pub fn choose_victim(
    streams: &[SnapshotStream],
    states_pixel_rate: bool,
) -> Option<SnapshotStream> {
    let pixel_rate = |stream: &SnapshotStream| match stream.encoded_pixels && states_pixel_rate {
        true => {
            let pixels = stream.max_resolution.pixels();
            Some(pixels.saturating_mul(u64::from(stream.frame_rate)))
        }
        false => None,
    };
    streams
        .iter()
        .filter(|stream| {
            stream.reference_count == 0 && (stream.hardware_encoder || pixel_rate(stream).is_some())
        })
        .min_by_key(|stream| {
            let pixel_rate = pixel_rate(stream).unwrap_or(0);
            (!stream.hardware_encoder, Reverse(pixel_rate), stream.id)
        })
        .copied()
}

/// A stream of the camera that is sure to give as large a frame as `best`, the
/// capability that a new stream would have. `overlays` are the resolved ones.
pub fn find_adoptable(
    streams: &[SnapshotStream],
    best: &SnapshotCapability,
    hints: &SnapshotHints,
    overlays: Overlays,
) -> Option<SnapshotStream> {
    let target = hints.target;
    let needed = requested_resolution(best.resolution, target);
    let counts_width = target.is_none_or(|target| target.width.is_some());
    let counts_height = target.is_none_or(|target| target.height.is_some());
    streams
        .iter()
        .filter(|stream| {
            // The camera may return any size of the stream's range (§ 11.2.8.13.3).
            let requested = requested_resolution(stream.max_resolution, target);
            let width = requested.width.min(stream.min_resolution.width);
            let height = requested.height.min(stream.min_resolution.height);
            hints.codec.is_none_or(|codec| stream.codec == codec)
                && stream.overlays.satisfy(overlays)
                && hints
                    .max_resolution
                    .is_none_or(|max| stream.max_resolution.fits_in(max))
                && (!counts_width || width >= needed.width)
                && (!counts_height || height >= needed.height)
        })
        .min_by_key(|stream| target_order(stream.max_resolution, target))
        .copied()
}

/// The smallest that reaches the target goes first, then the larger ones, then
/// those that fall short, largest first.
fn target_order(size: Resolution, target: Option<ResolutionTarget>) -> (bool, u64) {
    let reaches = target.is_some_and(|target| {
        target.width.is_none_or(|width| size.width >= width)
            && target.height.is_none_or(|height| size.height >= height)
    });
    match reaches {
        true => (false, size.pixels()),
        false => (true, u64::MAX - size.pixels()),
    }
}

#[cfg(test)]
mod tests {
    use super::super::types::{VideoRange, H265, USAGE_LIVE_VIEW};
    use super::*;

    const FULL_HD: Resolution = size(1920, 1080);

    const fn size(width: u32, height: u32) -> Resolution {
        Resolution { width, height }
    }

    fn target(width: impl Into<Option<u32>>, height: impl Into<Option<u32>>) -> ResolutionTarget {
        ResolutionTarget {
            width: width.into(),
            height: height.into(),
        }
    }

    fn capability(width: u32, height: u32, encoder: bool) -> SnapshotCapability {
        SnapshotCapability {
            resolution: size(width, height),
            max_frame_rate: 1,
            codec: 0,
            requires_encoded_pixels: encoder,
            requires_hardware_encoder: encoder,
        }
    }

    fn stream(id: u16, width: u32, height: u32) -> SnapshotStream {
        SnapshotStream {
            id,
            codec: 0,
            frame_rate: 1,
            min_resolution: size(width, height),
            max_resolution: size(width, height),
            quality: QUALITY,
            reference_count: 0,
            encoded_pixels: true,
            hardware_encoder: true,
            overlays: Overlays::default(),
        }
    }

    fn widths(
        capabilities: &[SnapshotCapability],
        hints: SnapshotHints,
        exhausted: bool,
    ) -> Vec<u32> {
        let choice = choose_capabilities(capabilities, &hints, exhausted).unwrap();
        let chosen = choice.capabilities.iter();
        chosen.map(|chosen| chosen.resolution.width).collect()
    }

    fn towards(width: impl Into<Option<u32>>, height: impl Into<Option<u32>>) -> SnapshotHints {
        SnapshotHints {
            target: Some(target(width, height)),
            ..SnapshotHints::default()
        }
    }

    #[test]
    fn the_smallest_capability_that_reaches_the_target_goes_first() {
        let camera = [
            capability(640, 360, false),
            capability(1280, 720, false),
            capability(1920, 1080, false),
        ];
        let order = |hints| widths(&camera, hints, false);
        assert_eq!(order(SnapshotHints::default()), [1920, 1280, 640]);
        assert_eq!(order(towards(1000, None)), [1280, 1920, 640]);
        assert_eq!(order(towards(None, 700)), [1280, 1920, 640]);
        assert_eq!(order(towards(640, 400)), [1280, 1920, 640]);
        assert_eq!(order(towards(4000, None)), [1920, 1280, 640]);
        let below = SnapshotHints {
            max_resolution: Some(size(1280, 720)),
            ..towards(1500, None)
        };
        assert_eq!(order(below), [1280, 640]);
    }

    #[test]
    fn with_no_encoder_free_those_without_one_go_first() {
        let camera = [
            capability(320, 240, false),
            capability(1280, 720, true),
            capability(640, 480, false),
        ];
        assert_eq!(
            widths(&camera, SnapshotHints::default(), true),
            [640, 320, 1280]
        );
        assert_eq!(widths(&camera, towards(1000, None), true), [640, 320, 1280]);
        let choice = choose_capabilities(&camera, &towards(1000, None), true).unwrap();
        assert_eq!(choice.best, Some(camera[1]));
        // The hardware encoder counts only for encoded pixels.
        let sampled = SnapshotCapability {
            requires_encoded_pixels: false,
            ..camera[1]
        };
        assert!(uses_hardware_encoder(&camera[1]) && !uses_hardware_encoder(&sampled));
    }

    #[test]
    fn a_hint_that_nothing_meets_is_named() {
        let camera = [capability(640, 480, false), capability(1920, 1080, true)];
        let choose = |capabilities: &[SnapshotCapability], codec, max_resolution| {
            let hints = SnapshotHints {
                codec,
                max_resolution,
                target: None,
            };
            choose_capabilities(capabilities, &hints, false)
        };
        assert_eq!(choose(&camera, Some(7), None), Err(Unmet::Codec));
        // Too wide, though it is no taller.
        let narrow = Some(size(600, 1080));
        assert_eq!(choose(&camera, None, narrow), Err(Unmet::MaxResolution));
        let none = choose(&[], Some(7), narrow).unwrap();
        assert_eq!((none.capabilities.len(), none.best), (0, None));
    }

    #[test]
    fn an_encoder_is_taken_by_a_watched_video_or_by_any_snapshot_stream() {
        let video = |reference_count| VideoStream {
            id: 1,
            usage: USAGE_LIVE_VIEW,
            range: VideoRange {
                codec: H265,
                min_resolution: FULL_HD,
                max_resolution: FULL_HD,
                min_frame_rate: 1,
                max_frame_rate: 30,
                min_bit_rate: 1,
                max_bit_rate: 1,
                key_frame_interval: 4000,
                overlays: Overlays::default(),
            },
            reference_count,
        };
        let snapshot = stream(1, 1920, 1080);
        assert!(encoders_exhausted(Some(1), &[video(1)], &[]));
        assert!(!encoders_exhausted(Some(1), &[video(0)], &[]));
        assert!(!encoders_exhausted(Some(2), &[video(1)], &[]));
        assert!(encoders_exhausted(Some(2), &[video(1)], &[snapshot]));
        assert!(encoders_exhausted(None, &[video(1)], &[]));
        assert!(!encoders_exhausted(None, &[], &[]));
    }

    #[test]
    fn the_request_is_the_target_in_the_shape_of_the_source() {
        let requested = |available, target| requested_resolution(available, Some(target));
        assert_eq!(requested_resolution(FULL_HD, None), FULL_HD);
        assert_eq!(requested(FULL_HD, target(640, None)), size(640, 360));
        assert_eq!(requested(FULL_HD, target(None, 810)), size(1440, 810));
        assert_eq!(requested(FULL_HD, target(640, 640)), size(640, 360));
        assert_eq!(requested(FULL_HD, target(4000, 100)), size(178, 100));
        assert_eq!(requested(FULL_HD, target(4000, None)), FULL_HD);
        assert_eq!(requested(size(1920, 10), target(1, None)), size(1, 1));
    }

    #[test]
    fn a_frame_is_degraded_if_it_falls_short_on_every_stated_side() {
        let best = Some(capability(1920, 1080, true));
        let degraded = |frame, target| is_degraded(frame, best, Some(target));
        assert!(!degraded(size(320, 180), target(320, None)));
        assert!(degraded(size(160, 90), target(320, None)));
        assert!(!degraded(size(320, 180), target(320, 320)));
        assert!(degraded(size(1000, 100), target(None, 200)));
        // No capability reaches this one, so the largest is good enough.
        assert!(!degraded(FULL_HD, target(4000, None)));
        assert!(degraded(size(1280, 720), target(4000, None)));
        assert!(is_degraded(size(1280, 720), best, None));
        assert!(!is_degraded(size(160, 90), None, None));
    }

    #[test]
    fn the_stream_to_free_gives_the_most_back() {
        let victim = |streams: &[SnapshotStream], states_pixel_rate| {
            choose_victim(streams, states_pixel_rate).map(|stream| stream.id)
        };
        let pixels_only = SnapshotStream {
            hardware_encoder: false,
            frame_rate: 30,
            ..stream(1, 1920, 1080)
        };
        assert_eq!(victim(&[pixels_only, stream(2, 640, 480)], true), Some(2));
        assert_eq!(victim(&[pixels_only], true), Some(1));
        assert_eq!(victim(&[pixels_only], false), None);
        let fast = SnapshotStream {
            frame_rate: 30,
            ..stream(3, 640, 480)
        };
        let streams = [stream(9, 640, 480), stream(4, 640, 480)];
        assert_eq!(victim(&streams, true), Some(4));
        assert_eq!(
            victim(&[streams[0], stream(5, 1920, 1080), fast], true),
            Some(3)
        );
        let referenced = SnapshotStream {
            reference_count: 1,
            ..stream(1, 640, 480)
        };
        assert_eq!(victim(&[referenced], true), None);
    }

    #[test]
    fn a_stream_is_adopted_if_its_smallest_frame_is_as_good() {
        let best = capability(1920, 1080, true);
        let adopted = |streams: &[SnapshotStream], best: &SnapshotCapability, hints| {
            let adopted = find_adoptable(streams, best, &hints, Overlays::default());
            adopted.map(|stream| stream.id)
        };
        let any = SnapshotHints::default();
        let streams = [
            stream(8, 1920, 1080),
            stream(9, 2560, 1440),
            stream(10, 1280, 720),
        ];
        assert_eq!(adopted(&streams, &best, any), Some(9));
        assert_eq!(adopted(&streams, &best, towards(1000, None)), Some(10));
        // More pixels than 1920x1080, but short on one side.
        assert_eq!(adopted(&[stream(8, 3000, 700)], &best, any), None);
        let ranged = SnapshotStream {
            min_resolution: size(640, 360),
            ..streams[0]
        };
        assert_eq!(adopted(&[ranged], &best, any), None);
        assert_eq!(adopted(&[ranged], &best, towards(1000, None)), None);
        assert_eq!(adopted(&[ranged], &best, towards(640, None)), Some(8));
        // A stream of another shape will do where only one side is stated.
        let square = capability(640, 480, false);
        let wide = [stream(8, 640, 360)];
        assert_eq!(adopted(&wide, &square, towards(640, None)), Some(8));
        assert_eq!(adopted(&wide, &square, towards(640, 480)), None);
    }

    #[test]
    fn a_stream_outside_of_the_hints_is_not_adopted() {
        let best = capability(1280, 720, false);
        let adopted = |hints: SnapshotHints, watermark| {
            let overlays = Overlays {
                watermark: Some(watermark),
                osd: None,
            };
            find_adoptable(&[stream(8, 1920, 1080)], &best, &hints, overlays).is_some()
        };
        let any = SnapshotHints::default();
        assert!(adopted(any, false));
        assert!(!adopted(any, true));
        let codec = SnapshotHints {
            codec: Some(1),
            ..any
        };
        assert!(!adopted(codec, false));
        let ceiling = SnapshotHints {
            max_resolution: Some(size(1280, 1080)),
            ..any
        };
        assert!(!adopted(ceiling, false));
    }
}
