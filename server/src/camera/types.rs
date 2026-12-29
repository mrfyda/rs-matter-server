//! The terms in which a camera describes itself, and their names on the wire.

use serde_json::{json, Value};

/// Names of a cluster enum, in the order of their numbers.
type Names = &'static [&'static str];

pub const VIDEO_CODECS: Names = &["H264", "H265", "H266", "AV1"];
pub const AUDIO_CODECS: Names = &["OPUS", "AAC"];
pub const IMAGE_CODECS: Names = &["JPEG", "HEIC"];
pub const STREAM_USAGES: Names = &["Internal", "Recording", "Analysis", "LiveView"];
pub const TALK_SUPPORT: Names = &["NotSupported", "HalfDuplex", "FullDuplex"];

#[cfg(test)]
pub const H264: u32 = 0;
#[cfg(test)]
pub const H265: u32 = 1;

pub const USAGE_INTERNAL: u32 = 0;
pub const USAGE_RECORDING: u32 = 1;
pub const USAGE_ANALYSIS: u32 = 2;
pub const USAGE_LIVE_VIEW: u32 = 3;

/// The name of a value, or its digits if this build knows none.
pub fn name_of(names: Names, value: u32) -> String {
    match names.get(value as usize) {
        Some(name) => name.to_string(),
        None => value.to_string(),
    }
}

/// The value of a name, in any case.
pub fn value_of(names: Names, name: &str) -> Option<u32> {
    let known = names
        .iter()
        .position(|known| known.eq_ignore_ascii_case(name));
    known.map(|value| value as u32)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resolution {
    pub width: u32,
    pub height: u32,
}

impl Resolution {
    pub fn pixels(self) -> u64 {
        u64::from(self.width) * u64::from(self.height)
    }

    /// Whether neither side is larger than the other's.
    pub fn fits_in(self, other: Self) -> bool {
        self.width <= other.width && self.height <= other.height
    }

    pub fn to_json(self) -> Value {
        json!({ "width": self.width, "height": self.height })
    }
}

/// A size that a client wants, with at least one side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolutionTarget {
    pub width: Option<u32>,
    pub height: Option<u32>,
}

/// The bits of the FeatureMap. `None` until the camera has reported it: one of
/// Audio, Video and Snapshot is mandatory, so without any it has not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Features(Option<u32>);

/// A feature by its bit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Feature {
    Audio = 0,
    Video = 1,
    Snapshot = 2,
    Watermark = 6,
    OnScreenDisplay = 7,
    HighDynamicRange = 9,
}

const FEATURES: Names = &[
    "Audio",
    "Video",
    "Snapshot",
    "Privacy",
    "Speaker",
    "ImageControl",
    "Watermark",
    "OnScreenDisplay",
    "LocalStorage",
    "HighDynamicRange",
    "NightVision",
];

impl Feature {
    pub fn name(self) -> &'static str {
        FEATURES[self as usize]
    }
}

impl Features {
    pub fn new(map: Option<u32>) -> Self {
        const MEDIA: u32 = 0b111;
        Self(map.filter(|map| map & MEDIA != 0))
    }

    /// `None` if the camera has not said.
    pub fn has(self, feature: Feature) -> Option<bool> {
        self.0.map(|map| map & (1 << feature as u32) != 0)
    }

    pub fn lacks(self, feature: Feature) -> bool {
        self.has(feature) == Some(false)
    }

    pub fn names(self) -> Option<Vec<&'static str>> {
        let map = self.0?;
        let named = FEATURES.iter().enumerate();
        let has = named.filter(|(bit, _)| map & (1 << bit) != 0);
        Some(has.map(|(_, name)| *name).collect())
    }
}

/// What the camera draws into a picture. `None` where nothing is stated, which is
/// not the same as `false`: a camera without the feature refuses the field.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Overlays {
    pub watermark: Option<bool>,
    pub osd: Option<bool>,
}

impl Overlays {
    /// What to ask of a camera with these features (Matter Core § 11.2.8.4). The
    /// error is a feature that is asked for and missing.
    pub fn resolve(self, features: Features) -> Result<Self, Feature> {
        let one = |stated: Option<bool>, feature| match (features.has(feature), stated) {
            (Some(true), stated) => Ok(Some(stated.unwrap_or(false))),
            (Some(false), Some(true)) => Err(feature),
            (Some(false), _) => Ok(None),
            (None, stated) => Ok(stated),
        };
        Ok(Self {
            watermark: one(self.watermark, Feature::Watermark)?,
            osd: one(self.osd, Feature::OnScreenDisplay)?,
        })
    }

    /// Whether a stream that has these has what is wanted.
    pub fn satisfy(self, wanted: Self) -> bool {
        let same = |has: Option<bool>, wanted: Option<bool>| {
            wanted.is_none_or(|wanted| has.unwrap_or(false) == wanted)
        };
        same(self.watermark, wanted.watermark) && same(self.osd, wanted.osd)
    }
}

/// One set of values for `VideoStreamAllocate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VideoRange {
    pub codec: u32,
    pub min_resolution: Resolution,
    pub max_resolution: Resolution,
    pub min_frame_rate: u32,
    pub max_frame_rate: u32,
    pub min_bit_rate: u32,
    pub max_bit_rate: u32,
    pub key_frame_interval: u32,
    pub overlays: Overlays,
}

/// One set of values for `AudioStreamAllocate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AudioSettings {
    pub codec: u32,
    pub channel_count: u32,
    pub sample_rate: u32,
    pub bit_rate: u32,
    pub bit_depth: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VideoStream {
    pub id: u16,
    pub usage: u32,
    pub range: VideoRange,
    pub reference_count: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AudioStream {
    pub id: u16,
    pub usage: u32,
    pub settings: AudioSettings,
    pub reference_count: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotStream {
    pub id: u16,
    pub codec: u32,
    pub frame_rate: u32,
    pub min_resolution: Resolution,
    pub max_resolution: Resolution,
    pub quality: u32,
    pub reference_count: u32,
    /// Whether it counts towards MaxEncodedPixelRate.
    pub encoded_pixels: bool,
    /// Whether it takes one of MaxConcurrentEncoders.
    pub hardware_encoder: bool,
    pub overlays: Overlays,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum StreamKind {
    Video,
    Audio,
    Snapshot,
}

impl StreamKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Video => "video",
            Self::Audio => "audio",
            Self::Snapshot => "snapshot",
        }
    }

    pub fn named(name: &str) -> Option<Self> {
        let mut all = [Self::Video, Self::Audio, Self::Snapshot].into_iter();
        all.find(|kind| kind.name() == name)
    }
}

/// The least bit rate for a codec at a size, as the camera states it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateDistortionPoint {
    pub codec: u32,
    pub resolution: Resolution,
    pub min_bit_rate: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotCapability {
    pub resolution: Resolution,
    pub max_frame_rate: u32,
    pub codec: u32,
    pub requires_encoded_pixels: bool,
    pub requires_hardware_encoder: bool,
}

/// The switches that keep a camera from streaming. `None` where it has none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Privacy {
    pub soft_recording: Option<bool>,
    pub soft_livestream: Option<bool>,
    pub hard: Option<bool>,
}

impl Privacy {
    /// The switches that are on and forbid a session of this usage.
    pub fn forbids_session(self, usage: u32) -> Vec<&'static str> {
        let recording = matches!(usage, USAGE_RECORDING | USAGE_ANALYSIS);
        self.on(usage == USAGE_LIVE_VIEW, recording)
    }

    pub fn forbids_snapshot(self) -> Vec<&'static str> {
        self.on(true, false)
    }

    fn on(self, livestream: bool, recording: bool) -> Vec<&'static str> {
        let mut on = Vec::new();
        if self.hard == Some(true) {
            on.push("hard_mode_on");
        }
        if livestream && self.soft_livestream == Some(true) {
            on.push("soft_livestream_mode_enabled");
        }
        if recording && self.soft_recording == Some(true) {
            on.push("soft_recording_mode_enabled");
        }
        on
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reported_name_can_be_sent_back() {
        for (value, name) in VIDEO_CODECS.iter().enumerate() {
            assert_eq!(name_of(VIDEO_CODECS, value as u32), *name);
            let lower = name.to_lowercase();
            assert_eq!(value_of(VIDEO_CODECS, &lower), Some(value as u32));
        }
        assert_eq!(name_of(AUDIO_CODECS, 9), "9");
        assert_eq!(value_of(STREAM_USAGES, "liveview"), Some(USAGE_LIVE_VIEW));
        assert_eq!(value_of(STREAM_USAGES, "3"), None);
    }

    #[test]
    fn a_feature_map_without_media_has_not_arrived() {
        assert_eq!(Features::new(Some(0)).names(), None);
        assert!(!Features::new(None).lacks(Feature::Video));
        let camera = Features::new(Some(0b100_0010));
        assert_eq!(camera.names().unwrap(), ["Video", "Watermark"]);
        assert!(camera.lacks(Feature::Audio));
    }

    #[test]
    fn an_overlay_is_stated_exactly_where_the_camera_has_it() {
        let stated = |watermark, osd| Overlays { watermark, osd };
        let camera = Features::new(Some(0b100_0010));
        let unstated = Overlays::default().resolve(camera);
        assert_eq!(unstated, Ok(stated(Some(false), None)));
        let osd = stated(None, Some(true)).resolve(camera);
        assert_eq!(osd, Err(Feature::OnScreenDisplay));
        assert_eq!(
            stated(None, Some(false)).resolve(camera),
            Ok(stated(Some(false), None))
        );
        let unknown = Features::new(None);
        let watermark = stated(Some(true), None);
        assert_eq!(watermark.resolve(unknown), Ok(watermark));

        assert!(Overlays::default().satisfy(stated(Some(false), None)));
        assert!(!Overlays::default().satisfy(stated(Some(true), None)));
    }

    #[test]
    fn a_switch_forbids_what_it_is_for() {
        let privacy = Privacy {
            soft_recording: Some(true),
            soft_livestream: Some(true),
            hard: Some(false),
        };
        assert_eq!(
            privacy.forbids_session(USAGE_LIVE_VIEW),
            ["soft_livestream_mode_enabled"]
        );
        assert_eq!(
            privacy.forbids_session(USAGE_RECORDING),
            ["soft_recording_mode_enabled"]
        );
        assert_eq!(privacy.forbids_snapshot(), ["soft_livestream_mode_enabled"]);
        let hard = Privacy {
            hard: Some(true),
            ..Privacy::default()
        };
        assert_eq!(hard.forbids_session(USAGE_LIVE_VIEW), ["hard_mode_on"]);
    }
}
