//! A camera as it has reported itself: the attributes of its AV Stream Management
//! and WebRTC Transport Provider clusters.

use serde_json::Value;

use crate::protocol::model::AttributesData;

use super::types::*;

pub const AV_STREAMS: u32 = 0x0551;
pub const WEBRTC_PROVIDER: u32 = 0x0553;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sensor {
    pub resolution: Resolution,
    pub max_fps: u32,
    pub max_hdr_fps: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Microphone {
    pub channels: u32,
    pub codecs: Vec<u32>,
    pub sample_rates: Vec<u32>,
    pub bit_depths: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CameraState {
    pub features: Features,
    pub privacy: Privacy,
    pub max_concurrent_encoders: Option<u32>,
    pub max_encoded_pixel_rate: Option<u32>,
    pub max_network_bandwidth: Option<u32>,
    pub sensor: Option<Sensor>,
    pub min_viewport: Option<Resolution>,
    pub rate_distortion_points: Vec<RateDistortionPoint>,
    pub snapshot_capabilities: Vec<SnapshotCapability>,
    pub supported_usages: Vec<u32>,
    pub usage_priorities: Vec<u32>,
    pub videos: Vec<VideoStream>,
    pub audios: Vec<AudioStream>,
    pub snapshots: Vec<SnapshotStream>,
    pub microphone: Option<Microphone>,
    pub talk_support: Option<u32>,
}

/// A WebRTC session that the camera holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CameraSession {
    pub id: u16,
    pub peer_node_id: u64,
    pub peer_endpoint_id: u16,
    pub usage: u32,
    pub videos: Vec<u16>,
    pub audios: Vec<u16>,
}

/// The attributes of one cluster on one endpoint.
struct Cluster<'a> {
    attributes: &'a AttributesData,
    prefix: String,
}

impl<'a> Cluster<'a> {
    fn new(attributes: &'a AttributesData, endpoint: u16, cluster: u32) -> Self {
        Self {
            attributes,
            prefix: format!("{endpoint}/{cluster}/"),
        }
    }

    fn exists(&self) -> bool {
        let mut following = self.attributes.range(self.prefix.clone()..);
        following
            .next()
            .is_some_and(|(path, _)| path.starts_with(&self.prefix))
    }

    fn get(&self, attribute: u32) -> Option<&'a Value> {
        let value = self.attributes.get(&format!("{}{attribute}", self.prefix));
        value.filter(|value| !value.is_null())
    }

    fn number(&self, attribute: u32) -> Option<u32> {
        whole(self.get(attribute)?)
    }

    fn flag(&self, attribute: u32) -> Option<bool> {
        self.get(attribute)?.as_bool()
    }

    /// The entries that can be read. One that cannot is no reason to lose the rest.
    fn list<T>(&self, attribute: u32, read: impl Fn(&Value) -> Option<T>) -> Vec<T> {
        let entries = self.get(attribute).and_then(Value::as_array);
        entries.into_iter().flatten().filter_map(read).collect()
    }
}

fn whole(value: &Value) -> Option<u32> {
    u32::try_from(value.as_u64()?).ok()
}

fn member(value: &Value, tag: u8) -> Option<u32> {
    whole(value.get(tag.to_string())?)
}

fn id(value: &Value, tag: u8) -> Option<u16> {
    u16::try_from(member(value, tag)?).ok()
}

fn flag(value: &Value, tag: u8) -> Option<bool> {
    value.get(tag.to_string())?.as_bool()
}

fn numbers(value: &Value, tag: u8) -> Vec<u32> {
    let list = value.get(tag.to_string()).and_then(Value::as_array);
    list.into_iter().flatten().filter_map(whole).collect()
}

fn resolution(value: &Value) -> Option<Resolution> {
    Some(Resolution {
        width: member(value, 0)?,
        height: member(value, 1)?,
    })
}

fn resolution_in(value: &Value, tag: u8) -> Option<Resolution> {
    resolution(value.get(tag.to_string())?)
}

/// The clusters that streaming needs and the endpoint does not have.
pub fn missing_clusters(attributes: &AttributesData, endpoint: u16) -> Vec<u32> {
    let clusters = [AV_STREAMS, WEBRTC_PROVIDER].into_iter();
    clusters
        .filter(|cluster| !Cluster::new(attributes, endpoint, *cluster).exists())
        .collect()
}

/// The path of a list of streams, which a camera may be slow to report.
pub fn stream_list(kind: StreamKind) -> u32 {
    match kind {
        StreamKind::Video => 15,
        StreamKind::Audio => 16,
        StreamKind::Snapshot => 17,
    }
}

impl CameraState {
    pub fn read(attributes: &AttributesData, endpoint: u16) -> Option<Self> {
        let cluster = Cluster::new(attributes, endpoint, AV_STREAMS);
        if !cluster.exists() {
            return None;
        }
        Some(Self {
            features: Features::new(cluster.number(0xFFFC)),
            privacy: Privacy {
                soft_recording: cluster.flag(19),
                soft_livestream: cluster.flag(20),
                hard: cluster.flag(21),
            },
            max_concurrent_encoders: cluster.number(0),
            max_encoded_pixel_rate: cluster.number(1),
            max_network_bandwidth: cluster.number(11),
            sensor: cluster.get(2).and_then(|sensor| {
                Some(Sensor {
                    resolution: resolution(sensor)?,
                    max_fps: member(sensor, 2)?,
                    max_hdr_fps: member(sensor, 3),
                })
            }),
            min_viewport: cluster.get(4).and_then(resolution),
            rate_distortion_points: cluster.list(5, |point| {
                Some(RateDistortionPoint {
                    codec: member(point, 0)?,
                    resolution: resolution_in(point, 1)?,
                    min_bit_rate: member(point, 2)?,
                })
            }),
            snapshot_capabilities: cluster.list(10, |capability| {
                Some(SnapshotCapability {
                    resolution: resolution_in(capability, 0)?,
                    max_frame_rate: member(capability, 1)?,
                    codec: member(capability, 2)?,
                    requires_encoded_pixels: flag(capability, 3)?,
                    requires_hardware_encoder: flag(capability, 4).unwrap_or(false),
                })
            }),
            supported_usages: cluster.list(14, whole),
            usage_priorities: cluster.list(18, whole),
            videos: cluster.list(stream_list(StreamKind::Video), video),
            audios: cluster.list(stream_list(StreamKind::Audio), audio),
            snapshots: cluster.list(stream_list(StreamKind::Snapshot), snapshot),
            microphone: cluster.get(7).and_then(|microphone| {
                Some(Microphone {
                    channels: member(microphone, 0)?,
                    codecs: numbers(microphone, 1),
                    sample_rates: numbers(microphone, 2),
                    bit_depths: numbers(microphone, 3),
                })
            }),
            talk_support: cluster.number(9),
        })
    }

    pub fn lists(&self, kind: StreamKind, id: u16) -> bool {
        self.references(kind, id).is_some()
    }

    /// How many sessions use a stream. `None` if there is no such stream.
    pub fn references(&self, kind: StreamKind, id: u16) -> Option<u32> {
        let (videos, audios) = (self.videos.iter(), self.audios.iter());
        let ids: Vec<(u16, u32)> = match kind {
            StreamKind::Video => videos.map(|s| (s.id, s.reference_count)).collect(),
            StreamKind::Audio => audios.map(|s| (s.id, s.reference_count)).collect(),
            StreamKind::Snapshot => {
                let snapshots = self.snapshots.iter();
                snapshots.map(|s| (s.id, s.reference_count)).collect()
            }
        };
        let found = ids.into_iter().find(|(known, _)| *known == id);
        found.map(|(_, count)| count)
    }

    pub fn forget(&mut self, kind: StreamKind, id: u16) {
        match kind {
            StreamKind::Video => self.videos.retain(|stream| stream.id != id),
            StreamKind::Audio => self.audios.retain(|stream| stream.id != id),
            StreamKind::Snapshot => self.snapshots.retain(|stream| stream.id != id),
        }
    }

    /// Each codec once, in the order the camera states them.
    pub fn video_codecs(&self) -> Vec<u32> {
        let mut codecs = Vec::new();
        for point in &self.rate_distortion_points {
            if !codecs.contains(&point.codec) {
                codecs.push(point.codec);
            }
        }
        codecs
    }
}

fn video(stream: &Value) -> Option<VideoStream> {
    Some(VideoStream {
        id: id(stream, 0)?,
        usage: member(stream, 1)?,
        range: VideoRange {
            codec: member(stream, 2)?,
            min_frame_rate: member(stream, 3)?,
            max_frame_rate: member(stream, 4)?,
            min_resolution: resolution_in(stream, 5)?,
            max_resolution: resolution_in(stream, 6)?,
            min_bit_rate: member(stream, 7)?,
            max_bit_rate: member(stream, 8)?,
            key_frame_interval: member(stream, 9)?,
            overlays: Overlays {
                watermark: flag(stream, 10),
                osd: flag(stream, 11),
            },
        },
        reference_count: member(stream, 12)?,
    })
}

fn audio(stream: &Value) -> Option<AudioStream> {
    Some(AudioStream {
        id: id(stream, 0)?,
        usage: member(stream, 1)?,
        settings: AudioSettings {
            codec: member(stream, 2)?,
            channel_count: member(stream, 3)?,
            sample_rate: member(stream, 4)?,
            bit_rate: member(stream, 5)?,
            bit_depth: member(stream, 6)?,
        },
        reference_count: member(stream, 7)?,
    })
}

fn snapshot(stream: &Value) -> Option<SnapshotStream> {
    Some(SnapshotStream {
        id: id(stream, 0)?,
        codec: member(stream, 1)?,
        frame_rate: member(stream, 2)?,
        min_resolution: resolution_in(stream, 3)?,
        max_resolution: resolution_in(stream, 4)?,
        quality: member(stream, 5)?,
        reference_count: member(stream, 6)?,
        encoded_pixels: flag(stream, 7)?,
        hardware_encoder: flag(stream, 8)?,
        overlays: Overlays {
            watermark: flag(stream, 9),
            osd: flag(stream, 10),
        },
    })
}

/// The sessions a camera lists on an endpoint. `None` if it has not said.
pub fn sessions(attributes: &AttributesData, endpoint: u16) -> Option<Vec<CameraSession>> {
    let provider = Cluster::new(attributes, endpoint, WEBRTC_PROVIDER);
    provider.get(0)?;
    // CurrentFabricIndex. Other fabrics have nodes with the same ids.
    let own_fabric = attributes.get("0/62/5").and_then(whole);
    Some(provider.list(0, |session| {
        let fabric = member(session, 254);
        if fabric.is_some() && own_fabric.is_some() && fabric != own_fabric {
            return None;
        }
        // Lists since revision 2 of the cluster, and one id before.
        let streams = |list: u8, single: u8| {
            let ids = numbers(session, list);
            let ids = ids.into_iter().filter_map(|id| u16::try_from(id).ok());
            let ids: Vec<u16> = ids.collect();
            match ids.is_empty() {
                true => id(session, single).into_iter().collect(),
                false => ids,
            }
        };
        Some(CameraSession {
            id: id(session, 0)?,
            peer_node_id: session.get("1")?.as_u64()?,
            peer_endpoint_id: id(session, 2)?,
            usage: member(session, 3)?,
            videos: streams(7, 4),
            audios: streams(8, 5),
        })
    }))
}

pub fn provider_revision(attributes: &AttributesData, endpoint: u16) -> Option<u64> {
    Cluster::new(attributes, endpoint, WEBRTC_PROVIDER)
        .get(0xFFFD)?
        .as_u64()
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use serde_json::json;

    /// A 1080p camera with H.264, Opus and JPEG, and no streams.
    pub fn camera() -> AttributesData {
        let size = |width, height| json!({ "0": width, "1": height });
        let of = |cluster: u32, attribute: u32| format!("1/{cluster}/{attribute}");
        AttributesData::from([
            (of(AV_STREAMS, 0), json!(2)),
            (of(AV_STREAMS, 1), json!(248_832_000)),
            (of(AV_STREAMS, 2), json!({ "0": 1920, "1": 1080, "2": 60 })),
            (of(AV_STREAMS, 4), size(640, 360)),
            (
                of(AV_STREAMS, 5),
                json!([
                    { "0": 0, "1": size(640, 360), "2": 500_000 },
                    { "0": 0, "1": size(1920, 1080), "2": 2_000_000 }
                ]),
            ),
            (
                of(AV_STREAMS, 7),
                json!({ "0": 2, "1": [0], "2": [16_000, 48_000], "3": [16, 24] }),
            ),
            (of(AV_STREAMS, 9), json!(1)),
            (
                of(AV_STREAMS, 10),
                json!([{ "0": size(1920, 1080), "1": 5, "2": 0, "3": true, "4": true },
                    { "0": size(640, 360), "1": 5, "2": 0, "3": false, "4": false }]),
            ),
            (of(AV_STREAMS, 11), json!(128_000_000)),
            (of(AV_STREAMS, 14), json!([3, 1])),
            (of(AV_STREAMS, 15), json!([])),
            (of(AV_STREAMS, 16), json!([])),
            (of(AV_STREAMS, 17), json!([])),
            (of(AV_STREAMS, 18), json!([3, 1])),
            (of(AV_STREAMS, 0xFFFC), json!(0b111)),
            (of(WEBRTC_PROVIDER, 0), json!([])),
            (of(WEBRTC_PROVIDER, 0xFFFD), json!(2)),
        ])
    }

    #[test]
    fn a_camera_is_read_from_its_attributes() {
        let mut attributes = camera();
        attributes.insert(
            "1/1361/15".into(),
            json!([{ "0": 7, "1": 3, "2": 0, "3": 30, "4": 30, "5": { "0": 640, "1": 360 },
                "6": { "0": 1280, "1": 720 }, "7": 1, "8": 2, "9": 4000, "12": 1 }, { "0": 8 }]),
        );
        let state = CameraState::read(&attributes, 1).unwrap();
        assert_eq!(state.sensor.as_ref().unwrap().max_fps, 60);
        assert_eq!(state.video_codecs(), [H264]);
        assert_eq!(state.microphone.as_ref().unwrap().sample_rates.len(), 2);
        assert_eq!(state.privacy, Privacy::default());
        // The second one cannot be read.
        let [stream] = state.videos[..] else {
            panic!("{:?}", state.videos)
        };
        assert_eq!((stream.id, stream.reference_count), (7, 1));
        assert_eq!(stream.range.overlays, Overlays::default());
        assert_eq!(CameraState::read(&attributes, 2), None);
        assert!(missing_clusters(&attributes, 1).is_empty());
        assert_eq!(
            missing_clusters(&attributes, 2),
            [AV_STREAMS, WEBRTC_PROVIDER]
        );
    }

    #[test]
    fn a_session_names_its_streams_in_either_form() {
        let mut attributes = camera();
        attributes.insert(
            "1/1363/0".into(),
            json!([{ "0": 3, "1": 112233, "2": 0, "3": 3, "4": null, "5": 9, "6": false, "7": [1, 2] }]),
        );
        let sessions = sessions(&attributes, 1).unwrap();
        assert_eq!(sessions[0].videos, [1, 2]);
        assert_eq!(sessions[0].audios, [9]);
        assert_eq!(super::sessions(&attributes, 2), None);

        attributes.insert("0/62/5".into(), json!(2));
        attributes.insert(
            "1/1363/0".into(),
            json!([{ "0": 3, "1": 5, "2": 0, "3": 3, "254": 1 },
                { "0": 4, "1": 5, "2": 0, "3": 3, "254": 2 }]),
        );
        let own = super::sessions(&attributes, 1).unwrap();
        assert_eq!(
            own.iter().map(|session| session.id).collect::<Vec<_>>(),
            [4]
        );
        assert_eq!(provider_revision(&attributes, 1), Some(2));
    }
}
