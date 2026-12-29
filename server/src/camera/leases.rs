//! The streams that this server has allocated.
//!
//! A camera does not say who allocated a stream, and may report a new one late.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use super::sessions::Place;
use super::state::CameraState;
use super::types::{AudioStream, SnapshotStream, StreamKind, VideoStream};

/// How long a stream counts that the camera has not reported.
const UNREPORTED_FOR: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stream {
    Video(VideoStream),
    Audio(AudioStream),
    Snapshot(SnapshotStream),
}

impl Stream {
    pub fn kind(&self) -> StreamKind {
        match self {
            Self::Video(_) => StreamKind::Video,
            Self::Audio(_) => StreamKind::Audio,
            Self::Snapshot(_) => StreamKind::Snapshot,
        }
    }

    pub fn id(&self) -> u16 {
        match self {
            Self::Video(stream) => stream.id,
            Self::Audio(stream) => stream.id,
            Self::Snapshot(stream) => stream.id,
        }
    }

    fn is(&self, kind: StreamKind, id: u16) -> bool {
        self.kind() == kind && self.id() == id
    }
}

struct Lease {
    stream: Stream,
    allocated: Instant,
    reported: bool,
}

#[derive(Default)]
pub struct Leases(Mutex<BTreeMap<Place, Vec<Lease>>>);

impl Leases {
    pub fn record(&self, camera: Place, stream: Stream) {
        self.forget(camera, stream.kind(), stream.id());
        let mut leases = self.0.lock().unwrap();
        leases.entry(camera).or_default().push(Lease {
            stream,
            allocated: Instant::now(),
            reported: false,
        });
    }

    pub fn forget(&self, camera: Place, kind: StreamKind, id: u16) {
        let mut leases = self.0.lock().unwrap();
        if let Some(leases) = leases.get_mut(&camera) {
            leases.retain(|lease| !lease.stream.is(kind, id));
        }
    }

    pub fn forget_node(&self, node_id: u64) {
        let mut leases = self.0.lock().unwrap();
        leases.retain(|(node, _), _| *node != node_id);
    }

    pub fn has(&self, camera: Place, kind: StreamKind, id: u16) -> bool {
        self.find(camera, |stream| stream.is(kind, id))
    }

    /// Whether a snapshot stream is one of these. A camera that has restarted may
    /// have given the id to another.
    pub fn has_snapshot(&self, camera: Place, reported: &SnapshotStream) -> bool {
        self.find(camera, |stream| match stream {
            Stream::Snapshot(own) => {
                own.id == reported.id
                    && own.codec == reported.codec
                    && own.min_resolution == reported.min_resolution
                    && own.max_resolution == reported.max_resolution
            }
            _ => false,
        })
    }

    fn find(&self, camera: Place, is: impl Fn(&Stream) -> bool) -> bool {
        let leases = self.0.lock().unwrap();
        let mut leases = leases.get(&camera).into_iter().flatten();
        leases.any(|lease| is(&lease.stream))
    }

    /// Compare with what the camera reports, and add what it has yet to report.
    pub fn complete(&self, camera: Place, state: &mut CameraState) {
        let mut all = self.0.lock().unwrap();
        let Some(leases) = all.get_mut(&camera) else {
            return;
        };
        leases.retain_mut(|lease| {
            let listed = state.lists(lease.stream.kind(), lease.stream.id());
            let gone = lease.reported && !listed;
            lease.reported |= listed;
            if !lease.reported && lease.allocated.elapsed() < UNREPORTED_FOR {
                match lease.stream {
                    Stream::Video(stream) => state.videos.push(stream),
                    Stream::Audio(stream) => state.audios.push(stream),
                    Stream::Snapshot(stream) => state.snapshots.push(stream),
                }
            }
            !gone
        });
    }
}

#[cfg(test)]
mod tests {
    use super::super::state::tests::camera;
    use super::super::types::AudioSettings;
    use super::*;

    #[test]
    fn a_stream_counts_before_it_is_reported_and_not_after_it_is_gone() {
        const CAMERA: Place = (1, 1);
        let leases = Leases::default();
        let settings = AudioSettings {
            codec: 0,
            channel_count: 2,
            sample_rate: 48_000,
            bit_rate: 64_000,
            bit_depth: 24,
        };
        let stream = AudioStream {
            id: 4,
            usage: 3,
            settings,
            reference_count: 0,
        };
        leases.record(CAMERA, Stream::Audio(stream));
        let reported = CameraState::read(&camera(), 1).unwrap();
        let mut early = reported.clone();
        leases.complete(CAMERA, &mut early);
        assert_eq!(early.audios, [stream]);

        leases.complete(CAMERA, &mut early);
        assert_eq!(early.audios.len(), 1);
        assert!(leases.has(CAMERA, StreamKind::Audio, 4));
        assert!(!leases.has(CAMERA, StreamKind::Video, 4));

        let mut gone = reported.clone();
        leases.complete(CAMERA, &mut gone);
        assert!(gone.audios.is_empty());
        assert!(!leases.has(CAMERA, StreamKind::Audio, 4));
    }
}
