//! One camera: what it says of itself, and what it is asked to do.

use rs_matter::im::{AttrPath, GenericPath};
use serde_json::{json, Value};

use crate::matter::clusters::{self, FieldKind};
use crate::matter::tlv_json;
use crate::monitor::look_if_unreachable;
use crate::protocol::error::ApiError;
use crate::protocol::model::AttributesData;
use crate::state::ServerContext;
use crate::{time_sync, updates};

use super::errors::{not_supported, status_of, INVALID_IN_STATE};
use super::provider::{ProviderCommand, ProviderRequest};
use super::sessions::{Place, SessionId};
use super::state::{missing_clusters, stream_list, CameraState, AV_STREAMS, WEBRTC_PROVIDER};
use super::types::{AudioSettings, Resolution, SnapshotStream, StreamKind, VideoRange};

/// `WebRTCEndReasonEnum`.
#[derive(Clone, Copy, Debug)]
pub enum EndReason {
    UserHangup = 2,
    Unknown = 12,
}

fn answer_kind(command: ProviderCommand) -> FieldKind {
    let known = clusters::cluster(WEBRTC_PROVIDER);
    let known = known.and_then(|cluster| cluster.command_by_id(command as u32));
    known.map_or(FieldKind::Other, |known| known.response.clone())
}

/// A picture as the camera sends it, in Base64.
#[derive(Clone, Debug)]
pub struct Picture {
    pub data: String,
    pub codec: u32,
    pub resolution: Resolution,
}

#[derive(Clone, Copy)]
pub struct Camera<'a> {
    pub server: &'a ServerContext,
    pub place: Place,
}

impl<'a> Camera<'a> {
    pub fn new(server: &'a ServerContext, place: Place) -> Self {
        Self { server, place }
    }

    pub fn attributes(&self) -> Result<AttributesData, ApiError> {
        let (node_id, _) = self.place;
        let node = self.server.nodes.get(node_id);
        node.map(|node| node.attributes)
            .ok_or_else(|| ApiError::node_not_exists(node_id))
    }

    /// What the camera has last reported, with what was allocated since.
    pub fn state(&self) -> Result<CameraState, ApiError> {
        let attributes = self.attributes()?;
        let state = CameraState::read(&attributes, self.place.1);
        let mut state =
            state.ok_or_else(|| not_supported(&missing_clusters(&attributes, self.place.1)))?;
        self.server.cameras.leases.complete(self.place, &mut state);
        Ok(state)
    }

    /// The same for a session, which needs the WebRTC cluster too.
    pub fn streaming_state(&self) -> Result<CameraState, ApiError> {
        let missing = missing_clusters(&self.attributes()?, self.place.1);
        match missing.is_empty() {
            true => self.state(),
            false => Err(not_supported(&missing)),
        }
    }

    /// Send a command, and get the fields of the answer by their tags.
    async fn ask(&self, cluster: u32, command: &str, payload: Value) -> Result<Value, ApiError> {
        let known = clusters::cluster(cluster).and_then(|cluster| cluster.command(command));
        let known =
            known.ok_or_else(|| ApiError::sdk(format!("This build does not know {command}")))?;
        let payload = tlv_json::command_payload_from_json(known, &payload)?;
        let (node_id, endpoint) = self.place;
        let matter = &self.server.matter;
        matter
            .invoke(
                node_id,
                endpoint,
                cluster,
                known.id,
                payload,
                None,
                FieldKind::Other,
            )
            .await
            .inspect_err(|error| look_if_unreachable(self.server, node_id, error))
    }

    /// Change the camera's streams, and read the list anew: it answers before it
    /// reports the change.
    async fn change(
        &self,
        kind: StreamKind,
        command: &str,
        payload: Value,
    ) -> Result<Value, ApiError> {
        let answer = self.ask(AV_STREAMS, command, payload).await?;
        let (node_id, endpoint) = self.place;
        let list = GenericPath::new(Some(endpoint), Some(AV_STREAMS), Some(stream_list(kind)));
        let list = vec![AttrPath::from_gp(&list)];
        match self.server.matter.read_in_background(node_id, list).await {
            Ok(attributes) => {
                updates::accessed(self.server, node_id, attributes);
            }
            Err(error) => log::warn!(
                "Node {node_id} endpoint {endpoint}: the {} streams could not be read after a change: {error}",
                kind.name()
            ),
        }
        Ok(answer)
    }

    async fn allocate(
        &self,
        kind: StreamKind,
        command: &str,
        payload: Value,
    ) -> Result<u16, ApiError> {
        let answer = self.change(kind, command, payload).await?;
        let id = answer["0"].as_u64().and_then(|id| u16::try_from(id).ok());
        id.ok_or_else(|| ApiError::sdk(format!("The camera's answer to {command} has no id")))
    }

    pub async fn allocate_video(&self, usage: u32, range: &VideoRange) -> Result<u16, ApiError> {
        let payload = json!({
            "streamUsage": usage,
            "videoCodec": range.codec,
            "minFrameRate": range.min_frame_rate,
            "maxFrameRate": range.max_frame_rate,
            "minResolution": range.min_resolution.to_json(),
            "maxResolution": range.max_resolution.to_json(),
            "minBitRate": range.min_bit_rate,
            "maxBitRate": range.max_bit_rate,
            "keyFrameInterval": range.key_frame_interval,
            "watermarkEnabled": range.overlays.watermark,
            "osdEnabled": range.overlays.osd,
        });
        self.allocate(StreamKind::Video, "VideoStreamAllocate", payload)
            .await
    }

    pub async fn allocate_audio(
        &self,
        usage: u32,
        settings: &AudioSettings,
    ) -> Result<u16, ApiError> {
        let payload = json!({
            "streamUsage": usage,
            "audioCodec": settings.codec,
            "channelCount": settings.channel_count,
            "sampleRate": settings.sample_rate,
            "bitRate": settings.bit_rate,
            "bitDepth": settings.bit_depth,
        });
        self.allocate(StreamKind::Audio, "AudioStreamAllocate", payload)
            .await
    }

    /// `wanted` is a stream as it is to be. It has no id yet.
    pub async fn allocate_snapshot(&self, wanted: &SnapshotStream) -> Result<u16, ApiError> {
        let payload = json!({
            "imageCodec": wanted.codec,
            "maxFrameRate": wanted.frame_rate,
            "minResolution": wanted.min_resolution.to_json(),
            "maxResolution": wanted.max_resolution.to_json(),
            "quality": wanted.quality,
            "watermarkEnabled": wanted.overlays.watermark,
            "osdEnabled": wanted.overlays.osd,
        });
        self.allocate(StreamKind::Snapshot, "SnapshotStreamAllocate", payload)
            .await
    }

    pub async fn deallocate(&self, kind: StreamKind, id: u16) -> Result<(), ApiError> {
        let (command, field) = match kind {
            StreamKind::Video => ("VideoStreamDeallocate", "videoStreamId"),
            StreamKind::Audio => ("AudioStreamDeallocate", "audioStreamId"),
            StreamKind::Snapshot => ("SnapshotStreamDeallocate", "snapshotStreamId"),
        };
        self.change(kind, command, json!({ field: id }))
            .await
            .map(|_| ())
    }

    pub async fn capture(&self, stream_id: u16, size: Resolution) -> Result<Picture, ApiError> {
        let payload = json!({
            "snapshotStreamId": stream_id,
            "requestedResolution": size.to_json(),
        });
        let answer = self.ask(AV_STREAMS, "CaptureSnapshot", payload).await?;
        let number = |value: &Value| value.as_u64().and_then(|value| u32::try_from(value).ok());
        let picture = || {
            Some(Picture {
                data: answer["0"].as_str()?.to_string(),
                codec: number(&answer["1"])?,
                resolution: Resolution {
                    width: number(&answer["2"]["0"])?,
                    height: number(&answer["2"]["1"])?,
                },
            })
        };
        picture()
            .ok_or_else(|| ApiError::sdk("The camera's answer to CaptureSnapshot is not whole"))
    }

    /// Send a command of the WebRTC cluster. The answer is as clients get it.
    pub async fn provide(&self, request: &ProviderRequest) -> Result<Value, ApiError> {
        let (node_id, endpoint) = self.place;
        let matter = &self.server.matter;
        matter
            .invoke(
                node_id,
                endpoint,
                WEBRTC_PROVIDER,
                request.command as u32,
                request.payload(),
                None,
                answer_kind(request.command),
            )
            .await
            .inspect_err(|error| look_if_unreachable(self.server, node_id, error))
    }

    /// Make an offer or ask for one, and get the id of the session too.
    ///
    /// With a TURN or STUN server over TLS, a camera that does not know the time
    /// refuses. It is told the time then, and asked once more.
    pub async fn offer(&self, request: &ProviderRequest) -> Result<(u16, Value), ApiError> {
        let mut answer = self.provide(request).await;
        if let Err(refused) = &answer {
            let clock = request.needs_clock && request.session_id().is_none();
            if clock
                && status_of(refused) == Some(INVALID_IN_STATE)
                && time_sync::set_clock(self.server, self.place.0).await
            {
                match self.provide(request).await {
                    // The first answer says more than that it is not there now.
                    Err(error) if status_of(&error).is_none() => {}
                    second => answer = second,
                }
            }
        }
        let answer = answer?;
        let id = match answer_kind(request.command) {
            FieldKind::Struct(fields) => fields.field(0).and_then(|id| answer[id].as_u64()),
            _ => None,
        };
        let id = id.and_then(|id| u16::try_from(id).ok());
        let id = id.ok_or_else(|| ApiError::sdk("The camera's answer names no session"))?;
        Ok((id, answer))
    }

    pub fn session(&self, id: u16) -> SessionId {
        let place = self.place;
        SessionId { place, id }
    }

    pub async fn end_session(&self, id: u16, reason: EndReason) -> Result<(), ApiError> {
        let payload = json!({ "webRtcSessionId": id, "reason": reason as u8 });
        self.ask(WEBRTC_PROVIDER, "EndSession", payload)
            .await
            .map(|_| ())
    }
}
