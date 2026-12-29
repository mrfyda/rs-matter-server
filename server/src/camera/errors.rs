//! Why a camera cannot do what a client asks, with the facts to act on.

use serde_json::{json, Value};

use crate::protocol::error::{ApiError, DeviceStatus, ErrorCode};

use super::types::Feature;

/// Statuses that a camera refuses an allocation with.
pub const NOT_FOUND: u16 = 0x8B;
pub const CONSTRAINT_ERROR: u16 = 0x87;
pub const RESOURCE_EXHAUSTED: u16 = 0x89;
pub const INVALID_IN_STATE: u16 = 0xCB;
pub const DYNAMIC_CONSTRAINT_ERROR: u16 = 0xCF;

pub fn status_of(error: &ApiError) -> Option<u16> {
    error.status.map(|answer| answer.status)
}

/// What keeps the camera, the offer and the request from going together.
#[derive(Clone, Debug, PartialEq)]
pub enum Mismatch {
    Codec,
    /// With the bound that cannot be met, if one is known.
    Bounds(Option<Value>),
    Feature(Feature),
    Capability,
    Offer,
    NoMedia,
    Level,
}

/// Error 102.
#[derive(Clone, Debug)]
pub struct Incompatible {
    pub reason: Mismatch,
    pub track: Option<&'static str>,
    /// What the camera has, and what was asked of it, by name.
    pub device: Vec<String>,
    pub requested: Vec<String>,
    pub device_status: Option<u16>,
}

impl Incompatible {
    pub fn new(reason: Mismatch) -> Self {
        Self {
            reason,
            track: None,
            device: Vec::new(),
            requested: Vec::new(),
            device_status: None,
        }
    }
}

impl From<Incompatible> for ApiError {
    fn from(why: Incompatible) -> Self {
        let (reason, message) = match why.reason {
            Mismatch::Codec => (
                "codec",
                "No codec supported by both the camera and the caller",
            ),
            Mismatch::Bounds(_) => (
                "bounds",
                "Camera cannot serve the requested stream parameters",
            ),
            Mismatch::Feature(_) => (
                "feature",
                "Camera does not advertise the feature this request needs",
            ),
            Mismatch::Capability => (
                "capability",
                "Camera states no capability this request can use",
            ),
            Mismatch::Offer => (
                "offer",
                "The offer does not carry this track's media to the peer",
            ),
            Mismatch::NoMedia => (
                "no_media",
                "The request leaves no media for the session to carry",
            ),
            Mismatch::Level => (
                "level",
                "Offer states a codec level this server cannot bound a stream by",
            ),
        };
        let mut details = json!({
            "message": message,
            "reason": reason,
            "device": why.device,
            "requested": why.requested,
        });
        if let Some(track) = why.track {
            details["track"] = track.into();
        }
        match why.reason {
            Mismatch::Feature(feature) => details["feature"] = feature.name().into(),
            Mismatch::Bounds(Some(bound)) => details["bound"] = bound,
            _ => {}
        }
        if let Some(status) = why.device_status {
            details["device_status"] = status.into();
        }
        ApiError::new(ErrorCode::CameraStreamIncompatible, details.to_string())
    }
}

/// Error 103, with the streams that take up the camera: kind, id and references.
pub fn exhausted(
    allocated: &[(&'static str, u16, u32)],
    max_concurrent_encoders: Option<u32>,
    max_encoded_pixel_rate: Option<u32>,
) -> ApiError {
    let allocated: Vec<Value> = allocated
        .iter()
        .map(|(kind, id, count)| json!({ "kind": kind, "stream_id": id, "reference_count": count }))
        .collect();
    let mut details = json!({
        "message": "Camera has no capacity for this stream",
        "allocated": allocated,
    });
    for (name, limit) in [
        ("max_concurrent_encoders", max_concurrent_encoders),
        ("max_encoded_pixel_rate", max_encoded_pixel_rate),
    ] {
        if let Some(limit) = limit {
            details[name] = limit.into();
        }
    }
    ApiError::new(ErrorCode::CameraResourceExhausted, details.to_string())
}

/// Error 104.
pub fn in_use(stream_id: u16, reference_count: u32, answer: Option<DeviceStatus>) -> ApiError {
    let mut details = json!({
        "message": "Stream is in use and cannot be released",
        "stream_id": stream_id,
    });
    if reference_count > 0 {
        details["reference_count"] = reference_count.into();
    }
    ApiError {
        status: answer,
        ..ApiError::new(ErrorCode::CameraStreamInUse, details.to_string())
    }
}

/// Error 105.
pub fn not_supported(missing_clusters: &[u32]) -> ApiError {
    let details = json!({
        "message": "Endpoint does not support camera streaming",
        "missing_clusters": missing_clusters,
    });
    ApiError::new(ErrorCode::CameraNotSupported, details.to_string())
}

/// Error 106 in place of a camera's refusal, if a privacy switch explains it.
pub fn private(error: ApiError, modes: &[&str]) -> ApiError {
    if status_of(&error) != Some(INVALID_IN_STATE) || modes.is_empty() {
        return error;
    }
    let details = json!({
        "message": "Camera privacy mode is enabled",
        "modes": modes,
        "device_status": INVALID_IN_STATE,
    });
    ApiError {
        status: error.status,
        ..ApiError::new(ErrorCode::CameraPrivacyMode, details.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn details(error: &ApiError) -> Value {
        serde_json::from_str(&error.details).unwrap()
    }

    #[test]
    fn a_client_reads_the_facts_from_the_details() {
        let error: ApiError = Incompatible {
            track: Some("video"),
            device: vec!["H265".into()],
            requested: vec!["H264".into()],
            ..Incompatible::new(Mismatch::Codec)
        }
        .into();
        assert_eq!(error.code.as_i64(), 102);
        let facts = details(&error);
        assert_eq!(facts["reason"], json!("codec"));
        assert_eq!(facts["device"], json!(["H265"]));
        assert!(facts.get("device_status").is_none());

        let full = exhausted(&[("video", 3, 1)], Some(1), None);
        assert_eq!(full.code.as_i64(), 103);
        assert_eq!(details(&full)["allocated"][0]["stream_id"], json!(3));
        assert!(details(&full).get("max_encoded_pixel_rate").is_none());
    }

    #[test]
    fn a_refusal_is_put_down_to_privacy_only_if_a_switch_is_on() {
        let refused = |status| ApiError {
            status: Some(DeviceStatus {
                status,
                cluster_status: None,
            }),
            ..ApiError::sdk("refused")
        };
        let code = |error, modes| private(error, modes).code.as_i64();
        assert_eq!(code(refused(INVALID_IN_STATE), &["hard_mode_on"]), 106);
        assert_eq!(code(refused(INVALID_IN_STATE), &[]), 7);
        assert_eq!(code(refused(NOT_FOUND), &["hard_mode_on"]), 7);
    }
}
