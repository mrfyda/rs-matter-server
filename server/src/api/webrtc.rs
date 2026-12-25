//! WebRTC provider commands.
//!
//! One half of a camera negotiation: the client's request goes out to the
//! camera's WebRTC Transport Provider cluster from here. The camera's reply
//! comes back the other way, as an invoke on the WebRTC Transport Requestor
//! cluster `responder::webrtc` hosts, and reaches the client as a
//! `webrtc_callback` event.
//!
//! The commands a client may send this way are the four the reference takes.
//! Ending a session is `device_command`'s job.

use serde_json::Value;

use crate::matter::{clusters, tlv_json};
use crate::protocol::error::{ApiError, ApiResult};
use crate::protocol::message::Args;
use crate::responder::webrtc::WEBRTC_REQUESTOR_ENDPOINT;

use super::{require_node, CallContext};

/// The camera's WebRTC Transport Provider cluster.
const WEBRTC_PROVIDER_CLUSTER: u32 = 0x0553;

const ORIGINATING_ENDPOINT: &str = "originatingEndpointID";

/// The commands a client may send through this route.
const SIGNALLING_COMMANDS: [&str; 4] = [
    "ProvideOffer",
    "SolicitOffer",
    "ProvideAnswer",
    "ProvideIceCandidates",
];

pub async fn send_provider_command(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    let endpoint = args.req_u16("endpoint_id")?;
    let command_name = args.req_str("command_name")?;
    let mut payload = args.value("payload").unwrap_or_default();

    if !SIGNALLING_COMMANDS
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(command_name))
    {
        return Err(ApiError::invalid_args(format!(
            "Unknown WebRTC provider command '{}'; expected one of {}",
            command_name,
            SIGNALLING_COMMANDS.join(", ")
        )));
    }

    // The cluster metadata resolves the command and its payload field names,
    // exactly as `device_command` does — an SDP is a string field like any
    // other, and the session ids are integers.
    let cluster = clusters::cluster(WEBRTC_PROVIDER_CLUSTER).ok_or_else(|| {
        ApiError::sdk("This build has no metadata for the WebRTC Transport Provider cluster")
    })?;
    let command = cluster.command(command_name).ok_or_else(|| {
        ApiError::invalid_args(format!(
            "The WebRTC Transport Provider cluster has no '{}' command",
            command_name
        ))
    })?;
    // Only this server knows on which endpoint it takes the camera's calls.
    let own_endpoint = command.request_tag(ORIGINATING_ENDPOINT);
    if let (Some(fields), Some(_)) = (payload.as_object_mut(), own_endpoint) {
        fields.retain(|name, _| command.request_tag(name) != own_endpoint);
        fields.insert(
            ORIGINATING_ENDPOINT.into(),
            WEBRTC_REQUESTOR_ENDPOINT.into(),
        );
    }
    let encoded = tlv_json::command_payload_from_json(command, &payload)?;

    let result = context
        .server
        .matter
        .invoke(
            node_id,
            endpoint,
            WEBRTC_PROVIDER_CLUSTER,
            command.id,
            encoded,
            None,
            command.response.clone(),
        )
        .await?;
    // The reference answers null for a command that has no response of its own.
    let empty = result.as_object().is_some_and(|fields| fields.is_empty());
    Ok(if empty { Value::Null } else { result })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context};
    use crate::protocol::model::MatterNodeData;
    use crate::storage::StoredNode;
    use futures_lite::future::block_on;
    use serde_json::json;

    fn context_with_node() -> crate::state::ServerContext {
        let context = test_context();
        context.nodes.upsert(StoredNode::new(MatterNodeData::new(
            1,
            "2026-01-01T00:00:00.000Z".into(),
        )));
        context
    }

    #[test]
    fn only_the_signalling_commands_are_accepted() {
        let context = context_with_node();
        let args = Args::new(json!({
            "node_id": 1,
            "endpoint_id": 1,
            "command_name": "EndSession",
            "payload": {},
        }));
        let error = block_on(send_provider_command(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(error.details.contains("Unknown WebRTC provider command"));
    }

    /// The payload is resolved before anything is sent, so a field the cluster
    /// does not have is an argument error rather than a failed invoke.
    #[test]
    fn an_unknown_payload_field_is_rejected_by_name() {
        let context = context_with_node();
        let args = Args::new(json!({
            "node_id": 1,
            "endpoint_id": 1,
            "command_name": "ProvideOffer",
            "payload": { "sessionDescription": "v=0" },
        }));
        let error = block_on(send_provider_command(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(
            error.details.contains("sessionDescription"),
            "{}",
            error.details
        );
    }

    /// A well-formed request gets as far as the radio, which this test does
    /// not have.
    #[test]
    fn a_well_formed_offer_reaches_the_device() {
        let context = context_with_node();
        let args = Args::new(json!({
            "node_id": 1,
            "endpoint_id": 1,
            "command_name": "SolicitOffer",
            "payload": { "streamUsage": 1, "originatingEndpointID": 1 },
        }));
        let error = block_on(send_provider_command(&args, call(&context))).unwrap_err();
        // The SDK error from the absent actor, not an argument error.
        assert_eq!(error.code.as_i64(), 7, "{}", error.details);
    }

    #[test]
    fn the_command_and_its_endpoint_are_required() {
        let context = context_with_node();
        let args = Args::new(json!({ "node_id": 1, "command_name": "ProvideOffer" }));
        assert_eq!(
            block_on(send_provider_command(&args, call(&context)))
                .unwrap_err()
                .code
                .as_i64(),
            8
        );
    }
}
