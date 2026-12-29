//! WebRTC signalling that a client words itself.
//!
//! One half of a negotiation goes out from here, to the camera's WebRTC Transport
//! Provider cluster. The camera's half comes to [`crate::responder::webrtc`], and to
//! the client as `webrtc_callback` events.

use serde_json::Value;

use crate::camera::provider::{ProviderCommand, ProviderRequest};
use crate::camera::start;
use crate::protocol::error::{ApiError, ApiResult};
use crate::protocol::message::Args;

use super::camera::refuse_others;
use super::read::require_device;
use super::CallContext;

pub async fn send_provider_command(args: &Args, context: CallContext<'_>) -> ApiResult {
    let keys = ["node_id", "endpoint_id", "command_name", "payload"];
    refuse_others(args, "send_webrtc_provider_command", &keys)?;
    let name = args.req_str("command_name")?;
    let command = ProviderCommand::named(name).ok_or_else(|| {
        ApiError::invalid_args(format!(
            "Unknown WebRTC provider command '{name}'; expected one of {}",
            ProviderCommand::ALL.map(ProviderCommand::name).join(", ")
        ))
    })?;
    let place = (require_device(args, context)?, args.req_u16("endpoint_id")?);
    let payload = args.value("payload").unwrap_or(Value::Null);
    let request = ProviderRequest::parse(command, &payload)?;
    start::provide(context.server, place, request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context_with_fabric};
    use crate::protocol::model::MatterNodeData;
    use crate::storage::StoredNode;
    use futures_lite::future::block_on;
    use serde_json::json;

    fn refusal(args: Value) -> ApiError {
        let context = test_context_with_fabric();
        let node = MatterNodeData::new(1, "2026-01-01T00:00:00.000Z".into());
        context.nodes.upsert(StoredNode::new(node));
        let error = block_on(send_provider_command(&Args::new(args), call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8, "{}", error.details);
        error
    }

    #[test]
    fn only_the_signalling_commands_are_accepted() {
        let error = refusal(json!({
            "node_id": 1, "endpoint_id": 1, "command_name": "EndSession", "payload": {},
        }));
        assert!(error.details.contains("Unknown WebRTC provider command"));
    }

    #[test]
    fn an_unknown_payload_field_is_rejected_by_name() {
        let error = refusal(json!({
            "node_id": 1, "endpoint_id": 1, "command_name": "ProvideOffer",
            "payload": { "sessionDescription": "v=0" },
        }));
        assert!(error.details.contains("sessionDescription"));
    }

    #[test]
    fn the_endpoint_must_be_a_camera() {
        let error = refusal(json!({
            "node_id": 1, "endpoint_id": 1, "command_name": "SolicitOffer",
            "payload": { "streamUsage": 3 },
        }));
        assert!(error.details.contains("no WebRTC Transport Provider"));
        refusal(json!({ "node_id": 1, "command_name": "SolicitOffer" }));
        refusal(json!({ "node_id": 1, "endpoint_id": 1, "sdp": "" }));
    }
}
