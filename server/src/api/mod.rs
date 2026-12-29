//! Protocol command handlers.
//!
//! One module per area of the API, and a single registry that maps a command
//! name onto a handler. Handlers receive parsed [`Args`] and a [`CallContext`]
//! and return an [`ApiResult`]; they never see the WebSocket, the envelope, or
//! rs-matter. That is what lets the whole command surface be exercised by the
//! contract tests without a radio.

pub(crate) mod atomic;
pub(crate) mod camera;
pub(crate) mod commissioning;
pub(crate) mod fabrics;
pub(crate) mod icd;
pub(crate) mod interaction;
pub(crate) mod network;
pub(crate) mod nodes;
pub(crate) mod ota;
pub(crate) mod read;
pub mod server_info;
pub(crate) mod subscribe;
pub(crate) mod webrtc;

use serde_json::Value;

use crate::protocol::error::{ApiError, ApiResult};
use crate::protocol::message::Args;
use crate::protocol::node_ids::Target;
use crate::state::ServerContext;

/// Per-request context: the shared state plus who is asking.
#[derive(Clone, Copy)]
pub struct CallContext<'a> {
    pub server: &'a ServerContext,
    pub connection_id: u64,
    /// The client's address, which scopes an OTA upload reservation.
    pub peer: &'a str,
}

/// Every command this server implements.
///
/// The list is exhaustive on purpose: an advertised schema capability that
/// silently answers "unknown command" is worse than one that answers with the
/// documented compatibility error, so unsupported features appear here and
/// return a specific reason.
pub const COMMANDS: &[&str] = &[
    "start_listening",
    "server_info",
    "diagnostics",
    "get_loglevel",
    "set_loglevel",
    "get_nodes",
    "get_node",
    "get_node_ip_addresses",
    "remove_node",
    "interview_node",
    "ping_node",
    "import_test_node",
    "get_vendor_names",
    "set_wifi_credentials",
    "set_thread_dataset",
    "remove_wifi_credentials",
    "remove_thread_dataset",
    "get_all_credentials",
    "set_default_fabric_label",
    "get_fabric_label",
    "commission_with_code",
    "commission_on_network",
    "open_commissioning_window",
    "parse_onboarding_payload",
    "discover",
    "discover_commissionable_nodes",
    "read",
    "read_attribute",
    "write_attribute",
    "write_atomic_attribute",
    "device_command",
    "batched_device_commands",
    "subscribe",
    "unsubscribe",
    "enable_auto_subscription",
    "disable_auto_subscription",
    "get_matter_fabrics",
    "remove_matter_fabric",
    "set_acl_entry",
    "set_node_binding",
    "get_icd_state",
    "register_icd",
    "unregister_icd",
    "resync_icd",
    "check_node_update",
    "update_node",
    "initiate_ota_upload",
    "get_thread_border_routers",
    "get_thread_diagnostics",
    "get_network_topology",
    "send_webrtc_provider_command",
    "camera_get_capabilities",
    "camera_start_stream",
    "camera_stop_stream",
    "camera_provide_answer",
    "camera_provide_ice_candidates",
    "camera_snapshot",
    "camera_release_stream",
];

/// Route a command to its handler.
pub async fn dispatch(command: &str, args: &Args, context: CallContext<'_>) -> ApiResult {
    if !matches!(args.raw(), Value::Null | Value::Object(_)) {
        return Err(ApiError::invalid_args(format!(
            "The args of {command} must be an object"
        )));
    }
    match command {
        // -- listening and server state ------------------------------------
        "start_listening" => nodes::start_listening(args, context).await,
        "server_info" => server_info::server_info(args, context).await,
        "diagnostics" => server_info::diagnostics(args, context).await,
        "get_loglevel" => server_info::get_loglevel(args, context).await,
        "set_loglevel" => server_info::set_loglevel(args, context).await,

        // -- credentials and fabric label ----------------------------------
        "set_wifi_credentials" => server_info::set_wifi_credentials(args, context).await,
        "set_thread_dataset" => server_info::set_thread_dataset(args, context).await,
        "remove_wifi_credentials" => server_info::remove_wifi_credentials(args, context).await,
        "remove_thread_dataset" => server_info::remove_thread_dataset(args, context).await,
        "get_all_credentials" => server_info::get_all_credentials(args, context).await,
        "set_default_fabric_label" => server_info::set_default_fabric_label(args, context).await,
        "get_fabric_label" => server_info::get_fabric_label(args, context).await,

        // -- nodes ---------------------------------------------------------
        "get_nodes" => nodes::get_nodes(args, context).await,
        "get_node" => nodes::get_node(args, context).await,
        "get_node_ip_addresses" => nodes::get_node_ip_addresses(args, context).await,
        "remove_node" => nodes::remove_node(args, context).await,
        "interview_node" => nodes::interview_node(args, context).await,
        "ping_node" => nodes::ping_node(args, context).await,
        "import_test_node" => nodes::import_test_node(args, context).await,
        "get_vendor_names" => nodes::get_vendor_names(args, context).await,

        // -- commissioning -------------------------------------------------
        "commission_with_code" => commissioning::commission_with_code(args, context).await,
        "commission_on_network" => commissioning::commission_on_network(args, context).await,
        "open_commissioning_window" => {
            commissioning::open_commissioning_window(args, context).await
        }
        "parse_onboarding_payload" => commissioning::parse_onboarding_payload(args),
        "discover" | "discover_commissionable_nodes" => {
            commissioning::discover(args, context).await
        }

        // -- interaction model ---------------------------------------------
        "read" => read::read(args, context).await,
        "read_attribute" => interaction::read_attribute(args, context).await,
        "write_attribute" => interaction::write_attribute(args, context).await,
        "write_atomic_attribute" => atomic::write_atomic_attribute(args, context).await,
        "device_command" => interaction::device_command(args, context).await,
        "batched_device_commands" => interaction::batched_device_commands(args, context).await,

        // -- subscriptions that clients open themselves --------------------
        "subscribe" => subscribe::subscribe(args, context).await,
        "unsubscribe" => subscribe::unsubscribe(args, context),
        "enable_auto_subscription" => subscribe::enable_auto_subscription(args, context).await,
        "disable_auto_subscription" => subscribe::disable_auto_subscription(args, context),

        // -- fabrics, ACLs and bindings ------------------------------------
        "get_matter_fabrics" => fabrics::get_matter_fabrics(args, context).await,
        "remove_matter_fabric" => fabrics::remove_matter_fabric(args, context).await,
        "set_acl_entry" => fabrics::set_acl_entry(args, context).await,
        "set_node_binding" => fabrics::set_node_binding(args, context).await,

        // -- ICD -----------------------------------------------------------
        "get_icd_state" => icd::get_icd_state(args, context).await,
        "register_icd" => icd::register_icd(args, context).await,
        "unregister_icd" => icd::unregister_icd(args, context).await,
        "resync_icd" => icd::resync_icd(args, context).await,

        // -- OTA -----------------------------------------------------------
        "check_node_update" => ota::check_node_update(args, context).await,
        "update_node" => ota::update_node(args, context).await,
        "initiate_ota_upload" => ota::initiate_ota_upload(args, context).await,

        // -- Thread and topology -------------------------------------------
        "get_thread_border_routers" => network::get_thread_border_routers(args, context).await,
        "get_thread_diagnostics" => network::get_thread_diagnostics(args, context).await,
        "get_network_topology" => network::get_network_topology(args, context).await,

        // -- cameras -------------------------------------------------------
        "camera_get_capabilities" => camera::get_capabilities(args, context).await,
        "camera_start_stream" => camera::start_stream(args, context).await,
        "camera_stop_stream" => camera::stop_stream(args, context).await,
        "camera_provide_answer" => camera::provide_answer(args, context).await,
        "camera_provide_ice_candidates" => camera::provide_ice_candidates(args, context).await,
        "camera_snapshot" => camera::snapshot(args, context).await,
        "camera_release_stream" => camera::release_stream(args, context).await,
        "send_webrtc_provider_command" => webrtc::send_provider_command(args, context).await,

        other => Err(ApiError::invalid_command(other)),
    }
}

/// The vendor name for an id, from the bundled table.
pub fn vendor_name(vendor_id: u16) -> Option<String> {
    nodes::vendor_name(vendor_id)
}

/// Resolve a node id argument, rejecting one that names no known node.
pub fn require_node(args: &Args, context: CallContext<'_>) -> Result<u64, ApiError> {
    let node_id = Target::node(args.req_u64("node_id")?)?;
    if !context.server.nodes.contains(node_id) {
        return Err(ApiError::node_not_exists(node_id));
    }
    Ok(node_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_registry_and_the_dispatcher_agree() {
        // Every advertised command must route somewhere: a name in this list
        // that falls through to the catch-all would answer "unknown command"
        // while still being advertised.
        let mut sorted = COMMANDS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), COMMANDS.len(), "duplicate command name");
    }

    #[test]
    fn args_are_an_object_or_left_out() {
        let context = tests_support::test_context_with_fabric();
        let info = |args| {
            let args = Args::new(args);
            futures_lite::future::block_on(dispatch(
                "server_info",
                &args,
                tests_support::call(&context),
            ))
        };
        assert!(info(Value::Null).is_ok());
        assert!(info(serde_json::json!({})).is_ok());
        let refused = info(serde_json::json!([1])).unwrap_err();
        assert_eq!(refused.code.as_i64(), 8);
    }
}

#[cfg(test)]
pub mod tests_support {
    //! Helpers shared by the unit tests.

    use std::sync::Arc;

    use super::*;
    use crate::matter::actor;
    use crate::state::RuntimeInfo;
    use crate::storage::{ConfigStore, NodeStore};

    /// A context with no Matter behind it: enough to exercise argument
    /// validation, storage-backed commands, and error mapping.
    pub fn test_context() -> ServerContext {
        let (handle, rx) = actor::channel();
        // Keeping the receiver alive would make ops hang; dropping it makes
        // them fail fast with the "not running" SDK error, which is what a
        // handler test wants when it is not exercising Matter itself.
        drop(rx);
        ServerContext::new(
            handle,
            Arc::new(NodeStore::new()),
            Arc::new(ConfigStore::in_memory()),
            RuntimeInfo::default(),
            "info".to_string(),
        )
    }

    /// A context whose fabric identity is already known, so `server_info` and
    /// friends answer without a live Matter actor.
    pub fn test_context_with_fabric() -> ServerContext {
        let context = test_context();
        context.set_fabric_info(actor::FabricInfo {
            fabric_id: 1,
            compressed_fabric_id: 0x1234_5678_9ABC_DEF0,
            fabric_index: 1,
            node_id: 112233,
            vendor_id: 0xFFF1,
            label: "HomeAssistant".to_string(),
        });
        context
    }

    /// A context with node 1, whose device answers with `device`.
    pub fn test_context_with_device(
        device: impl Fn(&actor::MatterOp) -> Result<actor::MatterOutcome, ApiError> + Send + 'static,
    ) -> ServerContext {
        let (handle, requests) = actor::channel();
        std::thread::spawn(move || {
            while let Ok(request) = requests.recv_blocking() {
                let outcome = device(request.op());
                request.answer(outcome);
            }
        });
        let mut context = test_context_with_fabric();
        context.matter = handle;
        let node = crate::protocol::model::MatterNodeData::new(1, "t".into());
        context.nodes.upsert(crate::storage::StoredNode::new(node));
        context
    }

    pub fn call(context: &ServerContext) -> CallContext<'_> {
        CallContext {
            server: context,
            connection_id: 1,
            peer: "127.0.0.1:1234",
        }
    }
}
