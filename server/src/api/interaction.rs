//! Attribute reads and writes, and command invocation.

use std::collections::BTreeSet;
use std::time::Instant;

use serde_json::{json, Value};

use crate::camera::sessions::{End, SessionId};
use crate::camera::state::WEBRTC_PROVIDER;
use crate::matter::clusters;
use crate::matter::interaction::{BatchedAnswer, BatchedCommand, WriteRequest};
use crate::matter::tlv_json::{self, TlvNode};
use crate::monitor::look_if_unreachable;
use crate::protocol::error::{ApiError, ApiResult, DeviceStatus};
use crate::protocol::message::Args;
use crate::protocol::model::{AttributesData, TEST_NODE_START};
use crate::protocol::node_ids::Target;
use crate::protocol::paths::{format_path, parse_path_arg, parse_write_path};
use crate::updates;

use super::{require_node, CallContext};

pub async fn read_attribute(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    let paths = parse_path_arg(args)?;
    let fabric_filtered = args.bool_or("fabric_filtered", false)?;

    let attributes = context
        .server
        .matter
        .read_attributes(
            node_id,
            paths.iter().map(|path| path.to_attr_path()).collect(),
            fabric_filtered,
        )
        .await?;

    // A read is also the freshest view of these attributes, so the cached node
    // is updated and any change is announced. Clients rely on that to stay in
    // sync without polling.
    updates::accessed(context.server, node_id, attributes.clone());

    Ok(serde_json::to_value(attributes).unwrap_or(Value::Null))
}

/// matter.js gives a device this long when the client does not say.
const DEFAULT_TIMED_TIMEOUT_MS: u16 = 10_000;

/// The answer to a write that would get into an open atomic write.
pub const BUSY: u16 = 0x9C;

/// What a client gets for a write: one entry per endpoint.
///
/// The response uses capitalised `Path`/`Status` keys. That differs from the
/// snake_case shape `set_acl_entry` and `set_node_binding` return, but it is
/// what the reference sends and what clients parse.
pub fn write_results(answers: &[(u16, DeviceStatus)], cluster: u32, attribute: u32) -> Value {
    let entry = |(endpoint, answer): &(u16, DeviceStatus)| {
        let mut entry = json!({
            "Path": {
                "EndpointId": endpoint,
                "ClusterId": cluster,
                "AttributeId": attribute,
            },
            "Status": answer.status,
        });
        if let Some(cluster_status) = answer.cluster_status {
            entry["ClusterStatus"] = cluster_status.into();
        }
        entry
    };
    answers.iter().map(entry).collect()
}

/// Write one attribute, on one endpoint or on every one that has it.
pub async fn write_attribute(args: &Args, context: CallContext<'_>) -> ApiResult {
    let target = Target::of(args.req_u64("node_id")?)?;
    let (endpoint, cluster, attribute) = parse_write_path(args)?;
    let value = args
        .value("value")
        .ok_or_else(|| ApiError::invalid_args("Missing value"))?;
    if let Target::Group(group) = target {
        if endpoint.is_some() {
            return Err(ApiError::invalid_args(
                "A write to a group takes a wildcard endpoint: each member decides on its own",
            ));
        }
        refuse_for_group(args, &["timed_request_timeout_ms"])?;
        tlv_json::attribute_value_from_json(cluster, attribute, &value)?;
        return Err(no_group_key(group));
    }
    let node_id = require_node(args, context)?;
    let must_be_timed =
        clusters::cluster(cluster).is_some_and(|cluster| cluster.writes_timed(attribute));
    let timed_timeout_ms = timed_timeout(args, must_be_timed)?;

    let encoded = tlv_json::attribute_value_from_json(cluster, attribute, &value)?;
    if super::atomic::is_atomic(cluster, attribute)
        && context
            .server
            .atomic_writes
            .is_open(node_id, endpoint, cluster)
    {
        let busy = DeviceStatus {
            status: BUSY,
            cluster_status: None,
        };
        let endpoints = match endpoint {
            Some(endpoint) => vec![endpoint],
            None => endpoints_with(context, node_id, cluster),
        };
        let answers: Vec<_> = endpoints.into_iter().map(|on| (on, busy)).collect();
        return Ok(write_results(&answers, cluster, attribute));
    }
    let request = WriteRequest {
        endpoint,
        cluster,
        attribute,
        value: encoded,
        data_version: None,
        timed_timeout_ms,
    };
    let answers = context
        .server
        .matter
        .write_attribute(node_id, request)
        .await
        .inspect_err(|error| look_if_unreachable(context.server, node_id, error))?;

    // What a wildcard has changed is known from the next report.
    if let (Some(endpoint), [(_, status)]) = (endpoint, answers.as_slice()) {
        if status.is_success() {
            let path = format_path(endpoint, cluster, attribute);
            updates::accessed(
                context.server,
                node_id,
                AttributesData::from([(path, value)]),
            );
        }
    }
    Ok(write_results(&answers, cluster, attribute))
}

/// The endpoints of a node that have a cluster.
fn endpoints_with(context: CallContext<'_>, node_id: u64, cluster: u32) -> Vec<u16> {
    let Some(node) = context.server.nodes.get(node_id) else {
        return Vec::new();
    };
    let has = |endpoint: &u16| {
        let prefix = format!("{endpoint}/{cluster}/");
        node.attributes.keys().any(|path| path.starts_with(&prefix))
    };
    node.endpoints().into_iter().filter(has).collect()
}

/// A command as it goes to a device.
struct ResolvedCommand {
    cluster: u32,
    id: u32,
    payload: TlvNode,
    must_be_timed: bool,
    response_kind: clusters::FieldKind,
}

/// Resolve a command and its payload against the cluster metadata, so that the
/// fields are addressed by name exactly as the reference accepts them.
fn resolve(
    cluster: u32,
    name: Option<&str>,
    numeric_id: Option<u32>,
    payload: &Value,
) -> Result<ResolvedCommand, ApiError> {
    let meta = clusters::cluster(cluster).and_then(|cluster| {
        name.and_then(|name| cluster.command(name))
            .or_else(|| numeric_id.and_then(|id| cluster.command_by_id(id)))
    });
    let command = match meta {
        Some(command) => ResolvedCommand {
            cluster,
            id: command.id,
            payload: tlv_json::command_payload_from_json(command, payload)?,
            must_be_timed: command.timed,
            response_kind: command.response.clone(),
        },
        None => {
            // No metadata: the caller must address the command numerically,
            // either through `command_id` or a numeric `command_name`.
            let id = numeric_id
                .or_else(|| name.and_then(|name| name.parse::<u32>().ok()))
                .ok_or_else(|| {
                    ApiError::invalid_args(match name {
                        Some(name) => format!("Unknown command '{}' for cluster {}", name, cluster),
                        None => "Missing command_name".to_string(),
                    })
                })?;
            ResolvedCommand {
                cluster,
                id,
                payload: tlv_json::from_json(payload, &clusters::FieldKind::Other)?,
                must_be_timed: false,
                response_kind: clusters::FieldKind::Other,
            }
        }
    };
    match command.payload {
        // A payload that is not a struct is not addressable by the Interaction
        // Model; commands always carry a (possibly empty) struct.
        TlvNode::Struct(_) => Ok(command),
        _ => Err(ApiError::invalid_args("payload must be an object")),
    }
}

/// Invoke a cluster command.
///
/// A cluster this build has no metadata for is still reachable by passing a
/// numeric command id and numeric payload keys.
pub async fn device_command(args: &Args, context: CallContext<'_>) -> ApiResult {
    let target = Target::of(args.req_u64("node_id")?)?;
    if let Target::Node(_) = target {
        require_node(args, context)?;
    }
    let endpoint = args.u16("endpoint_id")?.or(args.u16("endpoint")?);
    let cluster = |args: &Args| {
        args.u32("cluster_id")?
            .or(args.u32("cluster")?)
            .ok_or_else(|| ApiError::invalid_args("Missing cluster_id"))
    };
    let payload = args.value("payload").unwrap_or(Value::Null);
    let name = args.str("command_name")?.or(args.str("command")?);
    let numeric_id = args.u32("command_id")?;

    let node_id = match target {
        Target::Node(node_id) => node_id,
        Target::Group(group) => {
            if endpoint.is_some() {
                return Err(ApiError::invalid_args(
                    "A command to a group takes no endpoint_id: each member decides on its own",
                ));
            }
            refuse_for_group(args, &["timed_request_timeout_ms", INTERACTION_TIMEOUT])?;
            if resolve(cluster(args)?, name, numeric_id, &payload)?.must_be_timed {
                return Err(ApiError::invalid_args(
                    "This command needs a timed request, which a group cannot be sent",
                ));
            }
            return Err(no_group_key(group));
        }
    };
    let endpoint = endpoint.ok_or_else(|| ApiError::invalid_args("Missing endpoint_id"))?;
    let command = resolve(cluster(args)?, name, numeric_id, &payload)?;
    let timed_timeout_ms = timed_timeout(args, command.must_be_timed)?;
    check_interaction_timeout(args)?;

    let ends = ended_session(&command);
    let invoke = context.server.matter.invoke_and_time(
        node_id,
        endpoint,
        command.cluster,
        command.id,
        command.payload,
        timed_timeout_ms,
        command.response_kind,
    );
    let answer = match ends {
        Some(id) => {
            let place = (node_id, endpoint);
            let end = End::By(context.connection_id);
            let sessions = &context.server.cameras.sessions;
            sessions.end(SessionId { place, id }, end, invoke).await
        }
        None => invoke.await,
    };
    let (response, sent) =
        answer.inspect_err(|error| look_if_unreachable(context.server, node_id, error))?;
    confirm_later(context, node_id, endpoint, sent);
    Ok(response)
}

/// Look at what a command has changed, unless the device reports it first.
fn confirm_later(context: CallContext<'_>, node_id: u64, endpoint: u16, sent: Instant) {
    if !context.server.auto_subscribes(node_id) {
        return;
    }
    let after = if context.server.subscriptions.holds(node_id) {
        crate::confirm::REPORT_WITHIN
    } else {
        std::time::Duration::ZERO
    };
    context
        .server
        .confirmations
        .request(node_id, endpoint, sent, after);
}

/// The session that a command ends, if it is the camera's `EndSession`.
fn ended_session(command: &ResolvedCommand) -> Option<u16> {
    const END_SESSION: u32 = 6;
    let TlvNode::Struct(fields) = &command.payload else {
        return None;
    };
    if (command.cluster, command.id) != (WEBRTC_PROVIDER, END_SESSION) {
        return None;
    }
    match fields.iter().find(|(tag, _)| *tag == 0) {
        Some((_, TlvNode::U64(id))) => u16::try_from(*id).ok(),
        _ => None,
    }
}

/// Invoke several commands on one node in a single request.
pub async fn batched_device_commands(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    let stated = args.req_array("commands")?;
    if stated.is_empty() {
        return Err(ApiError::invalid_args("commands must not be empty"));
    }
    let mut must_be_timed = false;
    let mut commands = Vec::with_capacity(stated.len());
    for (index, entry) in stated.iter().enumerate() {
        let command = batched_command(entry, context, node_id).map_err(|error| {
            ApiError::invalid_args(format!("Command {index}: {}", error.details))
        })?;
        must_be_timed |= command.1;
        commands.push(command.0);
    }
    let timed_timeout_ms = timed_timeout(args, must_be_timed)?;
    check_interaction_timeout(args)?;
    if node_id >= TEST_NODE_START {
        return Ok(commands.iter().map(|_| json!({ "status": 0 })).collect());
    }
    // Basic Information's MaxPathsPerInvoke.
    let limit = context.server.nodes.attribute(node_id, "0/40/22");
    let limit = limit.and_then(|limit| limit.as_u64()).unwrap_or(1);
    if commands.len() as u64 > limit {
        return Err(ApiError::invalid_args(format!(
            "The node takes {limit} command(s) in one request, not {}",
            commands.len()
        )));
    }

    let endpoints: BTreeSet<u16> = commands.iter().map(|command| command.endpoint).collect();
    let sent = Instant::now();
    let answers = context
        .server
        .matter
        .invoke_batch(node_id, commands, timed_timeout_ms)
        .await
        .inspect_err(|error| look_if_unreachable(context.server, node_id, error))?;
    for endpoint in endpoints {
        confirm_later(context, node_id, endpoint, sent);
    }
    const NO_COMMAND_RESPONSE: u16 = 0xCC;
    let entry = |answer: Option<BatchedAnswer>| match answer {
        Some((status, response)) => {
            let mut entry = status.to_json();
            if let Some(response) = response {
                entry["response"] = response;
            }
            entry
        }
        None => json!({ "status": NO_COMMAND_RESPONSE }),
    };
    Ok(answers.into_iter().map(entry).collect())
}

/// One command of a batch, and whether it must be timed.
fn batched_command(
    entry: &Value,
    context: CallContext<'_>,
    node_id: u64,
) -> Result<(BatchedCommand, bool), ApiError> {
    if !entry.is_object() {
        return Err(ApiError::invalid_args("it must be an object"));
    }
    let entry = Args::new(entry.clone());
    let endpoint = entry.req_u16("endpoint_id")?;
    let cluster = entry.req_u32("cluster_id")?;
    let name = entry.req_str("command_name")?;
    if cluster == WEBRTC_PROVIDER {
        return Err(ApiError::invalid_args(
            "send a WebRTC Transport Provider command with device_command",
        ));
    }
    let payload = entry.value("payload").unwrap_or(Value::Null);
    let command = resolve(cluster, Some(name), None, &payload)?;
    // What the endpoint does not list in AcceptedCommandList would fail there.
    let accepted = context
        .server
        .nodes
        .attribute(node_id, &format!("{endpoint}/{cluster}/65529"));
    if let Some(Value::Array(accepted)) = accepted {
        if !accepted.contains(&command.id.into()) {
            return Err(ApiError::invalid_args(format!(
                "endpoint {endpoint} does not have the command '{name}'"
            )));
        }
    }
    let batched = BatchedCommand {
        endpoint,
        cluster,
        command: command.id,
        payload: command.payload,
        response_kind: command.response_kind,
    };
    Ok((batched, command.must_be_timed))
}

/// Nothing a group is sent gets an answer to wait for.
fn refuse_for_group(args: &Args, names: &[&str]) -> Result<(), ApiError> {
    match names.iter().find(|name| args.get(name).is_some()) {
        Some(name) => Err(ApiError::invalid_args(format!(
            "{name} cannot be given for a group, which does not answer"
        ))),
        None => Ok(()),
    }
}

/// No command gives this controller a group key, and a message to a group is
/// encrypted with one. The reference has none either.
fn no_group_key(group: u16) -> ApiError {
    ApiError::unknown(format!("There is no key for group {group} on this fabric"))
}

const INTERACTION_TIMEOUT: &str = "interaction_timeout_ms";

/// rs-matter has a fixed limit for an answer, so the time is only checked.
fn check_interaction_timeout(args: &Args) -> Result<(), ApiError> {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    match args.u64(INTERACTION_TIMEOUT)? {
        Some(timeout) if timeout > MAX_SAFE_INTEGER => Err(ApiError::invalid_args(format!(
            "{INTERACTION_TIMEOUT} must be at most {MAX_SAFE_INTEGER}"
        ))),
        _ => Ok(()),
    }
}

/// How long the device waits for a timed request, if it is one.
pub fn timed_timeout(args: &Args, must_be_timed: bool) -> Result<Option<u16>, ApiError> {
    Ok(args
        .u16("timed_request_timeout_ms")?
        .filter(|timeout| *timeout != 0)
        .or(must_be_timed.then_some(DEFAULT_TIMED_TIMEOUT_MS)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context};
    use crate::protocol::model::MatterNodeData;
    use crate::storage::nodes::Coverage;
    use crate::storage::StoredNode;
    use futures_lite::future::block_on;

    /// A lamp switched off at the wall: the command is the first to notice, and
    /// the monitor need not wait for the subscription to run out.
    #[test]
    fn a_command_nobody_answers_has_the_node_looked_at() {
        use futures_lite::future::{or, zip};
        let looked_at = |error: ApiError, attributes: AttributesData| {
            let (matter, requests) = crate::matter::actor::channel();
            let mut context = context_with_node();
            let known = context
                .nodes
                .merge_attributes(1, attributes, Coverage::Complete);
            assert!(known.is_some());
            context.matter = matter;
            let minute = std::time::Duration::from_secs(60);
            context.subscriptions.established(1, 7, minute);
            let args = json!({"node_id": 1, "endpoint_id": 1, "cluster_id": 6,
                "command_name": "On", "payload": {}});
            let args = Args::new(args);
            let device = async { requests.recv().await.unwrap().answer(Err(error)) };
            let (answer, ()) = block_on(zip(device_command(&args, call(&context)), device));
            assert!(answer.is_err());
            let woken = block_on(or(async { Some(context.next_due().await) }, async {
                async_io::Timer::after(std::time::Duration::from_millis(20)).await;
                None
            }));
            assert_eq!(context.subscriptions.is_live(1), woken.is_none());
            woken
        };
        let lamp = AttributesData::new;
        let lost = || ApiError::node_not_resolving(1);
        assert_eq!(looked_at(lost(), lamp()), Some(1));
        // It answered, so it is there.
        assert_eq!(looked_at(ApiError::sdk("the device refused"), lamp()), None);
        // It has ICD Management, so it may be asleep.
        let sleepy = AttributesData::from([("0/70/0".into(), json!(3600))]);
        assert_eq!(looked_at(lost(), sleepy), None);
    }

    fn context_with_node() -> crate::state::ServerContext {
        let context = test_context();
        context.nodes.upsert(StoredNode::new(MatterNodeData::new(
            1,
            "2026-01-01T00:00:00.000Z".into(),
        )));
        context
    }

    #[test]
    fn reads_require_a_known_node_and_a_path() {
        let context = context_with_node();
        let args = Args::new(json!({ "node_id": 2, "attribute_path": "1/6/0" }));
        assert_eq!(
            block_on(read_attribute(&args, call(&context)))
                .unwrap_err()
                .code
                .as_i64(),
            5
        );

        let args = Args::new(json!({ "node_id": 1 }));
        let error = block_on(read_attribute(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(error.details.contains("Missing attribute_path"));
    }

    #[test]
    fn writes_reject_wildcards_before_reaching_matter() {
        let context = context_with_node();
        let args = Args::new(json!({
            "node_id": 1,
            "attribute_path": "1/6/*",
            "value": true
        }));
        let error = block_on(write_attribute(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(error.details.contains("only for the endpoint"));
    }

    #[test]
    fn a_refused_write_reports_the_status_of_the_device() {
        use crate::matter::actor::MatterOutcome;
        let written = |status, cluster_status| {
            let (matter, requests) = crate::matter::actor::channel();
            let mut context = context_with_node();
            context.matter = matter;
            let args = json!({ "node_id": 1, "attribute_path": "1/6/16385", "value": 5 });
            let args = Args::new(args);
            let answer = DeviceStatus {
                status,
                cluster_status,
            };
            let answer = MatterOutcome::WriteStatus(vec![(1, answer)]);
            let device = async { requests.recv().await.unwrap().answer(Ok(answer)) };
            let client = write_attribute(&args, call(&context));
            let (result, ()) = block_on(futures_lite::future::zip(client, device));
            (result.unwrap(), context.nodes.attribute(1, "1/6/16385"))
        };
        let path = json!({ "EndpointId": 1, "ClusterId": 6, "AttributeId": 16385 });
        assert_eq!(
            written(1, Some(2)),
            (
                json!([{ "Path": path, "Status": 1, "ClusterStatus": 2 }]),
                None
            )
        );
        assert_eq!(
            written(0x87, None),
            (json!([{ "Path": path, "Status": 0x87 }]), None)
        );
        assert_eq!(
            written(0, None),
            (json!([{ "Path": path, "Status": 0 }]), Some(json!(5)))
        );
    }

    #[test]
    fn writes_require_a_value() {
        let context = context_with_node();
        let args = Args::new(json!({ "node_id": 1, "attribute_path": "1/6/16385" }));
        let error = block_on(write_attribute(&args, call(&context))).unwrap_err();
        assert!(error.details.contains("Missing value"));
    }

    #[test]
    fn an_unknown_command_name_is_rejected_with_the_cluster_named() {
        let context = context_with_node();
        let args = Args::new(json!({
            "node_id": 1,
            "endpoint_id": 1,
            "cluster_id": 6,
            "command_name": "explode",
            "payload": {}
        }));
        let error = block_on(device_command(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(error.details.contains("Unknown command 'explode'"));
    }

    #[test]
    fn an_unknown_payload_field_is_rejected_rather_than_dropped() {
        let context = context_with_node();
        let args = Args::new(json!({
            "node_id": 1,
            "endpoint_id": 1,
            "cluster_id": 8,
            "command_name": "moveToLevelWithOnOff",
            "payload": { "brightness": 128 }
        }));
        let error = block_on(device_command(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(error.details.contains("Unknown field 'brightness'"));
    }

    #[test]
    fn commands_need_an_endpoint_and_a_cluster() {
        let context = context_with_node();
        let args = Args::new(json!({ "node_id": 1, "cluster_id": 6, "command_name": "on" }));
        assert!(block_on(device_command(&args, call(&context)))
            .unwrap_err()
            .details
            .contains("Missing endpoint_id"));
    }

    #[test]
    fn observed_attributes_are_cached_and_announced_exactly_once() {
        let context = context_with_node();
        context.nodes.set_attribute(1, "1/6/0", json!(false));
        let events = context.events.subscribe();

        let mut attributes = AttributesData::new();
        attributes.insert("1/6/0".into(), json!(true));
        assert!(updates::accessed(&context, 1, attributes.clone()));

        let event = events.try_recv().unwrap();
        assert_eq!(event.payload["data"], json!([1, "1/6/0", true]));
        // The value is cached, so re-observing it announces nothing.
        assert_eq!(
            context.nodes.get(1).unwrap().attributes["1/6/0"],
            json!(true)
        );
        assert!(!updates::accessed(&context, 1, attributes.clone()));
        assert!(events.try_recv().is_err());

        // A real change is announced again.
        attributes.insert("1/6/0".into(), json!(false));
        assert!(updates::accessed(&context, 1, attributes.clone()));
        assert_eq!(
            events.try_recv().unwrap().payload["data"],
            json!([1, "1/6/0", false])
        );
    }

    /// A device refuses the untimed form with `NEEDS_TIMED_INTERACTION`.
    #[test]
    fn what_must_be_timed_is_timed_without_a_timeout_from_the_client() {
        use crate::matter::actor::MatterOp;
        let timeout = |write: bool, mut args: Value, timeout: Option<u16>| {
            let (matter, requests) = crate::matter::actor::channel();
            let mut context = context_with_node();
            context.matter = matter;
            args["node_id"] = json!(1);
            args["timed_request_timeout_ms"] = json!(timeout);
            let args = Args::new(args);
            let client = async {
                let answer = if write {
                    write_attribute(&args, call(&context)).await
                } else {
                    device_command(&args, call(&context)).await
                };
                assert!(answer.is_err());
            };
            let device = async {
                let request = requests.recv().await.unwrap();
                let timed_timeout_ms = match request.op() {
                    MatterOp::Invoke {
                        timed_timeout_ms, ..
                    } => *timed_timeout_ms,
                    MatterOp::WriteAttribute { request, .. } => request.timed_timeout_ms,
                    _ => panic!("neither a command nor a write"),
                };
                request.answer(Err(ApiError::sdk("refused")));
                timed_timeout_ms
            };
            block_on(futures_lite::future::zip(client, device)).1
        };

        let lock = json!({ "endpoint_id": 1, "cluster_id": 257, "command_name": "LockDoor" });
        assert_eq!(timeout(false, lock.clone(), None), Some(10_000));
        assert_eq!(timeout(false, lock.clone(), Some(0)), Some(10_000));
        assert_eq!(timeout(false, lock, Some(500)), Some(500));
        let on = json!({ "endpoint_id": 1, "cluster_id": 6, "command_name": "On" });
        assert_eq!(timeout(false, on, None), None);

        // UnitTesting's TimedWriteBoolean, and its Boolean.
        for (attribute, expected) in [(48, Some(10_000)), (0, None)] {
            let path = format!("1/{}/{attribute}", 0xFFF1_FC05u32);
            let args = json!({ "attribute_path": path, "value": true });
            assert_eq!(timeout(true, args, None), expected);
        }
    }

    #[test]
    fn a_timed_request_fits_its_field_and_zero_means_untimed() {
        let timeout = |value| {
            let args = Args::new(json!({ "timed_request_timeout_ms": value }));
            timed_timeout(&args, false)
        };
        assert_eq!(timeout(json!(0)).unwrap(), None);
        assert_eq!(timeout(json!(3000)).unwrap(), Some(3000));
        for refused in [json!(65536), json!(1.5), json!(true)] {
            assert_eq!(timeout(refused).unwrap_err().code.as_i64(), 8);
        }
    }

    /// The first endpoint takes the value and the second does not.
    #[test]
    fn a_write_to_every_endpoint_has_an_answer_for_each() {
        use crate::api::tests_support::test_context_with_device;
        use crate::matter::actor::{MatterOp, MatterOutcome};
        let context = test_context_with_device(|op| {
            let MatterOp::WriteAttribute { request, .. } = op else {
                panic!("not a write");
            };
            assert_eq!(request.endpoint, None);
            let status = |status| DeviceStatus {
                status,
                cluster_status: None,
            };
            Ok(MatterOutcome::WriteStatus(vec![
                (1, status(0)),
                (2, status(0x87)),
            ]))
        });
        let args = json!({ "node_id": 1, "attribute_path": "*/6/16385", "value": 5 });
        let answer = block_on(write_attribute(&Args::new(args), call(&context))).unwrap();
        let path =
            |endpoint| json!({ "EndpointId": endpoint, "ClusterId": 6, "AttributeId": 16385 });
        assert_eq!(
            answer,
            json!([{ "Path": path(1), "Status": 0 }, { "Path": path(2), "Status": 0x87 }])
        );
        assert_eq!(context.nodes.attribute(1, "1/6/16385"), None);
    }

    #[test]
    fn a_write_that_would_get_into_an_atomic_write_is_busy() {
        let context = context_with_node();
        for path in ["1/513/80", "2/513/80", "1/6/0"] {
            context.nodes.set_attribute(1, path, json!([]));
        }
        let _open = context.atomic_writes.begin(1, 1, 513).unwrap();
        let write = |path| {
            let args = json!({ "node_id": 1, "attribute_path": path, "value": [] });
            block_on(write_attribute(&Args::new(args), call(&context)))
        };
        assert_eq!(write("1/513/80").unwrap()[0]["Status"], json!(BUSY));
        assert_eq!(write("*/513/80").unwrap().as_array().unwrap().len(), 2);
        // Another endpoint is not in it: this gets as far as the device.
        assert_eq!(write("2/513/80").unwrap_err().code.as_i64(), 7);
    }

    /// The reference has no group keys to send with either, and says the same.
    #[test]
    fn a_group_is_checked_and_then_has_no_key() {
        const GROUP: u64 = 0xFFFF_FFFF_FFFF_0102;
        let context = context_with_node();
        let code = |write: bool, args: Value| {
            let mut args = args;
            args["node_id"] = json!(GROUP);
            let args = Args::new(args);
            let answer = if write {
                block_on(write_attribute(&args, call(&context)))
            } else {
                block_on(device_command(&args, call(&context)))
            };
            answer.unwrap_err().code.as_i64()
        };
        let on = json!({ "cluster_id": 6, "command_name": "On" });
        assert_eq!(code(false, on.clone()), 0);
        for (name, value) in [("endpoint_id", 1), ("timed_request_timeout_ms", 5)] {
            let mut on = on.clone();
            on[name] = json!(value);
            assert_eq!(code(false, on), 8, "{name}");
        }
        let lock = json!({ "cluster_id": 257, "command_name": "LockDoor" });
        assert_eq!(code(false, lock), 8);
        let write = |path| json!({ "attribute_path": path, "value": 5 });
        assert_eq!(code(true, write("*/6/16385")), 0);
        assert_eq!(code(true, write("1/6/16385")), 8);
    }

    #[test]
    fn a_batch_answers_every_command_in_order() {
        use crate::api::tests_support::test_context_with_device;
        use crate::matter::actor::{MatterOp, MatterOutcome};
        let context = test_context_with_device(|op| {
            let MatterOp::InvokeBatch { commands, .. } = op else {
                panic!("not a batch");
            };
            assert_eq!(commands[1].command, 2);
            let status = |status, cluster_status| DeviceStatus {
                status,
                cluster_status,
            };
            Ok(MatterOutcome::Batch(vec![
                Some((status(0, None), Some(json!({ "id": 3 })))),
                Some((status(1, Some(3)), None)),
                None,
            ]))
        });
        context.nodes.set_attribute(1, "0/40/22", json!(3));
        context
            .nodes
            .set_attribute(1, "2/6/65529", json!([0, 1, 2]));
        let on = |endpoint, name| json!({ "endpoint_id": endpoint, "cluster_id": 6, "command_name": name });
        let batch = |commands: Value| {
            let args = Args::new(json!({ "node_id": 1, "commands": commands }));
            block_on(batched_device_commands(&args, call(&context)))
        };
        assert_eq!(
            batch(json!([on(1, "On"), on(2, "Toggle"), on(1, "Off")])).unwrap(),
            json!([{ "status": 0, "response": { "id": 3 } }, { "status": 1, "cluster_status": 3 }, { "status": 0xCC }])
        );
        let signalling =
            json!({ "endpoint_id": 1, "cluster_id": 1363, "command_name": "EndSession" });
        for refused in [
            json!([]),
            json!([1]),
            json!([{ "endpoint_id": 1, "cluster_id": 6 }]),
            json!([on(1, "Explode")]),
            json!([on(2, "OffWithEffect")]),
            json!([signalling]),
            json!([on(1, "On"), on(1, "On"), on(1, "On"), on(1, "On")]),
        ] {
            assert_eq!(batch(refused).unwrap_err().code.as_i64(), 8);
        }
    }
}
