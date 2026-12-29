//! Attribute reads and writes, and command invocation.

use serde_json::{json, Value};

use crate::matter::clusters;
use crate::matter::tlv_json::{self, TlvNode};
use crate::protocol::error::{ApiError, ApiResult};
use crate::protocol::message::Args;
use crate::protocol::model::AttributesData;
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
const DEFAULT_TIMED_TIMEOUT_MS: u64 = 10_000;

/// Write one attribute.
///
/// The response uses capitalised `Path`/`Status` keys. That differs from the
/// snake_case shape `set_acl_entry` and `set_node_binding` return, but it is
/// what the reference sends and what clients parse.
pub async fn write_attribute(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    let (endpoint, cluster, attribute) = parse_write_path(args)?;
    let value = args
        .value("value")
        .ok_or_else(|| ApiError::invalid_args("Missing value"))?;
    let must_be_timed =
        clusters::cluster(cluster).is_some_and(|cluster| cluster.writes_timed(attribute));
    let timed_timeout_ms = timed_timeout(args, must_be_timed)?;

    let encoded = tlv_json::attribute_value_from_json(cluster, attribute, &value)?;
    let answer = context
        .server
        .matter
        .write_attribute(
            node_id,
            endpoint,
            cluster,
            attribute,
            encoded,
            timed_timeout_ms,
        )
        .await
        .inspect_err(|error| look_if_unreachable(context, node_id, error))?;

    if answer.status == 0 {
        let path = format_path(endpoint, cluster, attribute);
        updates::accessed(
            context.server,
            node_id,
            AttributesData::from([(path, value)]),
        );
    }

    let mut result = json!({
        "Path": {
            "EndpointId": endpoint,
            "ClusterId": cluster,
            "AttributeId": attribute,
        },
        "Status": answer.status,
    });
    if let Some(cluster_status) = answer.cluster_status {
        result["ClusterStatus"] = cluster_status.into();
    }
    Ok(json!([result]))
}

/// Invoke a cluster command.
///
/// `command_name` is resolved against the cluster metadata, so payload fields
/// are addressed by name exactly as the reference accepts them. A cluster this
/// build has no metadata for is still reachable by passing a numeric command
/// id and numeric payload keys.
pub async fn device_command(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    let endpoint = args
        .u16("endpoint_id")?
        .or(args.u16("endpoint")?)
        .ok_or_else(|| ApiError::invalid_args("Missing endpoint_id"))?;
    let cluster = args
        .u32("cluster_id")?
        .or(args.u32("cluster")?)
        .ok_or_else(|| ApiError::invalid_args("Missing cluster_id"))?;
    let payload = args.value("payload").unwrap_or(Value::Null);

    let name = args.str("command_name")?.or(args.str("command")?);
    let numeric_id = args.u32("command_id")?;

    let meta = clusters::cluster(cluster).and_then(|cluster| {
        name.and_then(|name| cluster.command(name))
            .or_else(|| numeric_id.and_then(|id| cluster.command_by_id(id)))
    });
    let timed_timeout_ms = timed_timeout(args, meta.is_some_and(|command| command.timed))?;

    let (command_id, encoded, response_kind) = match meta {
        Some(command) => (
            command.id,
            tlv_json::command_payload_from_json(command, &payload)?,
            command.response.clone(),
        ),
        None => {
            // No metadata: the caller must address the command numerically,
            // either through `command_id` or a numeric `command_name`.
            let command_id = numeric_id
                .or_else(|| name.and_then(|name| name.parse::<u32>().ok()))
                .ok_or_else(|| {
                    ApiError::invalid_args(match name {
                        Some(name) => format!("Unknown command '{}' for cluster {}", name, cluster),
                        None => "Missing command_name".to_string(),
                    })
                })?;
            (
                command_id,
                tlv_json::from_json(&payload, &clusters::FieldKind::Other)?,
                clusters::FieldKind::Other,
            )
        }
    };

    let encoded = match encoded {
        // A payload that is not a struct is not addressable by the Interaction
        // Model; commands always carry a (possibly empty) struct.
        TlvNode::Struct(_) => encoded,
        _ => return Err(ApiError::invalid_args("payload must be an object")),
    };

    let (response, sent) = context
        .server
        .matter
        .invoke_and_time(
            node_id,
            endpoint,
            cluster,
            command_id,
            encoded,
            timed_timeout_ms,
            response_kind,
        )
        .await
        .inspect_err(|error| look_if_unreachable(context, node_id, error))?;

    let after = if context.server.subscriptions.holds(node_id) {
        crate::confirm::REPORT_WITHIN
    } else {
        std::time::Duration::ZERO
    };
    context
        .server
        .confirmations
        .request(node_id, endpoint, sent, after);
    Ok(response)
}

/// A node that did not answer a request has probably lost power, whatever its
/// subscription says. Have the monitor find out now rather than when the
/// subscription runs out. A sleepy node may only have been asleep, and would be
/// again when the monitor tries.
fn look_if_unreachable(context: CallContext<'_>, node_id: u64, error: &ApiError) {
    let node = context.server.nodes.get(node_id);
    let sleepy = node.is_some_and(|node| crate::monitor::is_sleepy(&node));
    if crate::monitor::unreachable(error) && !sleepy {
        context.server.subscriptions.forget(node_id);
        context.server.look_at(node_id);
    }
}

/// Timed interactions are requested in milliseconds and capped at what the
/// Interaction Model can carry.
fn timed_timeout(args: &Args, must_be_timed: bool) -> Result<Option<u16>, ApiError> {
    let timeout = args
        .u64("timed_request_timeout_ms")?
        .filter(|timeout| *timeout != 0)
        .or(must_be_timed.then_some(DEFAULT_TIMED_TIMEOUT_MS));
    Ok(timeout.map(|timeout| timeout.min(u16::MAX as u64) as u16))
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
        assert!(error.details.contains("wildcards"));
    }

    #[test]
    fn a_refused_write_reports_the_status_of_the_device() {
        use crate::matter::actor::MatterOutcome;
        use crate::protocol::error::DeviceStatus;
        let written = |status, cluster_status| {
            let (matter, requests) = crate::matter::actor::channel();
            let mut context = context_with_node();
            context.matter = matter;
            let args = json!({ "node_id": 1, "attribute_path": "1/6/16385", "value": 5 });
            let args = Args::new(args);
            let answer = MatterOutcome::WriteStatus(DeviceStatus {
                status,
                cluster_status,
            });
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
                let (MatterOp::Invoke {
                    timed_timeout_ms, ..
                }
                | MatterOp::WriteAttribute {
                    timed_timeout_ms, ..
                }) = *request.op()
                else {
                    panic!("neither a command nor a write");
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
    fn timed_requests_are_capped_and_zero_means_untimed() {
        assert_eq!(
            timed_timeout(&Args::new(json!({ "timed_request_timeout_ms": 0 })), false).unwrap(),
            None
        );
        assert_eq!(
            timed_timeout(
                &Args::new(json!({ "timed_request_timeout_ms": 3000 })),
                false
            )
            .unwrap(),
            Some(3000)
        );
        assert_eq!(
            timed_timeout(
                &Args::new(json!({ "timed_request_timeout_ms": 100000 })),
                false
            )
            .unwrap(),
            Some(u16::MAX)
        );
    }
}
