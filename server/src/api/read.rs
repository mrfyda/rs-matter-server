//! Reads that a client words itself.

use rs_matter::im::{ClusterPath, DataVersionFilter, EventPath, GenericPath};
use serde_json::Value;

use crate::matter::read::ReadRequest;
use crate::protocol::error::{ApiError, ApiResult};
use crate::protocol::message::Args;
use crate::protocol::model::TEST_NODE_START;
use crate::protocol::paths::{parse_cluster_path, parse_exact_path, Element};
use crate::updates;

use super::{require_node, CallContext};

/// Read attributes and events in one request.
///
/// The events are for this client alone: others hear of them from the server's
/// own subscription.
pub async fn read(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_device(args, context)?;
    let request = read_request(args)?;
    let fabric_filtered = request.fabric_filtered;
    let report = context.server.matter.read(node_id, request).await?;
    note_values(context, node_id, fabric_filtered, &report.attributes);
    Ok(report.to_json())
}

/// Other clients hear of what one has read. Not without the fabric filter: the
/// values then have entries of other fabrics, which the node data leaves out.
pub fn note_values(
    context: CallContext<'_>,
    node_id: u64,
    fabric_filtered: bool,
    attributes: &crate::protocol::model::AttributesData,
) {
    if fabric_filtered {
        updates::accessed(context.server, node_id, attributes.clone());
    }
}

/// A node with a device behind it.
pub fn require_device(args: &Args, context: CallContext<'_>) -> Result<u64, ApiError> {
    let node_id = require_node(args, context)?;
    if node_id >= TEST_NODE_START {
        return Err(ApiError::invalid_args("A test node has no device to ask"));
    }
    Ok(node_id)
}

/// The arguments that `read` and `subscribe` have in common.
pub fn read_request(args: &Args) -> Result<ReadRequest, ApiError> {
    let list = |name: &str| {
        args.array(name)
            .map(|list| list.cloned().unwrap_or_default())
    };
    let mut request = ReadRequest {
        event_min: args.u64("event_min")?,
        fabric_filtered: args.bool_or("fabric_filtered", true)?,
        ..ReadRequest::default()
    };
    for path in list("attribute_paths")? {
        let path = parse_exact_path(text(&path, "attribute_paths")?, Element::Attribute)?;
        request.attributes.push(path.to_attr_path());
    }
    for entry in list("event_paths")? {
        let path = parse_exact_path(text(member(&entry, "path")?, "path")?, Element::Event)?;
        let path = GenericPath::new(path.endpoint, path.cluster, path.attribute);
        request.events.push(EventPath::from_gp(&path));
    }
    for entry in list("data_version_filters")? {
        let (endpoint, cluster) = parse_cluster_path(text(member(&entry, "path")?, "path")?)?;
        let version = member(&entry, "data_version")?
            .as_u64()
            .and_then(|version| u32::try_from(version).ok())
            .ok_or_else(|| ApiError::invalid_args("data_version must be from 0 to 4294967295"))?;
        request.data_versions.push(DataVersionFilter {
            path: ClusterPath {
                node: None,
                endpoint,
                cluster,
            },
            data_ver: version,
        });
    }
    if request.attributes.is_empty() && request.events.is_empty() {
        return Err(ApiError::invalid_args(
            "At least one attribute or event path is required",
        ));
    }
    if request.event_min.is_some() && request.events.is_empty() {
        return Err(ApiError::invalid_args("event_min needs event_paths"));
    }
    if !request.data_versions.is_empty() && request.attributes.is_empty() {
        return Err(ApiError::invalid_args(
            "data_version_filters needs attribute_paths",
        ));
    }
    Ok(request)
}

fn text<'a>(value: &'a Value, name: &str) -> Result<&'a str, ApiError> {
    value
        .as_str()
        .ok_or_else(|| ApiError::invalid_args(format!("{name} must be a string")))
}

/// A member that an entry of a list has to have.
pub fn member<'a>(entry: &'a Value, name: &str) -> Result<&'a Value, ApiError> {
    entry
        .get(name)
        .filter(|value| !value.is_null())
        .ok_or_else(|| ApiError::invalid_args(format!("Every entry needs {name}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context_with_device};
    use crate::matter::actor::{MatterOp, MatterOutcome};
    use crate::matter::read::Report;
    use crate::protocol::error::DeviceStatus;
    use futures_lite::future::block_on;
    use serde_json::json;

    #[test]
    fn a_read_answers_with_values_statuses_and_versions() {
        let context = test_context_with_device(|op| {
            let MatterOp::Read { request, .. } = op else {
                panic!("not a read");
            };
            assert_eq!(request.attributes.len(), 2);
            assert!(request.fabric_filtered);
            let declined = DeviceStatus {
                status: 134,
                cluster_status: None,
            };
            Ok(MatterOutcome::Report(Report {
                attributes: [("1/6/0".to_string(), json!(true))].into(),
                attribute_status: [("1/6/9999".to_string(), declined)].into(),
                data_versions: [("1/6".to_string(), 7)].into(),
                ..Report::default()
            }))
        });
        let args = json!({ "node_id": 1, "attribute_paths": ["1/6/0", "1/6/9999"] });
        let answer = block_on(read(&Args::new(args), call(&context))).unwrap();
        assert_eq!(
            answer,
            json!({
                "attributes": { "1/6/0": true },
                "events": [],
                "attribute_status": { "1/6/9999": { "status": 134 } },
                "data_versions": { "1/6": 7 },
            })
        );
        assert_eq!(context.nodes.attribute(1, "1/6/0"), Some(json!(true)));
    }

    #[test]
    fn a_filter_goes_with_paths_of_its_kind() {
        let request = |args| read_request(&Args::new(args));
        let whole = request(json!({
            "attribute_paths": ["1/6/0"],
            "event_paths": [{ "path": "1/59/*" }],
            "event_min": 120,
            "data_version_filters": [{ "path": "0/40", "data_version": 3141592 }],
        }))
        .unwrap();
        assert_eq!(whole.event_min, Some(120));
        assert_eq!(whole.data_versions[0].path.cluster, 40);
        for refused in [
            json!({}),
            json!({ "attribute_paths": "1/6/0" }),
            json!({ "attribute_paths": [1] }),
            json!({ "event_paths": ["1/59/1"] }),
            json!({ "attribute_paths": ["1/6/0"], "event_min": 1 }),
            json!({ "event_paths": [{ "path": "1/59/1" }], "data_version_filters": [{ "path": "1/6", "data_version": 1 }] }),
            json!({ "attribute_paths": ["1/6/0"], "data_version_filters": [{ "path": "1/6", "data_version": -1 }] }),
            json!({ "attribute_paths": ["1/6/0"], "fabric_filtered": 1 }),
        ] {
            assert_eq!(request(refused).unwrap_err().code.as_i64(), 8);
        }
    }
}
