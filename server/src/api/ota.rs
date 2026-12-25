//! Firmware updates.
//!
//! Update *discovery* works against two sources: the local image store, where
//! an image uploaded through `POST /ota-upload/<id>` is matched to a node by
//! the vendor id, product id and software version parsed from its header, and
//! the CSA ledger, which names versions it does not hold. Distribution is
//! always from the store: `update_node` announces this server's OTA Provider
//! cluster to the node, and the device fetches the image over BDX on its own
//! schedule. A version
//! only the ledger knows about is fetched first — from the vendor's URL the
//! ledger publishes, checked against the digest it publishes beside it, and
//! stored as though it had been uploaded — so a provider is never announced
//! with nothing to send, and never sends bytes the ledger did not vouch for.

use serde_json::Value;

use crate::clients::dcl;
use crate::matter::clusters::FieldKind;
use crate::matter::tlv_json::TlvNode;
use crate::protocol::error::{ApiError, ApiResult};
use crate::protocol::message::Args;
use crate::protocol::model::MatterSoftwareVersion;
use crate::state::firmware::{parse_ota_header, StoredImage, MAX_UPLOAD_SIZE};

use crate::state::ServerContext;

use super::{require_node, CallContext};

/// The OTA Software Update Requestor cluster on a device, and the command that
/// points it at a provider.
const OTA_REQUESTOR_ENDPOINT: u16 = 0;
const OTA_REQUESTOR_CLUSTER: u32 = 0x002A;
const ANNOUNCE_OTA_PROVIDER_COMMAND: u32 = 0;
/// `AnnouncementReasonEnum::UpdateAvailable`: an update is waiting, so query
/// now rather than at the next scheduled poll.
const ANNOUNCEMENT_UPDATE_AVAILABLE: u64 = 1;

/// Report an available firmware update for a node.
///
/// Locally uploaded images are preferred over the ledger, matching the
/// reference: an operator who uploaded an image meant it to be used.
pub async fn check_node_update(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    if !context.server.runtime.ota_enabled {
        return Err(ApiError::update_check(
            "OTA support is disabled on this server",
        ));
    }

    let node = context
        .server
        .nodes
        .get(node_id)
        .ok_or_else(|| ApiError::node_not_exists(node_id))?;
    let vendor_id = node.attributes.get("0/40/2").and_then(Value::as_u64);
    let product_id = node.attributes.get("0/40/4").and_then(Value::as_u64);
    let software_version = node.attributes.get("0/40/9").and_then(Value::as_u64);

    let (Some(vendor_id), Some(product_id), Some(software_version)) =
        (vendor_id, product_id, software_version)
    else {
        return Err(ApiError::update_check(format!(
            "Node {} has not been interviewed, so its firmware version is unknown",
            node_id
        )));
    };

    if let Some(version) =
        context
            .server
            .ota
            .best_match(vendor_id as u16, product_id as u16, software_version, None)
    {
        return Ok(serde_json::to_value(version).unwrap_or(Value::Null));
    }

    // Nothing local: ask the Distributed Compliance Ledger, which is the only
    // authority on whether a *Matter* image exists. A vendor's own update
    // channel is separate and invisible here, so a device can be current by
    // this answer while the vendor's app offers something newer.
    match context
        .server
        .check_dcl(vendor_id as u16, product_id as u16, software_version)
        .await?
    {
        Some(version) => Ok(serde_json::to_value(version).unwrap_or(Value::Null)),
        // No update is a successful answer, not an error.
        None => Ok(Value::Null),
    }
}

/// Apply a firmware update.
///
/// This does not push an image: a Matter device fetches its own. What happens
/// here is that the device is told where a provider is, and this server is
/// that provider — so the answer means "the device has been told", not "the
/// device has been updated". The download and the reboot follow on the
/// device's own schedule, and are visible as they happen: the OTA Requestor
/// cluster's `UpdateState` and `UpdateStateProgress` attributes are part of
/// the node's subscription, so they arrive as `attribute_updated` events.
///
/// An image uploaded here is preferred, as the reference prefers it. Failing
/// that, one the ledger publishes is fetched and verified before the device is
/// told anything, which makes this call as slow as that download when it
/// happens: the alternative is a provider announced with nothing to send.
pub async fn update_node(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    if !context.server.runtime.ota_enabled {
        return Err(ApiError::update("OTA support is disabled on this server"));
    }
    let requested = args.u64("software_version")?;

    let node = context
        .server
        .nodes
        .get(node_id)
        .ok_or_else(|| ApiError::node_not_exists(node_id))?;
    let vendor_id = node.attributes.get("0/40/2").and_then(Value::as_u64);
    let product_id = node.attributes.get("0/40/4").and_then(Value::as_u64);
    let current_version = node.attributes.get("0/40/9").and_then(Value::as_u64);
    let (Some(vendor_id), Some(product_id), Some(current_version)) =
        (vendor_id, product_id, current_version)
    else {
        return Err(ApiError::update(format!(
            "Node {} has not been interviewed, so what it is running is unknown",
            node_id
        )));
    };

    // Only an image this server holds can be served: the ledger says an update
    // exists and where, not what is in it, and a provider with nothing to send
    // would leave the device retrying against a promise. So an image the store
    // lacks is fetched into it first, or the call fails here.
    let local = context.server.ota.best_match(
        vendor_id as u16,
        product_id as u16,
        current_version,
        requested,
    );
    let offered = match local {
        Some(image) => image,
        None => {
            fetch_from_ledger(
                context.server,
                node_id,
                vendor_id as u16,
                product_id as u16,
                current_version,
                requested,
            )
            .await?
        }
    };

    context.server.ota.offer(node_id, offered.software_version);

    let fabric = context.server.fabric_info().await?;
    context
        .server
        .matter
        .invoke(
            node_id,
            OTA_REQUESTOR_ENDPOINT,
            OTA_REQUESTOR_CLUSTER,
            ANNOUNCE_OTA_PROVIDER_COMMAND,
            TlvNode::Struct(vec![
                (0, TlvNode::U64(fabric.node_id)),
                (1, TlvNode::U64(fabric.vendor_id as u64)),
                (2, TlvNode::U64(ANNOUNCEMENT_UPDATE_AVAILABLE)),
                (
                    4,
                    TlvNode::U64(crate::responder::ota_provider::OTA_PROVIDER_ENDPOINT as u64),
                ),
            ]),
            None,
            FieldKind::Other,
        )
        .await?;

    log::info!(
        "Node {} was told to fetch version {} from this server",
        node_id,
        offered.software_version
    );
    Ok(serde_json::to_value(offered).unwrap_or(Value::Null))
}

/// Bring an image the ledger publishes into the store, verified.
///
/// The version is the one asked for, or else the newest the ledger considers
/// applicable to what the device runs. The bytes are checked twice before they
/// are kept: against the ledger's digest, so a CDN cannot substitute them, and
/// against their own OTA header, so a ledger entry pointing at the wrong file
/// is caught before a device is offered it. Every failure is the documented
/// update error, and says which step refused.
async fn fetch_from_ledger(
    server: &ServerContext,
    node_id: u64,
    vendor_id: u16,
    product_id: u16,
    current_version: u64,
    requested: Option<u64>,
) -> Result<MatterSoftwareVersion, ApiError> {
    let as_update_error = |error: ApiError| ApiError::update(error.details);

    let version = match requested {
        Some(version) => version,
        None => server
            .check_dcl(vendor_id, product_id, current_version)
            .await
            .map_err(as_update_error)?
            .map(|update| update.software_version)
            .ok_or_else(|| {
                ApiError::update(format!(
                    "No image newer than {} has been uploaded for node {}, and the ledger \
                     publishes none that applies",
                    current_version, node_id
                ))
            })?,
    };

    let published = server
        .published_image(vendor_id, product_id, version, current_version)
        .await
        .map_err(as_update_error)?
        .ok_or_else(|| {
            ApiError::update(format!(
                "No image for version {} of node {} has been uploaded to this server, and the \
                 ledger publishes none that applies to what it runs",
                version, node_id
            ))
        })?;

    log::info!(
        "Fetching version {} for node {} from {}",
        version,
        node_id,
        published.url
    );
    let image = published.clone();
    let bytes = blocking::unblock(move || dcl::download_image(&image, MAX_UPLOAD_SIZE)).await?;

    let header = parse_ota_header(&bytes).map_err(|error| {
        ApiError::update(format!(
            "The image the ledger publishes for version {} is not a Matter OTA file: {}",
            version, error.details
        ))
    })?;
    if header.vid != vendor_id || header.pid != product_id || header.software_version != version {
        return Err(ApiError::update(format!(
            "The image the ledger publishes for version {} is for vendor 0x{:04x} product \
             0x{:04x} version {}, not this node's product",
            version, header.vid, header.pid, header.software_version
        )));
    }

    log::info!(
        "Stored OTA image for vendor 0x{:04x} product 0x{:04x} version {} ({} bytes) from the \
         ledger",
        vendor_id,
        product_id,
        version,
        bytes.len()
    );
    server.ota.store(StoredImage {
        version: published.version.clone(),
        bytes,
    });
    Ok(published.version)
}

/// Reserve an id for an image upload over HTTP.
pub async fn initiate_ota_upload(_args: &Args, context: CallContext<'_>) -> ApiResult {
    if !context.server.runtime.ota_enabled {
        return Err(ApiError::ota_upload(
            "OTA support is disabled on this server",
        ));
    }
    let ticket = context.server.ota.reserve(context.peer)?;
    Ok(serde_json::to_value(ticket).unwrap_or(Value::Null))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context};
    use crate::protocol::model::MatterNodeData;
    use crate::state::firmware::tests::{image, version};
    use crate::state::firmware::StoredImage;
    use crate::storage::StoredNode;
    use futures_lite::future::block_on;
    use serde_json::json;

    #[test]
    fn check_node_update_needs_an_interviewed_node() {
        let context = test_context();
        context.nodes.upsert(StoredNode::new(MatterNodeData::new(
            1,
            "2026-01-01T00:00:00.000Z".into(),
        )));
        let args = Args::new(json!({ "node_id": 1 }));
        let error = block_on(check_node_update(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 10);
        assert!(error.details.contains("not been interviewed"));
    }

    #[test]
    fn a_locally_uploaded_image_wins_over_the_ledger() {
        // The local store is consulted first, so this resolves without any
        // network access at all.
        let context = test_context();
        let mut node = MatterNodeData::new(1, "2026-01-01T00:00:00.000Z".into());
        node.attributes.insert("0/40/2".into(), json!(0xFFF1));
        node.attributes.insert("0/40/4".into(), json!(0x8001));
        node.attributes.insert("0/40/9".into(), json!(1));
        context.nodes.upsert(StoredNode::new(node));
        context.ota.store(StoredImage {
            version: version(7),
            bytes: vec![],
        });

        let args = Args::new(json!({ "node_id": 1 }));
        let found = block_on(check_node_update(&args, call(&context))).unwrap();
        assert_eq!(found["software_version"], json!(7));
        assert_eq!(found["update_source"], json!("local"));
    }

    #[test]
    fn check_node_update_reports_null_when_no_image_applies() {
        let context = test_context();
        let mut node = MatterNodeData::new(1, "2026-01-01T00:00:00.000Z".into());
        node.attributes.insert("0/40/2".into(), json!(0xFFF1));
        node.attributes.insert("0/40/4".into(), json!(0x8001));
        node.attributes.insert("0/40/9".into(), json!(1));
        context.nodes.upsert(StoredNode::new(node));

        // A test vendor id with the test ledger disabled resolves to "no
        // update" without touching the network.
        let args = Args::new(json!({ "node_id": 1 }));
        assert_eq!(
            block_on(check_node_update(&args, call(&context))).unwrap(),
            Value::Null
        );

        context.ota.store(StoredImage {
            version: version(3),
            bytes: vec![],
        });
        let found = block_on(check_node_update(&args, call(&context))).unwrap();
        assert_eq!(found["software_version"], json!(3));
        assert_eq!(found["update_source"], json!("local"));
    }

    #[test]
    fn updating_a_node_that_was_never_interviewed_is_refused() {
        let context = test_context();
        context.nodes.upsert(StoredNode::new(MatterNodeData::new(
            1,
            "2026-01-01T00:00:00.000Z".into(),
        )));
        let args = Args::new(json!({ "node_id": 1, "software_version": 2 }));
        let error = block_on(update_node(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 11);
        assert!(error.details.contains("has not been interviewed"));
    }

    /// Nothing uploaded, and nothing in a ledger to fetch: a test vendor with
    /// the test ledger off has no ledger at all, so this resolves without
    /// touching the network, and the refusal says both halves.
    #[test]
    fn updating_to_a_version_no_image_was_uploaded_for_is_refused() {
        let context = test_context();
        let mut node = MatterNodeData::new(1, "2026-01-01T00:00:00.000Z".into());
        node.attributes.insert("0/40/2".into(), json!(0xFFF1));
        node.attributes.insert("0/40/4".into(), json!(0x8001));
        node.attributes.insert("0/40/9".into(), json!(1));
        context.nodes.upsert(StoredNode::new(node));

        let error = block_on(update_node(
            &Args::new(json!({ "node_id": 1, "software_version": 2 })),
            call(&context),
        ))
        .unwrap_err();
        assert_eq!(error.code.as_i64(), 11);
        assert!(
            error.details.contains("has been uploaded"),
            "{}",
            error.details
        );
        assert!(
            error.details.contains("ledger publishes none"),
            "{}",
            error.details
        );

        // An uploaded image for a *different* version is not a match either.
        context.ota.store(StoredImage {
            version: version(3),
            bytes: vec![0; 4],
        });
        let error = block_on(update_node(
            &Args::new(json!({ "node_id": 1, "software_version": 2 })),
            call(&context),
        ))
        .unwrap_err();
        assert_eq!(error.code.as_i64(), 11);
    }

    /// With an image in hand the flow reaches the device, and fails there:
    /// this test has no Matter actor, which is as far as it can go without one.
    #[test]
    fn updating_with_an_uploaded_image_goes_on_to_the_device() {
        let context = test_context();
        let mut node = MatterNodeData::new(1, "2026-01-01T00:00:00.000Z".into());
        node.attributes.insert("0/40/2".into(), json!(0xFFF1));
        node.attributes.insert("0/40/4".into(), json!(0x8001));
        node.attributes.insert("0/40/9".into(), json!(1));
        context.nodes.upsert(StoredNode::new(node));
        context.ota.store(StoredImage {
            version: version(2),
            bytes: vec![0; 4],
        });

        let error = block_on(update_node(
            &Args::new(json!({ "node_id": 1, "software_version": 2 })),
            call(&context),
        ))
        .unwrap_err();
        // The SDK error from the absent actor, not the update error: the
        // request got past everything this server decides on its own.
        assert_eq!(error.code.as_i64(), 7);
        assert_eq!(context.ota.offered_to(1), Some(2));

        // A newer image does not stand in the way of the one asked for.
        context.ota.store(image(3));
        let args = Args::new(json!({ "node_id": 1, "software_version": 2 }));
        let error = block_on(update_node(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 7, "{}", error.details);
        assert_eq!(context.ota.offered_to(1), Some(2));
    }
}
