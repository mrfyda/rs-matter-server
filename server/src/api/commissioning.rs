//! Commissioning: bringing a device onto this controller's fabric, and sharing
//! a commissioned device with another controller.

use rs_matter::crypto::{CryptoSensitive, CryptoSensitiveRef};
use rs_matter::pairing::qr::{no_optional_data, CommFlowType, QrPayload};
use rs_matter::pairing::DiscoveryCapabilities;
use rs_matter::transport::network::mdns::CommissionableFilter;
use rs_matter::BasicCommData;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

use crate::matter::actor::CommissionTarget;
use crate::matter::clusters::FieldKind;
use crate::matter::commissioning::{
    decode_setup_code, parse_pairing_code, NetworkCredentials, SetupCode, SetupCodeForm,
    ThreadCredentials, WifiCredentials, FORBIDDEN_PASSCODES,
};
use crate::matter::spake2p_verifier::{DEFAULT_ITERATIONS, MAX_SALT_LEN};
use crate::matter::tlv_json::TlvNode;
use crate::mdns::browser::{self, ServiceInstance};
use crate::protocol::error::{ApiError, ApiResult, CommissionFailure};
use crate::protocol::events::Event;
use crate::protocol::message::Args;
use crate::protocol::model::{CommissionableNodeData, CommissioningParameters, MatterNodeData};
use crate::protocol::now_iso;
use crate::storage::{thread_dataset, StoredNode};
use crate::updates;

use super::{fabrics, nodes, require_node, CallContext};

/// A setup passcode is a little-endian `u32`. rs-matter names the type in a
/// private module, so it is spelled out here as the public canonical type.
type SetupPasscode = CryptoSensitive<4>;

/// How long discovery waits for a matching device to answer.
const DISCOVERY_TIMEOUT_MS: u32 = 15_000;
/// The longest a device announces itself for (Matter Core § 5.4.2.3.3).
const MAX_DISCOVERY_TIMEOUT_S: u32 = 172_800;
/// How many devices a `discover` sweep reports. rs-matter's browse can step
/// past at most this many already-seen instances.
const DISCOVERY_LIMIT: usize = 6;

const ADMINISTRATOR_COMMISSIONING_CLUSTER: u32 = 60;
const OPEN_COMMISSIONING_WINDOW_COMMAND: u32 = 0;
/// Commands on this cluster must be sent as timed invokes.
const COMMISSIONING_WINDOW_TIMED_TIMEOUT_MS: u16 = 10_000;
const DEFAULT_COMMISSIONING_WINDOW_SECS: u64 = 300;

/// Commission a device from a QR or manual pairing code.
pub async fn commission_with_code(args: &Args, context: CallContext<'_>) -> ApiResult {
    let code = args.req_str("code")?;
    let network_only = args.bool_or("network_only", false)?;
    let reach_by = reach_by(args)?;
    let pairing = parse_pairing_code(code)?;

    // A device already on the network is found over mDNS, which is quicker
    // and needs no radio, so that is always tried first. Bluetooth is the
    // fallback for a factory-fresh wireless device, which has no network to
    // be found on yet.
    let bluetooth = !network_only && context.server.runtime.bluetooth_enabled;
    if !bluetooth {
        log::info!(
            "Bluetooth is unavailable; commissioning will only find devices already on the network"
        );
    }

    let credentials = network_credentials(&context);
    // A client that gives the search more time has both ways tried in turn.
    loop {
        let time_left = time_left_ms(reach_by);
        let on_network = commission(
            context,
            CommissionTarget::Discovered {
                filter: pairing.filter.clone(),
                timeout_ms: match time_left {
                    Some(left) if bluetooth => left.min(DISCOVERY_TIMEOUT_MS),
                    Some(left) => left,
                    None => DISCOVERY_TIMEOUT_MS,
                },
                reach_by,
            },
            pairing.passcode,
        )
        .await;
        let on_network = match on_network {
            Err(error) if bluetooth => error,
            result => return result,
        };

        log::info!("Not found on the network ({on_network}); scanning over Bluetooth");
        let over_bluetooth = commission(
            context,
            CommissionTarget::Bluetooth {
                filter: pairing.filter.clone(),
                timeout_secs: bluetooth_scan_secs(time_left_ms(reach_by)),
                reach_by,
                credentials: Some(credentials.clone()),
            },
            pairing.passcode,
        )
        .await;
        let error = match over_bluetooth {
            Err(error) => more_telling(on_network, error),
            result => return result,
        };
        let not_discovered = error.reason == Some(CommissionFailure::NotDiscovered);
        if !not_discovered || time_left_ms(reach_by).unwrap_or(0) == 0 {
            return Err(error);
        }
    }
}

/// Decode a pairing code as `commission_with_code` does, without looking for
/// the device.
pub fn parse_onboarding_payload(args: &Args) -> ApiResult {
    let decoded = decode_setup_code(args.req_str("code")?)?;
    let ids = |wire: &mut Value, code: &SetupCode| {
        for (name, id) in [
            ("vendor_id", code.vendor_id),
            ("product_id", code.product_id),
        ] {
            if let Some(id) = id {
                wire[name] = id.into();
            }
        }
    };
    let mut payloads = Vec::with_capacity(decoded.len());
    for code in &decoded {
        let passcode = code.pairing.passcode;
        let mut wire = match code.form {
            SetupCodeForm::Manual {
                short_discriminator,
            } => {
                let mut wire = json!({
                    "type": "manual",
                    "short_discriminator": short_discriminator,
                    "setup_pin_code": passcode,
                });
                ids(&mut wire, code);
                return Ok(wire);
            }
            SetupCodeForm::Qr {
                version,
                flow_type,
                discovery_capabilities,
                discriminator,
            } => json!({
                "version": version,
                "flow_type": flow_type,
                "discovery_capabilities": discovery_capabilities,
                "discriminator": discriminator,
                "setup_pin_code": passcode,
            }),
        };
        ids(&mut wire, code);
        payloads.push(wire);
    }
    Ok(json!({ "type": "qr", "payloads": payloads }))
}

/// When a device is to be found and a session set up with it, if the client
/// says so.
fn reach_by(args: &Args) -> Result<Option<Instant>, ApiError> {
    let Some(value) = args.get("discovery_timeout_s") else {
        return Ok(None);
    };
    value
        .as_f64()
        .filter(|seconds| *seconds > 0.0 && *seconds <= MAX_DISCOVERY_TIMEOUT_S.into())
        .map(|seconds| Some(Instant::now() + Duration::from_secs_f64(seconds)))
        .ok_or_else(|| {
            ApiError::invalid_args(format!(
                "discovery_timeout_s must be a number of seconds above 0 and at most \
                 {MAX_DISCOVERY_TIMEOUT_S}"
            ))
        })
}

fn time_left_ms(reach_by: Option<Instant>) -> Option<u32> {
    let left = reach_by?.saturating_duration_since(Instant::now());
    Some(left.as_millis() as u32)
}

fn bluetooth_scan_secs(time_left_ms: Option<u32>) -> u16 {
    let left = time_left_ms.map_or(u32::MAX, |left| left.div_ceil(1000));
    left.clamp(1, BLUETOOTH_SCAN_TIMEOUT_SECS.into()) as u16
}

/// Which of two failures to report. That a device was not found over Bluetooth
/// says nothing about the one that was found on the network.
fn more_telling(on_network: ApiError, over_bluetooth: ApiError) -> ApiError {
    let not_discovered = Some(CommissionFailure::NotDiscovered);
    if over_bluetooth.reason == not_discovered && on_network.reason != not_discovered {
        on_network
    } else {
        over_bluetooth
    }
}

/// How long to scan for a commissionable Bluetooth advertisement.
///
/// A factory-fresh device advertises for about fifteen minutes, so the limit
/// here is the caller's patience rather than the device's window.
const BLUETOOTH_SCAN_TIMEOUT_SECS: u16 = 30;

/// The credentials a Bluetooth-commissioned device may need to join a network.
///
/// Both kinds are collected; the device's `NetworkCommissioning` feature map
/// decides which one is actually sent.
fn network_credentials(context: &CallContext<'_>) -> NetworkCredentials {
    let store = &context.server.config;

    let wifi = store
        .wifi_credentials(None)
        .map(|(ssid, password)| WifiCredentials { ssid, password });

    let thread = store.thread_dataset(None).and_then(|hex| {
        let decoded = thread_dataset::decode(&hex)?;
        Some(ThreadCredentials {
            dataset: thread_dataset::from_hex(&hex)?,
            ext_pan_id: decoded.ext_pan_id_bytes()?,
        })
    });

    NetworkCredentials { wifi, thread }
}

/// Commission a device already on the IP network.
pub async fn commission_on_network(args: &Args, context: CallContext<'_>) -> ApiResult {
    let passcode = args.req_u32("setup_pin_code")?;
    let reach_by = reach_by(args)?;
    let target = match args.str("ip_addr")? {
        Some(address) if !address.is_empty() => CommissionTarget::Address {
            address: address.to_string(),
        },
        _ => CommissionTarget::Discovered {
            filter: discovery_filter(args)?,
            timeout_ms: time_left_ms(reach_by).unwrap_or(DISCOVERY_TIMEOUT_MS),
            reach_by,
        },
    };
    commission(context, target, passcode).await
}

/// The shared tail of both commissioning commands: allocate an id, run the
/// flow, interview the device, persist it, and announce it.
///
/// The node is stored before the interview so a process exit mid-interview
/// leaves a node that can be re-interviewed rather than a device that is on
/// the fabric but invisible to the controller.
async fn commission(
    context: CallContext<'_>,
    target: CommissionTarget,
    passcode: u32,
) -> ApiResult {
    let node_id = context
        .server
        .config
        .allocate_node_id()
        .map_err(|e| ApiError::sdk(format!("Failed to allocate a node id: {}", e)))?;

    let (node_id, address, device_fabric_index) = context
        .server
        .matter
        .commission(target, passcode, node_id)
        .await?;

    let node = MatterNodeData::new(node_id, now_iso());
    let mut stored = StoredNode::new(node);
    // Bluetooth commissioning reports no address of its own: a BT MAC is not
    // an operational address, and rs-matter does not expose the one it
    // resolved to finish over CASE. The node is announcing by now, so it is
    // resolved below — but the record has to exist first for that to have
    // somewhere to go.
    stored.ip_addresses = if address.is_empty() {
        Vec::new()
    } else {
        vec![address]
    };
    stored.device_fabric_index = Some(device_fabric_index);
    context.server.nodes.upsert(stored);
    context
        .server
        .nodes
        .save()
        .map_err(|e| ApiError::sdk(format!("Failed to persist the new node: {}", e)))?;

    // A node commissioned over Bluetooth has just joined its network, so this
    // is the first moment it can be found by the name it will keep. Best
    // effort: an address that cannot be resolved now is resolved by the next
    // `get_node_ip_addresses`, and commissioning has already succeeded either
    // way.
    if context.server.nodes.ip_addresses(node_id).is_empty() {
        nodes::resolve_addresses(context.server, node_id).await;
    }

    // Tell the device what to call this fabric, so a user listing fabrics on
    // it from another ecosystem sees a name rather than a blank. Best effort:
    // a device that refuses the label is still commissioned.
    let label = context.server.config.fabric_label();
    if let Err(error) = fabrics::push_fabric_label(context, node_id, &label).await {
        log::warn!(
            "Node {} would not accept the fabric label '{}': {}",
            node_id,
            label,
            error
        );
    }

    // The first interview populates the attributes clients need to build
    // entities, so `node_added` is published after it rather than before.
    let node = match context.server.matter.interview(node_id).await {
        Ok(attributes) => updates::commissioned(context.server, node_id, attributes)?,
        Err(error) => {
            log::warn!(
                "Node {} was commissioned but its first interview failed: {}",
                node_id,
                error
            );
            let node = context
                .server
                .nodes
                .get(node_id)
                .ok_or_else(|| ApiError::node_not_exists(node_id))?;
            context.server.events.publish(Event::node_added(&node));
            node
        }
    };
    Ok(serde_json::to_value(node).unwrap_or(Value::Null))
}

/// Open a commissioning window so another controller can join the device.
///
/// The window is *enhanced*: a fresh passcode is generated here, only its PAKE
/// verifier is sent to the device, and the passcode itself is returned to the
/// caller in the pairing codes.
pub async fn open_commissioning_window(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    let timeout = args
        .u64("timeout")?
        .unwrap_or(DEFAULT_COMMISSIONING_WINDOW_SECS);
    if !(180..=900).contains(&timeout) {
        return Err(ApiError::invalid_args(
            "timeout must be between 180 and 900 seconds",
        ));
    }
    let iterations = args.u32("iteration")?.unwrap_or(DEFAULT_ITERATIONS);
    let discriminator = match args.u16("discriminator")? {
        Some(value) if value < 4096 => value,
        Some(_) => {
            return Err(ApiError::invalid_args(
                "discriminator must be a 12-bit value",
            ))
        }
        None => random_discriminator(),
    };

    let passcode = random_passcode();
    let salt = random_salt();
    let verifier = context
        .server
        .matter
        .pake_verifier(passcode, salt.clone(), iterations)
        .await?;

    context
        .server
        .matter
        .invoke(
            node_id,
            0,
            ADMINISTRATOR_COMMISSIONING_CLUSTER,
            OPEN_COMMISSIONING_WINDOW_COMMAND,
            TlvNode::Struct(vec![
                (0, TlvNode::U64(timeout)),
                (1, TlvNode::Bytes(verifier)),
                (2, TlvNode::U64(discriminator as u64)),
                (3, TlvNode::U64(iterations as u64)),
                (4, TlvNode::Bytes(salt)),
            ]),
            Some(COMMISSIONING_WINDOW_TIMED_TIMEOUT_MS),
            FieldKind::Other,
        )
        .await?;

    let parameters = pairing_codes(context, node_id, passcode, discriminator, timeout)?;
    Ok(serde_json::to_value(parameters).unwrap_or(Value::Null))
}

/// Build the manual and QR pairing codes a user needs to add the device
/// elsewhere. The vendor and product ids come from the node's own Basic
/// Information, so the QR code identifies the right device.
fn pairing_codes(
    context: CallContext<'_>,
    node_id: u64,
    passcode: u32,
    discriminator: u16,
    commissioning_timeout: u64,
) -> Result<CommissioningParameters, ApiError> {
    let node = context
        .server
        .nodes
        .get(node_id)
        .ok_or_else(|| ApiError::node_not_exists(node_id))?;

    let vendor_id = node
        .attributes
        .get("0/40/2")
        .and_then(Value::as_u64)
        .unwrap_or(0) as u16;
    let product_id = node
        .attributes
        .get("0/40/4")
        .and_then(Value::as_u64)
        .unwrap_or(0) as u16;
    let serial = node.basic_info_string(15).unwrap_or("");

    let passcode_bytes = passcode.to_le_bytes();
    let comm_data = BasicCommData {
        password: SetupPasscode::new_from_ref(CryptoSensitiveRef::new(&passcode_bytes)),
        discriminator,
    };
    let manual = comm_data.compute_pairing_code();

    let qr_payload = QrPayload::new(
        DiscoveryCapabilities::IP,
        CommFlowType::Standard,
        BasicCommData {
            password: SetupPasscode::new_from_ref(CryptoSensitiveRef::new(&passcode_bytes)),
            discriminator,
        },
        vendor_id,
        product_id,
        serial,
        no_optional_data,
    );
    let mut buf = [0u8; 256];
    let qr = qr_payload
        .as_str(&mut buf)
        .map(|(qr, _)| qr.to_string())
        .map_err(|e| ApiError::sdk(format!("Could not build the QR code: {:?}", e.code())))?;

    Ok(CommissioningParameters {
        setup_pin_code: passcode,
        setup_manual_code: manual.to_string(),
        setup_qr_code: qr,
        discriminator,
        vendor_id,
        product_id,
        commissioning_timeout,
    })
}

/// The mDNS service commissionable Matter devices advertise.
const COMMISSIONABLE_SERVICE: &str = "_matterc._udp.local";
/// How long the discovery browse listens.
const BROWSE_TIMEOUT: Duration = Duration::from_millis(3000);

/// Discover commissionable devices on the network.
///
/// This browses mDNS directly rather than going through the Matter actor:
/// rs-matter's browse is a rendezvous built for commissioning and reports only
/// an address, while the protocol's `CommissionableNodeData` is mostly TXT
/// record content. Commissioning itself still uses rs-matter's browse, which is
/// what feeds the commissioner an address.
pub async fn discover(args: &Args, context: CallContext<'_>) -> ApiResult {
    let filter = discovery_filter(args)?;

    let instances = match browser::browse(
        COMMISSIONABLE_SERVICE,
        BROWSE_TIMEOUT,
        context.server.runtime.mdns_interfaces.as_deref(),
    )
    .await
    {
        Ok(instances) => instances,
        Err(error) => {
            log::warn!("Could not browse for commissionable devices: {}", error);
            // Fall back to the Matter stack's own browse, which at least
            // reports an address.
            let nodes = context
                .server
                .matter
                .discover(filter, DISCOVERY_TIMEOUT_MS, DISCOVERY_LIMIT)
                .await?;
            return Ok(serde_json::to_value(nodes).unwrap_or(Value::Null));
        }
    };

    let found: Vec<CommissionableNodeData> = instances
        .iter()
        .map(commissionable_node)
        .filter(|node| matches_filter(node, &filter))
        .collect();
    Ok(serde_json::to_value(found).unwrap_or(Value::Null))
}

/// Map a `_matterc._udp` answer onto the wire shape. The TXT keys are the ones
/// the Matter specification defines for commissionable discovery.
fn commissionable_node(instance: &ServiceInstance) -> CommissionableNodeData {
    // `VP` is "vendor+product", either of which may be absent.
    let (vendor_id, product_id) = match instance.txt_str("VP") {
        Some(vp) => {
            let mut parts = vp.split('+');
            (
                parts.next().and_then(|value| value.parse::<u16>().ok()),
                parts.next().and_then(|value| value.parse::<u16>().ok()),
            )
        }
        None => (None, None),
    };

    CommissionableNodeData {
        instance_name: Some(instance.instance_name.clone()),
        host_name: instance.host_name.clone(),
        port: instance.port,
        long_discriminator: instance.txt_u32("D").map(|value| value as u16),
        vendor_id,
        product_id,
        commissioning_mode: instance.txt_u32("CM").map(|value| value as u8),
        device_type: instance.txt_u32("DT"),
        device_name: instance.txt_str("DN"),
        pairing_instruction: instance.txt_str("PI"),
        pairing_hint: instance.txt_u32("PH"),
        mrp_retry_interval_idle: instance.txt_u32("SII"),
        mrp_retry_interval_active: instance.txt_u32("SAI"),
        supports_tcp: instance.txt_u32("T").map(|value| value != 0),
        addresses: Some(
            instance
                .addresses
                .iter()
                .map(|address| address.to_string())
                .collect(),
        ),
        rotating_id: instance.txt_str("RI"),
    }
}

/// Apply the caller's filter to a discovered device.
///
/// A device that does not advertise the field being filtered on is kept: the
/// TXT record is optional, and dropping such a device would hide something the
/// caller could still commission.
fn matches_filter(node: &CommissionableNodeData, filter: &CommissionableFilter) -> bool {
    let matches = |wanted: Option<u64>, actual: Option<u64>| match (wanted, actual) {
        (Some(wanted), Some(actual)) => wanted == actual,
        (Some(_), None) => true,
        (None, _) => true,
    };

    if let (Some(short), Some(long)) = (filter.short_discriminator, node.long_discriminator) {
        // A manual pairing code carries only the top four bits.
        if (long >> 8) as u8 != short {
            return false;
        }
    }
    if filter.commissioning_mode_only && node.commissioning_mode == Some(0) {
        return false;
    }

    matches(
        filter.discriminator.map(u64::from),
        node.long_discriminator.map(u64::from),
    ) && matches(
        filter.vendor_id.map(u64::from),
        node.vendor_id.map(u64::from),
    ) && matches(
        filter.product_id.map(u64::from),
        node.product_id.map(u64::from),
    ) && matches(
        filter.device_type.map(u64::from),
        node.device_type.map(u64::from),
    )
}

/// Build a discovery filter from either the `commission_on_network` filter
/// pair or the individual fields `discover` accepts.
fn discovery_filter(args: &Args) -> Result<CommissionableFilter, ApiError> {
    let mut filter = CommissionableFilter {
        discriminator: args.u16("discriminator")?,
        vendor_id: args.u16("vendor_id")?,
        product_id: args.u16("product_id")?,
        device_type: args.u32("device_type")?,
        commissioning_mode_only: args.bool_or("commissioning_mode_only", false)?,
        ..CommissionableFilter::default()
    };

    if let Some(filter_type) = args.u64("filter_type")? {
        let value = args.u64("filter")?;
        if value.is_none() && (1..=4).contains(&filter_type) {
            return Err(ApiError::invalid_args(format!(
                "filter_type {filter_type} needs a filter"
            )));
        }
        match filter_type {
            // 0 is "no filter"; the value, if any, is ignored.
            0 => {}
            1 => {
                filter.short_discriminator =
                    value.map(|value| u8::try_from(value & 0xF).unwrap_or_default())
            }
            2 => {
                filter.discriminator = value
                    .map(u16::try_from)
                    .transpose()
                    .map_err(|_| ApiError::invalid_args("Invalid discriminator filter"))?
            }
            3 => {
                filter.vendor_id = value
                    .map(u16::try_from)
                    .transpose()
                    .map_err(|_| ApiError::invalid_args("Invalid vendor id filter"))?
            }
            4 => {
                filter.device_type = value
                    .map(u32::try_from)
                    .transpose()
                    .map_err(|_| ApiError::invalid_args("Invalid device type filter"))?
            }
            other => {
                return Err(ApiError::invalid_args(format!(
                    "Unsupported filter_type {}",
                    other
                )))
            }
        }
    }
    Ok(filter)
}

fn random_passcode() -> u32 {
    use rand_core_10::{Rng, UnwrapErr};
    loop {
        // The valid range is 1..=99_999_998, minus the forbidden values.
        let candidate = UnwrapErr(getrandom::SysRng).next_u32() % 99_999_999;
        if candidate != 0 && !FORBIDDEN_PASSCODES.contains(&candidate) {
            return candidate;
        }
    }
}

fn random_discriminator() -> u16 {
    use rand_core_10::{Rng, UnwrapErr};
    (UnwrapErr(getrandom::SysRng).next_u32() & 0xFFF) as u16
}

fn random_salt() -> Vec<u8> {
    use rand_core_10::{Rng, UnwrapErr};
    let mut salt = vec![0u8; MAX_SALT_LEN];
    UnwrapErr(getrandom::SysRng).fill_bytes(&mut salt);
    salt
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context_with_fabric};
    use futures_lite::future::block_on;

    #[test]
    fn a_missing_code_is_an_argument_error() {
        let context = test_context_with_fabric();
        let error = block_on(commission_with_code(&Args::default(), call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(error.details.contains("Missing code"));
        assert_eq!(error.reason, None);
    }

    #[test]
    fn a_malformed_code_is_rejected_before_any_radio_work() {
        let context = test_context_with_fabric();
        let args = Args::new(json!({ "code": "nonsense" }));
        let error = block_on(commission_with_code(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert_eq!(error.reason, Some(CommissionFailure::InvalidPayload));
    }

    #[test]
    fn a_discovery_timeout_is_a_number_of_seconds_up_to_two_days() {
        let given = |value| reach_by(&Args::new(json!({ "discovery_timeout_s": value })));
        assert_eq!(given(Value::Null).unwrap(), None);
        for seconds in [json!(0.5), json!(90), json!(172_800)] {
            let left = given(seconds.clone()).unwrap().unwrap() - Instant::now();
            let expected = seconds.as_f64().unwrap();
            assert!((expected - 0.4..=expected).contains(&left.as_secs_f64()));
        }
        for refused in [json!(0), json!(-1), json!(172_801), json!("90")] {
            let error = given(refused).unwrap_err();
            assert_eq!(error.code.as_i64(), 8);
            assert!(error.details.contains("discovery_timeout_s"));
        }
    }

    #[test]
    fn a_bluetooth_scan_keeps_to_the_time_left() {
        assert_eq!(bluetooth_scan_secs(None), 30);
        assert_eq!(bluetooth_scan_secs(Some(300_000)), 30);
        assert_eq!(bluetooth_scan_secs(Some(4_200)), 5);
        // BlueZ is asked for whole seconds.
        assert_eq!(bluetooth_scan_secs(Some(0)), 1);
    }

    /// Time the client gives is spent on both ways of finding the device.
    #[test]
    fn a_longer_search_goes_back_and_forth_between_network_and_bluetooth() {
        use crate::matter::actor::MatterOp;
        let searched = |timeout: Value, rounds: usize| {
            let (matter, requests) = crate::matter::actor::channel();
            let mut context = test_context_with_fabric();
            context.matter = matter;
            context.runtime.bluetooth_enabled = true;
            let args = json!({ "code": "34970112332", "discovery_timeout_s": timeout });
            let args = Args::new(args);
            let device = async {
                let mut searches = Vec::new();
                for _ in 0..rounds {
                    let request = requests.recv().await.unwrap();
                    let MatterOp::Commission { target, .. } = request.op() else {
                        panic!("not a commissioning");
                    };
                    searches.push(match target {
                        CommissionTarget::Discovered { timeout_ms, .. } => ("network", *timeout_ms),
                        CommissionTarget::Bluetooth { timeout_secs, .. } => {
                            ("bluetooth", u32::from(*timeout_secs) * 1000)
                        }
                        CommissionTarget::Address { .. } => panic!("no address was given"),
                    });
                    let last = searches.len() == rounds;
                    let reason = if last {
                        CommissionFailure::Timeout
                    } else {
                        CommissionFailure::NotDiscovered
                    };
                    request.answer(Err(ApiError::commission_failed(reason, "")));
                }
                searches
            };
            let client = commission_with_code(&args, call(&context));
            let (answer, searches) = block_on(futures_lite::future::zip(client, device));
            assert_eq!(answer.unwrap_err().reason, Some(CommissionFailure::Timeout));
            searches
        };
        let round = [("network", 15_000), ("bluetooth", 30_000)];
        assert_eq!(searched(Value::Null, 2), round);
        assert_eq!(searched(json!(300), 4), [round, round].concat());
    }

    #[test]
    fn a_device_found_on_the_network_is_not_reported_as_not_found_over_bluetooth() {
        use CommissionFailure::*;
        let told = |on_network, over_bluetooth| {
            let failed = |reason, details| ApiError::commission_failed(reason, details);
            more_telling(
                failed(on_network, "network"),
                failed(over_bluetooth, "bluetooth"),
            )
            .details
        };
        assert_eq!(told(PasscodeMismatch, NotDiscovered), "network");
        assert_eq!(told(NotDiscovered, NotDiscovered), "bluetooth");
        assert_eq!(told(NotDiscovered, PasscodeMismatch), "bluetooth");
        assert_eq!(told(Timeout, Other), "bluetooth");
    }

    /// The examples are the reference's, and chip-tool's code with a vendor.
    #[test]
    fn a_pairing_code_is_decoded_without_a_device() {
        let decode = |code: &str| parse_onboarding_payload(&Args::new(json!({ "code": code })));
        let qr = json!({ "version": 0, "vendor_id": 65521, "product_id": 32768, "flow_type": 0,
            "discovery_capabilities": 4, "discriminator": 3840, "setup_pin_code": 20202021 });
        assert_eq!(
            decode("MT:Y.K90AFN00KA0648G00").unwrap(),
            json!({ "type": "qr", "payloads": [qr] })
        );
        assert_eq!(
            decode("MT:Y.K90AFN00KA0648G00*Y.K90AFN00KA0648G00").unwrap()["payloads"],
            json!([qr, qr])
        );
        assert_eq!(
            decode("3497-011-2332").unwrap(),
            json!({ "type": "manual", "short_discriminator": 15, "setup_pin_code": 20202021 })
        );
        for undecodable in ["", "MT:", "MT:GARBAGE", "34970112333", "123"] {
            let error = decode(undecodable).unwrap_err();
            assert_eq!(error.code.as_i64(), 8, "{undecodable}");
            assert_eq!(error.reason, Some(CommissionFailure::InvalidPayload));
        }
    }

    #[test]
    fn filter_types_map_onto_the_right_filter_field() {
        let short =
            discovery_filter(&Args::new(json!({ "filter_type": 1, "filter": 15 }))).unwrap();
        assert_eq!(short.short_discriminator, Some(15));
        assert_eq!(short.discriminator, None);

        let long =
            discovery_filter(&Args::new(json!({ "filter_type": 2, "filter": 3840 }))).unwrap();
        assert_eq!(long.discriminator, Some(3840));

        let vendor =
            discovery_filter(&Args::new(json!({ "filter_type": 3, "filter": 4874 }))).unwrap();
        assert_eq!(vendor.vendor_id, Some(4874));

        let device =
            discovery_filter(&Args::new(json!({ "filter_type": 4, "filter": 22 }))).unwrap();
        assert_eq!(device.device_type, Some(22));

        let none = discovery_filter(&Args::new(json!({ "filter_type": 0, "filter": 99 }))).unwrap();
        assert_eq!(none, CommissionableFilter::default());
    }

    #[test]
    fn an_unknown_filter_type_is_rejected() {
        let error =
            discovery_filter(&Args::new(json!({ "filter_type": 9, "filter": 1 }))).unwrap_err();
        assert!(error.details.contains("Unsupported filter_type"));
        let without = discovery_filter(&Args::new(json!({ "filter_type": 4 }))).unwrap_err();
        assert_eq!(without.code.as_i64(), 8);
    }

    #[test]
    fn commissioning_windows_bound_their_timeout_and_discriminator() {
        let context = test_context_with_fabric();
        context.nodes.upsert(StoredNode::new(MatterNodeData::new(
            1,
            "2026-01-01T00:00:00.000Z".into(),
        )));

        let args = Args::new(json!({ "node_id": 1, "timeout": 60 }));
        assert!(block_on(open_commissioning_window(&args, call(&context)))
            .unwrap_err()
            .details
            .contains("between 180 and 900"));

        let args = Args::new(json!({ "node_id": 1, "discriminator": 5000 }));
        assert!(block_on(open_commissioning_window(&args, call(&context)))
            .unwrap_err()
            .details
            .contains("12-bit"));
    }

    #[test]
    fn commissionable_answers_map_onto_the_wire_shape() {
        let mut instance = ServiceInstance {
            instance_name: "A1B2C3D4E5F60718".into(),
            host_name: Some("plug.local".into()),
            port: Some(5540),
            addresses: vec!["fd00::2".parse().unwrap()],
            ..ServiceInstance::default()
        };
        instance.txt.insert("D".into(), b"3840".to_vec());
        instance.txt.insert("VP".into(), b"65521+32769".to_vec());
        instance.txt.insert("CM".into(), b"1".to_vec());
        instance.txt.insert("DT".into(), b"266".to_vec());
        instance.txt.insert("DN".into(), b"Smart Plug".to_vec());
        instance.txt.insert("PH".into(), b"33".to_vec());
        instance.txt.insert("T".into(), b"1".to_vec());

        let node = commissionable_node(&instance);
        assert_eq!(node.instance_name.as_deref(), Some("A1B2C3D4E5F60718"));
        assert_eq!(node.long_discriminator, Some(3840));
        assert_eq!(node.vendor_id, Some(0xFFF1));
        assert_eq!(node.product_id, Some(0x8001));
        assert_eq!(node.commissioning_mode, Some(1));
        assert_eq!(node.device_type, Some(266));
        assert_eq!(node.device_name.as_deref(), Some("Smart Plug"));
        assert_eq!(node.pairing_hint, Some(33));
        assert_eq!(node.supports_tcp, Some(true));
        assert_eq!(node.addresses.as_ref().unwrap(), &["fd00::2".to_string()]);
    }

    #[test]
    fn filters_are_applied_to_discovered_devices() {
        let mut node = CommissionableNodeData {
            long_discriminator: Some(3840),
            vendor_id: Some(0xFFF1),
            product_id: Some(0x8001),
            device_type: Some(266),
            commissioning_mode: Some(1),
            ..CommissionableNodeData::default()
        };

        let matching = CommissionableFilter {
            discriminator: Some(3840),
            vendor_id: Some(0xFFF1),
            ..CommissionableFilter::default()
        };
        assert!(matches_filter(&node, &matching));

        let other_vendor = CommissionableFilter {
            vendor_id: Some(0x1234),
            ..CommissionableFilter::default()
        };
        assert!(!matches_filter(&node, &other_vendor));

        // A manual code's short discriminator is the top four bits.
        let short = CommissionableFilter {
            short_discriminator: Some(0x0F),
            ..CommissionableFilter::default()
        };
        assert!(matches_filter(&node, &short));
        let wrong_short = CommissionableFilter {
            short_discriminator: Some(0x01),
            ..CommissionableFilter::default()
        };
        assert!(!matches_filter(&node, &wrong_short));

        // A device not in commissioning mode is excluded when asked for.
        node.commissioning_mode = Some(0);
        let commissioning_only = CommissionableFilter {
            commissioning_mode_only: true,
            ..CommissionableFilter::default()
        };
        assert!(!matches_filter(&node, &commissioning_only));
    }

    #[test]
    fn a_device_that_omits_a_filtered_field_is_kept() {
        // The TXT record is optional; dropping such a device would hide
        // something the caller could still commission.
        let node = CommissionableNodeData::default();
        let filter = CommissionableFilter {
            vendor_id: Some(0xFFF1),
            ..CommissionableFilter::default()
        };
        assert!(matches_filter(&node, &filter));
    }

    #[test]
    fn generated_passcodes_avoid_the_forbidden_values() {
        for _ in 0..200 {
            let passcode = random_passcode();
            assert!(!FORBIDDEN_PASSCODES.contains(&passcode));
            assert!((1..=99_999_998).contains(&passcode));
        }
    }

    #[test]
    fn generated_discriminators_are_twelve_bit() {
        for _ in 0..100 {
            assert!(random_discriminator() < 4096);
        }
    }

    #[test]
    fn pairing_codes_round_trip_through_the_parser() {
        let context = test_context_with_fabric();
        let mut node = MatterNodeData::new(1, "2026-01-01T00:00:00.000Z".into());
        node.attributes.insert("0/40/2".into(), json!(0xFFF1));
        node.attributes.insert("0/40/4".into(), json!(0x8001));
        context.nodes.upsert(StoredNode::new(node));

        let parameters = pairing_codes(call(&context), 1, 20202021, 3840, 300).unwrap();
        assert_eq!(parameters.setup_pin_code, 20202021);
        assert_eq!(parameters.discriminator, 3840);
        assert_eq!(
            (parameters.vendor_id, parameters.product_id),
            (0xFFF1, 0x8001)
        );
        assert_eq!(parameters.commissioning_timeout, 300);
        assert!(parameters.setup_qr_code.starts_with("MT:"));

        // Both codes must lead a client back to the same passcode.
        let from_manual = parse_pairing_code(&parameters.setup_manual_code).unwrap();
        assert_eq!(from_manual.passcode, 20202021);
        let from_qr = parse_pairing_code(&parameters.setup_qr_code).unwrap();
        assert_eq!(from_qr.passcode, 20202021);
        assert_eq!(from_qr.filter.discriminator, Some(3840));
    }
}
