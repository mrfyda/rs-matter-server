//! Thread diagnostics and the derived network topology.
//!
//! The topology graph is built from what the nodes already told us: the Thread
//! and Wi-Fi diagnostics clusters cached from their interviews. `refresh`
//! re-reads those clusters from every reachable node first, which is real radio
//! traffic and therefore only ever user-initiated.
//!
//! Because the graph is derived, it can be kept current for free: `watch_topology`
//! rebuilds it when a node change says it might have moved, and publishes
//! `network_topology_updated` only when the graph is actually different.

use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde_json::{json, Value};

use crate::clients::meshcop::Commissioner;
use crate::mdns::browser::{self, ServiceInstance};
use crate::protocol::error::ApiResult;
use crate::protocol::events::Event;
use crate::protocol::message::Args;
use crate::protocol::model::{
    MatterNodeData, NetworkTopology, NetworkTopologyConnection, NetworkTopologyNode,
    TopologyDirectionInfo,
};
use crate::protocol::paths::parse_path;

use crate::state::events::EventReceiver;
use crate::state::thread_diagnostics::{self, ThreadNetwork, FIRST_BATCH_WAIT};
use crate::state::ServerContext;

use super::CallContext;

const THREAD_DIAGNOSTICS_CLUSTER: u32 = 53;
const WIFI_DIAGNOSTICS_CLUSTER: u32 = 54;

/// ThreadNetworkDiagnostics attribute ids.
mod thread_attr {
    pub const ROUTING_ROLE: u32 = 1;
    pub const NETWORK_NAME: u32 = 2;
    pub const EXTENDED_PAN_ID: u32 = 4;
    pub const NEIGHBOR_TABLE: u32 = 7;
    pub const ROUTE_TABLE: u32 = 8;
    pub const EXT_ADDRESS: u32 = 63;
    pub const RLOC16: u32 = 64;
}

/// WiFiNetworkDiagnostics attribute ids.
mod wifi_attr {
    pub const BSSID: u32 = 0;
    pub const RSSI: u32 = 4;
}

/// `NeighborTableStruct` TLV tags.
mod neighbor_tags {
    pub const EXT_ADDRESS: &str = "0";
    pub const RLOC16: &str = "2";
    pub const LQI: &str = "5";
    pub const AVERAGE_RSSI: &str = "6";
}

/// `RouteTableStruct` TLV tags.
mod route_tags {
    pub const EXT_ADDRESS: &str = "0";
    pub const PATH_COST: &str = "4";
    pub const LQI_IN: &str = "5";
    pub const LQI_OUT: &str = "6";
}

/// The MeshCoP service Thread Border Routers advertise.
const MESHCOP_SERVICE: &str = "_meshcop._udp.local";
/// How long a passive browse listens for answers.
const BROWSE_TIMEOUT: Duration = Duration::from_millis(2500);

/// One discovered Border Router, in the shape the reference reports.
#[derive(Clone, Debug, Serialize)]
pub struct BorderRouterEntry {
    /// 16-char uppercase hex of the Border Router's extended (MAC) address.
    #[serde(rename = "extAddressHex", skip_serializing_if = "Option::is_none")]
    pub ext_address_hex: Option<String>,
    /// 16-char uppercase hex of the Thread network's extended PAN id.
    #[serde(rename = "extendedPanIdHex", skip_serializing_if = "Option::is_none")]
    pub extended_pan_id_hex: Option<String>,
    #[serde(rename = "networkName", skip_serializing_if = "Option::is_none")]
    pub network_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    pub addresses: Vec<String>,
    /// How this entry was learned. Only mDNS discovery is available here.
    pub sources: Vec<String>,
    /// Epoch milliseconds this Border Router was last seen.
    #[serde(rename = "lastSeen")]
    pub last_seen: i64,
    #[serde(rename = "vendorName", skip_serializing_if = "Option::is_none")]
    pub vendor_name: Option<String>,
    #[serde(rename = "modelName", skip_serializing_if = "Option::is_none")]
    pub model_name: Option<String>,
}

/// Border routers are discovered passively over mDNS `_meshcop._udp`; no
/// credentials are involved.
pub async fn get_thread_border_routers(_args: &Args, context: CallContext<'_>) -> ApiResult {
    if !context.server.runtime.thread_diagnostics_enabled {
        return Ok(json!([]));
    }

    let instances = match browser::browse(
        MESHCOP_SERVICE,
        BROWSE_TIMEOUT,
        context.server.runtime.mdns_interfaces.as_deref(),
    )
    .await
    {
        Ok(instances) => instances,
        Err(error) => {
            log::warn!("Could not browse for Thread Border Routers: {}", error);
            return Ok(json!([]));
        }
    };

    let now = jiff::Timestamp::now().as_millisecond();
    let routers: Vec<BorderRouterEntry> = instances
        .iter()
        .map(|instance| border_router(instance, now))
        .collect();
    Ok(serde_json::to_value(routers).unwrap_or(Value::Null))
}

/// Map a MeshCoP mDNS answer onto the wire shape. The TXT keys are the ones
/// the Thread specification defines for this service.
fn border_router(instance: &ServiceInstance, now: i64) -> BorderRouterEntry {
    BorderRouterEntry {
        ext_address_hex: instance.txt_hex("xa"),
        extended_pan_id_hex: instance.txt_hex("xp"),
        network_name: instance.txt_str("nn"),
        // A display label: the trailing dot and the `.local` suffix are noise.
        hostname: instance.host_name.as_ref().map(|host| {
            host.trim_end_matches('.')
                .trim_end_matches(".local")
                .to_string()
        }),
        port: instance.port,
        addresses: instance
            .addresses
            .iter()
            .map(|address| address.to_string())
            .collect(),
        sources: vec!["mdns".to_string()],
        last_seen: now,
        vendor_name: instance.txt_str("vn"),
        model_name: instance.txt_str("mn"),
    }
}

/// Per-network Thread diagnostics.
///
/// Two forms, as the reference defines them. With an `ext_pan_id` this starts
/// (or joins) that network's collection, waits a few seconds for it, and
/// answers with the batch as it stands — complete if the mesh answered in
/// time, `in_progress` otherwise, with the rest arriving as
/// `thread_diagnostics_updated` events — or `null` when there is no such
/// network to collect from. Without one it answers with the current cache for
/// every known network — immediately, even when that is empty — and refreshes
/// them in the background, so the fresh batches arrive as events.
///
/// `force` bypasses the cache. So does an incomplete batch: a partial result
/// records why it is partial, and a reason like "no credentials" stops being
/// true the moment a border router appears, so it must not stick for the hour
/// a complete batch would.
pub async fn get_thread_diagnostics(args: &Args, context: CallContext<'_>) -> ApiResult {
    let ext_pan_id = args.str("ext_pan_id")?.map(str::to_string);
    if let Some(ext_pan_id) = ext_pan_id.as_deref() {
        if ext_pan_id.len() != 16 || !ext_pan_id.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(crate::protocol::error::ApiError::invalid_args(format!(
                "Invalid ext_pan_id \"{}\": expected 16 hex characters",
                ext_pan_id
            )));
        }
    }
    let force = args.bool_or("force", false)?;

    if !context.server.runtime.thread_diagnostics_enabled {
        return Ok(match ext_pan_id {
            Some(_) => Value::Null,
            None => json!([]),
        });
    }

    let Some(ext_pan_id) = ext_pan_id else {
        // The cache as it stands, then a refresh whose results arrive as
        // events. A client opening a Thread panel gets something at once and
        // watches it fill in.
        let cached = context.server.thread_diagnostics.all();
        collect_all(context.server, force).await;
        return Ok(cached.iter().map(thread_diagnostics::to_wire).collect());
    };

    let ext_pan_id = ext_pan_id.to_uppercase();
    if !force {
        if let Some(batch) = context.server.thread_diagnostics.fresh(&ext_pan_id) {
            return Ok(thread_diagnostics::to_wire(&batch));
        }
    }

    let networks = thread_networks(context.server.runtime.mdns_interfaces.as_deref()).await;
    let Some(network) = networks
        .into_iter()
        .find(|network| network.ext_pan_id_hex == ext_pan_id)
    else {
        // Nothing discovered claims this network, so there is nothing to
        // collect from and nothing to cache.
        return Ok(Value::Null);
    };

    let collection = context.server.thread_diagnostics.collection(
        &network,
        commissioner(context.server, &network).await,
        context.server.events.clone(),
        force,
    );
    let batch = collection.first_batch(FIRST_BATCH_WAIT).await;
    Ok(thread_diagnostics::to_wire(&batch))
}

/// Every Thread network a discovered Border Router claims to be on, with the
/// Border Routers claiming it.
async fn thread_networks(interfaces: Option<&[String]>) -> Vec<ThreadNetwork> {
    let instances = match browser::browse(MESHCOP_SERVICE, BROWSE_TIMEOUT, interfaces).await {
        Ok(instances) => instances,
        Err(error) => {
            log::warn!("Could not browse for Thread Border Routers: {}", error);
            return Vec::new();
        }
    };

    // One network usually has several border routers.
    let mut networks: Vec<ThreadNetwork> = Vec::new();
    for instance in instances {
        let Some(ext_pan_id_hex) = instance.txt_hex("xp").map(|hex| hex.to_uppercase()) else {
            continue;
        };
        match networks
            .iter_mut()
            .find(|network| network.ext_pan_id_hex == ext_pan_id_hex)
        {
            Some(network) => {
                if network.name.is_empty() {
                    network.name = instance.txt_str("nn").unwrap_or_default();
                }
                network.border_routers.push(instance);
            }
            None => networks.push(ThreadNetwork {
                ext_pan_id_hex,
                name: instance.txt_str("nn").unwrap_or_default(),
                border_routers: vec![instance],
            }),
        }
    }
    networks.sort_by(|a, b| a.ext_pan_id_hex.cmp(&b.ext_pan_id_hex));
    networks
}

/// This server as a network's commissioner, if it has the network's dataset.
async fn commissioner(context: &ServerContext, network: &ThreadNetwork) -> Option<Commissioner> {
    let credentials = context
        .config
        .commissioner_credentials(&network.ext_pan_id_hex)?;
    let fabric = context.fabric_info().await.ok()?;
    Some(Commissioner {
        credentials,
        name: format!("rs-matter-server {:016X}", fabric.compressed_fabric_id),
    })
}

/// Start a collection for every known network that needs one. No collection is
/// awaited: each announces its batches as it produces them.
async fn collect_all(context: &ServerContext, force: bool) {
    for network in thread_networks(context.runtime.mdns_interfaces.as_deref()).await {
        if !force
            && context
                .thread_diagnostics
                .fresh(&network.ext_pan_id_hex)
                .is_some()
        {
            continue;
        }
        let commissioner = commissioner(context, &network).await;
        let events = context.events.clone();
        let _ = context
            .thread_diagnostics
            .collection(&network, commissioner, events, force);
    }
}

/// Publish `network_topology_updated` whenever the graph actually changes.
///
/// The graph is derived from what the nodes report, so it changes when a node
/// is added or removed, when one comes or goes, and when a poll brings back
/// new Thread or Wi-Fi diagnostics. All of those already announce themselves
/// with a node event, so this watches the event stream rather than asking
/// every publisher to remember the topology as well.
///
/// A client that never issued `get_network_topology` is not sent these, so
/// this is one recomputation per burst of node changes and no traffic at all
/// on a server whose clients do not use the graph.
pub async fn watch_topology(context: Arc<ServerContext>) {
    let events = context.events.subscribe();
    watch(context, events).await
}

/// The loop itself, over a subscription the caller made — so a test can
/// subscribe before it publishes anything and not race the watcher.
async fn watch(context: Arc<ServerContext>, mut events: EventReceiver) {
    let mut published: Option<Value> = None;

    loop {
        match events.recv().await {
            Ok(event) => {
                if !matches!(event.name(), "node_added" | "node_updated" | "node_removed") {
                    continue;
                }
                // A poll publishes a node event per changed attribute, and an
                // interview publishes one per endpoint. Draining what is already
                // queued collapses that burst into a single rebuild — nothing is
                // lost, because the rebuild reads the store rather than the events.
                while events.try_recv().is_ok() {}
            }
            // The bus drops a subscriber that falls behind, and what it missed
            // may have been a node.
            Err(_) => events = context.events.subscribe(),
        }

        let topology = build_topology(&context.nodes.all());
        let shape = topology_shape(&topology);
        if published.as_ref() == Some(&shape) {
            continue;
        }
        published = Some(shape);
        context
            .events
            .publish(Event::network_topology_updated(&topology));
    }
}

/// The part of the graph a client cares about seeing change.
///
/// `collected_at` is the time the graph was built, so it differs on every
/// rebuild; comparing it would make every poll look like a change.
fn topology_shape(topology: &NetworkTopology) -> Value {
    json!({
        "nodes": topology.nodes,
        "connections": topology.connections,
    })
}

/// Build the network graph.
pub async fn get_network_topology(args: &Args, context: CallContext<'_>) -> ApiResult {
    if args.bool_or("refresh", false)? {
        refresh_diagnostics(context).await;
    }
    let topology = build_topology(&context.server.nodes.all());
    Ok(serde_json::to_value(topology).unwrap_or(Value::Null))
}

/// Re-read the diagnostics clusters from every node believed to be reachable.
///
/// Failures are skipped rather than propagated: a partial graph built from the
/// nodes that answered is more useful than an error because one sleepy device
/// did not.
async fn refresh_diagnostics(context: CallContext<'_>) {
    for node in context.server.nodes.all_filtered(true) {
        let paths = [THREAD_DIAGNOSTICS_CLUSTER, WIFI_DIAGNOSTICS_CLUSTER]
            .iter()
            .filter_map(|cluster| parse_path(&format!("0/{}/*", cluster)).ok())
            .map(|path| path.to_attr_path())
            .collect::<Vec<_>>();

        match context
            .server
            .matter
            .read_attributes(node.node_id, paths, false)
            .await
        {
            Ok(attributes) => {
                for (path, value) in attributes {
                    context
                        .server
                        .nodes
                        .set_attribute(node.node_id, &path, value);
                }
            }
            Err(error) => log::debug!(
                "Skipping node {} while refreshing the topology: {}",
                node.node_id,
                error
            ),
        }
    }
    context.server.nodes.save_soon();
}

/// Derive the graph from cached attributes.
pub fn build_topology(nodes: &[MatterNodeData]) -> NetworkTopology {
    let mut graph_nodes: Vec<NetworkTopologyNode> = Vec::new();
    let mut connections: Vec<NetworkTopologyConnection> = Vec::new();

    // Thread nodes are matched to their neighbours by extended address, so
    // index that first.
    let mut by_ext_address: Vec<(String, String)> = Vec::new();
    for node in nodes {
        if let Some(ext) = thread_attribute(node, thread_attr::EXT_ADDRESS).and_then(ext_address) {
            by_ext_address.push((ext, node.node_id.to_string()));
        }
    }

    for node in nodes {
        let id = node.node_id.to_string();
        let thread_role = thread_attribute(node, thread_attr::ROUTING_ROLE).and_then(Value::as_u64);
        let is_thread =
            thread_role.is_some() || thread_attribute(node, thread_attr::EXT_ADDRESS).is_some();
        let bssid = wifi_attribute(node, wifi_attr::BSSID).and_then(format_bssid);

        let network_type = if is_thread {
            "thread"
        } else if bssid.is_some() {
            "wifi"
        } else {
            "unknown"
        };

        graph_nodes.push(NetworkTopologyNode {
            id: id.clone(),
            kind: "matter".into(),
            network_type: network_type.into(),
            node_id: Some(node.node_id),
            role: if is_thread {
                thread_role.map(routing_role)
            } else if bssid.is_some() {
                Some("station".into())
            } else {
                None
            },
            available: Some(node.available),
            is_bridge: Some(node.is_bridge),
            ext_address: thread_attribute(node, thread_attr::EXT_ADDRESS).and_then(ext_address),
            rloc16: thread_attribute(node, thread_attr::RLOC16)
                .and_then(Value::as_u64)
                .map(|value| value as u16),
            ext_pan_id: thread_attribute(node, thread_attr::EXTENDED_PAN_ID)
                .and_then(Value::as_u64)
                .map(|value| format!("{:016X}", value)),
            network_name: thread_attribute(node, thread_attr::NETWORK_NAME)
                .and_then(Value::as_str)
                .map(str::to_string),
            ssid: None,
            bssid: bssid.clone(),
            host_name: None,
            vendor_name: node.vendor_name().map(str::to_string),
            model_name: node.product_name().map(str::to_string),
            last_seen: None,
        });

        // Wi-Fi stations hang off a synthetic access-point node, one per BSSID.
        if let Some(bssid) = bssid {
            let ap_id = format!("ap_{}", bssid.replace(':', ""));
            if !graph_nodes.iter().any(|existing| existing.id == ap_id) {
                graph_nodes.push(NetworkTopologyNode {
                    id: ap_id.clone(),
                    kind: "wifi_ap".into(),
                    network_type: "wifi".into(),
                    node_id: None,
                    role: Some("ap".into()),
                    available: None,
                    is_bridge: None,
                    ext_address: None,
                    rloc16: None,
                    ext_pan_id: None,
                    network_name: Some(bssid.clone()),
                    ssid: None,
                    bssid: Some(bssid.clone()),
                    host_name: None,
                    vendor_name: None,
                    model_name: None,
                    last_seen: None,
                });
            }
            let rssi = wifi_attribute(node, wifi_attr::RSSI)
                .and_then(Value::as_i64)
                .map(|value| value as i16);
            let strength = rssi.map(wifi_strength).unwrap_or("unknown").to_string();
            connections.push(NetworkTopologyConnection {
                source: id.clone(),
                target: ap_id,
                network: "wifi".into(),
                strength: strength.clone(),
                source_to_target: Some(TopologyDirectionInfo {
                    strength,
                    lqi: None,
                    rssi,
                }),
                target_to_source: None,
                via_route_table: None,
                path_cost: None,
            });
        }
    }

    // Thread neighbour links.
    for node in nodes {
        let source = node.node_id.to_string();
        let neighbours = thread_attribute(node, thread_attr::NEIGHBOR_TABLE)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        for neighbour in neighbours {
            let Some(ext_address) = neighbour
                .get(neighbor_tags::EXT_ADDRESS)
                .and_then(ext_address)
            else {
                continue;
            };
            let target = resolve_target(
                &ext_address,
                &by_ext_address,
                &mut graph_nodes,
                neighbour
                    .get(neighbor_tags::RLOC16)
                    .and_then(Value::as_u64)
                    .map(|value| value as u16),
                node,
            );

            let lqi = neighbour
                .get(neighbor_tags::LQI)
                .and_then(Value::as_u64)
                .map(|value| value as u8);
            let rssi = neighbour
                .get(neighbor_tags::AVERAGE_RSSI)
                .and_then(Value::as_i64)
                .map(|value| value as i16);
            let strength = lqi.map(thread_strength).unwrap_or("unknown").to_string();

            merge_connection(
                &mut connections,
                NetworkTopologyConnection {
                    source: source.clone(),
                    target,
                    network: "thread".into(),
                    strength: strength.clone(),
                    source_to_target: Some(TopologyDirectionInfo {
                        strength,
                        lqi,
                        rssi,
                    }),
                    target_to_source: None,
                    via_route_table: None,
                    path_cost: None,
                },
            );
        }

        // Route-table entries fill in links the neighbour table did not report.
        let routes = thread_attribute(node, thread_attr::ROUTE_TABLE)
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for route in routes {
            let Some(ext_address) = route.get(route_tags::EXT_ADDRESS).and_then(ext_address) else {
                continue;
            };
            let target =
                resolve_target(&ext_address, &by_ext_address, &mut graph_nodes, None, node);
            if connections
                .iter()
                .any(|existing| links_same_pair(existing, &source, &target))
            {
                continue;
            }
            let lqi = route
                .get(route_tags::LQI_IN)
                .or_else(|| route.get(route_tags::LQI_OUT))
                .and_then(Value::as_u64)
                .map(|value| value as u8);
            connections.push(NetworkTopologyConnection {
                source: source.clone(),
                target,
                network: "thread".into(),
                strength: lqi.map(thread_strength).unwrap_or("unknown").to_string(),
                source_to_target: None,
                target_to_source: None,
                via_route_table: Some(true),
                path_cost: route
                    .get(route_tags::PATH_COST)
                    .and_then(Value::as_u64)
                    .map(|value| value as u32),
            });
        }
    }

    NetworkTopology {
        collected_at: jiff::Timestamp::now().as_millisecond(),
        nodes: graph_nodes,
        connections,
    }
}

/// Find the graph id for a Thread extended address, inventing a
/// `thread_unknown` node for a neighbour that is not on this fabric.
fn resolve_target(
    ext_address: &str,
    by_ext_address: &[(String, String)],
    graph_nodes: &mut Vec<NetworkTopologyNode>,
    rloc16: Option<u16>,
    observer: &MatterNodeData,
) -> String {
    if let Some((_, node_id)) = by_ext_address
        .iter()
        .find(|(known, _)| known.eq_ignore_ascii_case(ext_address))
    {
        return node_id.clone();
    }

    let id = format!("unknown_{}", ext_address);
    if !graph_nodes.iter().any(|existing| existing.id == id) {
        graph_nodes.push(NetworkTopologyNode {
            id: id.clone(),
            kind: "thread_unknown".into(),
            network_type: "thread".into(),
            node_id: None,
            role: None,
            available: None,
            is_bridge: None,
            ext_address: Some(ext_address.to_string()),
            rloc16,
            // An unknown neighbour is on the same mesh as whoever saw it.
            ext_pan_id: thread_attribute(observer, thread_attr::EXTENDED_PAN_ID)
                .and_then(Value::as_u64)
                .map(|value| format!("{:016X}", value)),
            network_name: thread_attribute(observer, thread_attr::NETWORK_NAME)
                .and_then(Value::as_str)
                .map(str::to_string),
            ssid: None,
            bssid: None,
            host_name: None,
            vendor_name: None,
            model_name: None,
            last_seen: None,
        });
    }
    id
}

/// Thread links are directional and often reported from both ends; fold the
/// second sighting into the first rather than drawing two edges.
fn merge_connection(
    connections: &mut Vec<NetworkTopologyConnection>,
    connection: NetworkTopologyConnection,
) {
    if let Some(existing) = connections
        .iter_mut()
        .find(|existing| links_same_pair(existing, &connection.source, &connection.target))
    {
        if existing.source == connection.source {
            existing.source_to_target = connection.source_to_target;
        } else {
            existing.target_to_source = connection.source_to_target;
        }
        existing.strength = strongest(&existing.strength, &connection.strength).to_string();
        return;
    }
    connections.push(connection);
}

fn links_same_pair(connection: &NetworkTopologyConnection, a: &str, b: &str) -> bool {
    (connection.source == a && connection.target == b)
        || (connection.source == b && connection.target == a)
}

fn strength_rank(strength: &str) -> u8 {
    match strength {
        "strong" => 4,
        "medium" => 3,
        "weak" => 2,
        "none" => 1,
        _ => 0,
    }
}

fn strongest<'a>(a: &'a str, b: &'a str) -> &'a str {
    if strength_rank(a) >= strength_rank(b) {
        a
    } else {
        b
    }
}

/// Thread Link Quality Indicator, 0-3 on OpenThread.
fn thread_strength(lqi: u8) -> &'static str {
    match lqi {
        0 => "none",
        1 => "weak",
        2 => "medium",
        _ => "strong",
    }
}

fn wifi_strength(rssi: i16) -> &'static str {
    match rssi {
        rssi if rssi >= -55 => "strong",
        rssi if rssi >= -67 => "medium",
        rssi if rssi >= -80 => "weak",
        _ => "none",
    }
}

/// ThreadNetworkDiagnostics `RoutingRole`.
fn routing_role(role: u64) -> String {
    match role {
        1 => "unassigned",
        2 => "sleepy_end_device",
        3 => "end_device",
        4 => "reed",
        5 => "router",
        6 => "leader",
        _ => "unassigned",
    }
    .to_string()
}

fn thread_attribute(node: &MatterNodeData, attribute: u32) -> Option<&Value> {
    node.attributes
        .get(&format!("0/{}/{}", THREAD_DIAGNOSTICS_CLUSTER, attribute))
}

fn wifi_attribute(node: &MatterNodeData, attribute: u32) -> Option<&Value> {
    node.attributes
        .get(&format!("0/{}/{}", WIFI_DIAGNOSTICS_CLUSTER, attribute))
}

/// An extended address, which Matter carries as an integer.
fn ext_address(value: &Value) -> Option<String> {
    value.as_u64().map(|address| format!("{:016X}", address))
}

/// BSSIDs are 6-byte octet strings rendered as `AA:BB:CC:DD:EE:FF`.
fn format_bssid(value: &Value) -> Option<String> {
    use base64::engine::general_purpose::STANDARD as BASE64;
    use base64::Engine as _;
    let bytes = BASE64.decode(value.as_str()?).ok()?;
    if bytes.len() != 6 || bytes.iter().all(|byte| *byte == 0) {
        return None;
    }
    Some(
        bytes
            .iter()
            .map(|byte| format!("{:02X}", byte))
            .collect::<Vec<_>>()
            .join(":"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context};
    use futures_lite::future::block_on;

    fn base64(bytes: &[u8]) -> String {
        use base64::engine::general_purpose::STANDARD as BASE64;
        use base64::Engine as _;
        BASE64.encode(bytes)
    }

    fn thread_node(node_id: u64, ext: &[u8; 8], role: u64) -> MatterNodeData {
        let mut node = MatterNodeData::new(node_id, "2026-01-01T00:00:00.000Z".into());
        node.attributes.insert("0/53/1".into(), json!(role));
        node.attributes
            .insert("0/53/2".into(), json!("MyThreadNet"));
        node.attributes
            .insert("0/53/4".into(), json!(0x1122334455667788u64));
        node.attributes
            .insert("0/53/63".into(), json!(u64::from_be_bytes(*ext)));
        node
    }

    /// `collected_at` moves on every rebuild, so a graph compared with it
    /// would look different every time and publish on every poll.
    #[test]
    fn the_compared_shape_ignores_when_it_was_collected() {
        let nodes = [thread_node(1, &[0xAA; 8], 6)];
        let mut early = build_topology(&nodes);
        let mut late = build_topology(&nodes);
        early.collected_at = 1;
        late.collected_at = 2;
        assert_eq!(topology_shape(&early), topology_shape(&late));

        let grown = build_topology(&[nodes[0].clone(), thread_node(2, &[0xBB; 8], 5)]);
        assert_ne!(topology_shape(&early), topology_shape(&grown));
    }

    /// The watcher publishes on a node change, and only when the graph moved.
    #[test]
    fn a_node_change_publishes_the_graph_once() {
        let context = Arc::new(test_context());
        context
            .nodes
            .upsert(crate::storage::StoredNode::new(thread_node(
                1, &[0xAA; 8], 6,
            )));
        // Subscribed before the watcher runs, so nothing is missed either way.
        let watched = context.events.subscribe();
        let seen = context.events.subscribe();

        let driver = async {
            let node = context.nodes.get(1).unwrap();
            context.events.publish(Event::node_updated(&node));

            let mut topologies = 0;
            let mut node_events = 0;
            // Two rounds: the second publishes a node event that changes
            // nothing, so the graph must not be announced again.
            while node_events < 2 {
                let event = seen.recv().await.unwrap();
                match event.name() {
                    "network_topology_updated" => {
                        topologies += 1;
                        assert_eq!(event.payload["data"]["nodes"].as_array().unwrap().len(), 1);
                        // Nothing about the store changed, so this must be
                        // the last one.
                        context.events.publish(Event::node_updated(&node));
                    }
                    "node_updated" => node_events += 1,
                    other => panic!("unexpected event {}", other),
                }
                // Let the watcher run before deciding it published nothing.
                for _ in 0..8 {
                    futures_lite::future::yield_now().await;
                }
            }
            topologies
        };

        let watcher = async {
            watch(context.clone(), watched).await;
            0
        };
        assert_eq!(block_on(futures_lite::future::or(driver, watcher)), 1);
    }

    #[test]
    fn a_watcher_that_fell_behind_carries_on() {
        let context = Arc::new(test_context());
        let watched = context.events.subscribe();
        while context.events.subscriber_count() > 0 {
            context.events.publish(Event::node_removed(9));
        }
        let seen = context.events.subscribe();

        let driver = async {
            for id in [1, 2] {
                let node = thread_node(id, &[id as u8; 8], 6);
                context
                    .nodes
                    .upsert(crate::storage::StoredNode::new(node.clone()));
                context.events.publish(Event::node_added(&node));
                while seen.recv().await.unwrap().name() != "network_topology_updated" {}
            }
        };
        let timeout = async {
            async_io::Timer::after(std::time::Duration::from_secs(5)).await;
            panic!("the graph was not published");
        };
        let watcher = watch(context.clone(), watched);
        block_on(futures_lite::future::or(
            driver,
            futures_lite::future::or(watcher, timeout),
        ));
    }

    #[test]
    fn a_thread_mesh_becomes_nodes_and_edges() {
        let leader_ext = [0xAA; 8];
        let router_ext = [0xBB; 8];
        let mut leader = thread_node(1, &leader_ext, 6);
        leader.attributes.insert(
            "0/53/7".into(),
            json!([{ "0": u64::from_be_bytes(router_ext), "2": 4096, "5": 3, "6": -45 }]),
        );
        let router = thread_node(2, &router_ext, 5);

        let topology = build_topology(&[leader, router]);
        assert_eq!(topology.nodes.len(), 2);
        assert_eq!(topology.nodes[0].role.as_deref(), Some("leader"));
        assert_eq!(topology.nodes[1].role.as_deref(), Some("router"));
        assert_eq!(
            topology.nodes[0].ext_address.as_deref(),
            Some("AAAAAAAAAAAAAAAA")
        );
        assert_eq!(
            topology.nodes[0].ext_pan_id.as_deref(),
            Some("1122334455667788")
        );

        assert_eq!(topology.connections.len(), 1);
        let edge = &topology.connections[0];
        assert_eq!(edge.source, "1");
        assert_eq!(edge.target, "2");
        assert_eq!(edge.strength, "strong");
        assert_eq!(edge.source_to_target.as_ref().unwrap().lqi, Some(3));
        assert_eq!(edge.source_to_target.as_ref().unwrap().rssi, Some(-45));
    }

    #[test]
    fn a_neighbour_off_this_fabric_becomes_an_unknown_node() {
        let mut node = thread_node(1, &[0xAA; 8], 6);
        node.attributes.insert(
            "0/53/7".into(),
            json!([{ "0": u64::from_be_bytes([0xCC; 8]), "5": 1 }]),
        );
        let topology = build_topology(&[node]);
        assert_eq!(topology.nodes.len(), 2);
        let unknown = &topology.nodes[1];
        assert_eq!(unknown.kind, "thread_unknown");
        assert_eq!(unknown.id, "unknown_CCCCCCCCCCCCCCCC");
        assert_eq!(topology.connections[0].strength, "weak");
    }

    #[test]
    fn links_seen_from_both_ends_become_one_edge() {
        let a_ext = [0xAA; 8];
        let b_ext = [0xBB; 8];
        let mut a = thread_node(1, &a_ext, 6);
        a.attributes.insert(
            "0/53/7".into(),
            json!([{ "0": u64::from_be_bytes(b_ext), "5": 2 }]),
        );
        let mut b = thread_node(2, &b_ext, 5);
        b.attributes.insert(
            "0/53/7".into(),
            json!([{ "0": u64::from_be_bytes(a_ext), "5": 3 }]),
        );

        let topology = build_topology(&[a, b]);
        assert_eq!(topology.connections.len(), 1);
        let edge = &topology.connections[0];
        // The summary strength is the strongest direction seen.
        assert_eq!(edge.strength, "strong");
        assert!(edge.source_to_target.is_some());
        assert!(edge.target_to_source.is_some());
    }

    #[test]
    fn wifi_nodes_hang_off_a_synthetic_access_point() {
        let mut node = MatterNodeData::new(7, "2026-01-01T00:00:00.000Z".into());
        node.attributes.insert(
            "0/54/0".into(),
            json!(base64(&[0x11, 0x22, 0x33, 0x44, 0x55, 0x66])),
        );
        node.attributes.insert("0/54/4".into(), json!(-52));

        let topology = build_topology(&[node]);
        assert_eq!(topology.nodes.len(), 2);
        assert_eq!(topology.nodes[0].network_type, "wifi");
        assert_eq!(topology.nodes[0].role.as_deref(), Some("station"));
        assert_eq!(topology.nodes[1].id, "ap_112233445566");
        assert_eq!(topology.nodes[1].kind, "wifi_ap");
        assert_eq!(
            topology.nodes[1].bssid.as_deref(),
            Some("11:22:33:44:55:66")
        );
        assert_eq!(topology.connections[0].strength, "strong");
    }

    #[test]
    fn a_node_with_no_diagnostics_is_still_in_the_graph() {
        let node = MatterNodeData::new(3, "2026-01-01T00:00:00.000Z".into());
        let topology = build_topology(&[node]);
        assert_eq!(topology.nodes.len(), 1);
        assert_eq!(topology.nodes[0].network_type, "unknown");
        assert!(topology.connections.is_empty());
    }

    #[test]
    fn meshcop_answers_map_onto_the_border_router_shape() {
        let mut instance = ServiceInstance {
            instance_name: "OpenThread BorderRouter".into(),
            host_name: Some("Cuisine.local".into()),
            port: Some(49191),
            addresses: vec!["fd00::1".parse().unwrap()],
            ..ServiceInstance::default()
        };
        instance.txt.insert("nn".into(), b"MyThreadNet".to_vec());
        instance.txt.insert(
            "xp".into(),
            vec![0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88],
        );
        instance.txt.insert("xa".into(), vec![0xAA; 8]);
        instance.txt.insert("vn".into(), b"OpenThread".to_vec());

        let entry = border_router(&instance, 1_700_000_000_000);
        let wire = serde_json::to_value(&entry).unwrap();
        assert_eq!(wire["extendedPanIdHex"], json!("1122334455667788"));
        assert_eq!(wire["extAddressHex"], json!("AAAAAAAAAAAAAAAA"));
        assert_eq!(wire["networkName"], json!("MyThreadNet"));
        // The host name is a display label, without the .local suffix.
        assert_eq!(wire["hostname"], json!("Cuisine"));
        assert_eq!(wire["addresses"], json!(["fd00::1"]));
        assert_eq!(wire["sources"], json!(["mdns"]));
        assert_eq!(wire["lastSeen"], json!(1_700_000_000_000i64));
        assert_eq!(wire["vendorName"], json!("OpenThread"));
        // Absent fields are omitted rather than nulled.
        assert!(wire.get("modelName").is_none());
    }

    #[test]
    fn thread_diagnostics_validate_the_ext_pan_id() {
        let context = test_context();
        let args = Args::new(json!({ "ext_pan_id": "xyz" }));
        let error = block_on(get_thread_diagnostics(&args, call(&context))).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(error.details.contains("16 hex characters"));
    }

    /// Turned off, both forms answer the way the reference says they do when
    /// there is nothing to give — and without touching the network.
    #[test]
    fn thread_diagnostics_can_be_turned_off() {
        let mut context = test_context();
        context.runtime.thread_diagnostics_enabled = false;

        let args = Args::new(json!({ "ext_pan_id": "1122334455667788" }));
        assert_eq!(
            block_on(get_thread_diagnostics(&args, call(&context))).unwrap(),
            Value::Null
        );
        assert_eq!(
            block_on(get_thread_diagnostics(&Args::default(), call(&context))).unwrap(),
            json!([])
        );
    }

    use crate::protocol::model::{
        ThreadDiagnosticsBatch, ThreadDiagnosticsPartial, ThreadDiagnosticsSource,
    };

    fn batch(
        ext_pan_id: &str,
        partial: Option<ThreadDiagnosticsPartial>,
    ) -> ThreadDiagnosticsBatch {
        ThreadDiagnosticsBatch {
            ext_pan_id_hex: ext_pan_id.to_string(),
            network_name: "MyThreadNet".into(),
            collected_at: jiff::Timestamp::now().as_millisecond(),
            source: ThreadDiagnosticsSource::None,
            nodes: Vec::new(),
            partial_reason: partial,
        }
    }

    /// A complete batch is reused; an incomplete one is not, however recent.
    /// Every reason a batch is partial is something that can stop being true,
    /// and answering with a stale failure is worse than collecting again.
    #[test]
    fn only_a_complete_batch_is_a_cache_hit() {
        let context = test_context();
        let id = "1122334455667788";

        context
            .thread_diagnostics
            .store(batch(id, Some(ThreadDiagnosticsPartial::NoCredentials)));
        assert!(context.thread_diagnostics.fresh(id).is_none());
        // ...but it is still what the no-argument form reports.
        assert_eq!(context.thread_diagnostics.all().len(), 1);

        context.thread_diagnostics.store(batch(id, None));
        assert!(context.thread_diagnostics.fresh(id).is_some());
    }

    #[test]
    fn a_batch_older_than_the_ttl_is_collected_again() {
        let context = test_context();
        let id = "1122334455667788";
        let mut old = batch(id, None);
        old.collected_at -= 3_600_001;
        context.thread_diagnostics.store(old);

        assert!(context.thread_diagnostics.fresh(id).is_none());
    }

    /// The batch a network with no way in produces: named, empty, and honest
    /// about why.
    #[test]
    fn a_network_with_no_credentials_reports_that() {
        let context = test_context();
        let network = ThreadNetwork {
            ext_pan_id_hex: "1122334455667788".to_string(),
            name: "MyThreadNet".to_string(),
            border_routers: Vec::new(),
        };
        let events = context.events.subscribe();

        let collection =
            context
                .thread_diagnostics
                .collection(&network, None, context.events.clone(), false);
        let batch = block_on(collection.first_batch(FIRST_BATCH_WAIT));
        assert_eq!(batch.ext_pan_id_hex, "1122334455667788");
        assert_eq!(batch.network_name, "MyThreadNet");
        assert_eq!(batch.source, ThreadDiagnosticsSource::None);
        assert!(batch.nodes.is_empty());
        assert_eq!(
            batch.partial_reason,
            Some(ThreadDiagnosticsPartial::NoCredentials)
        );

        // Announced as well as answered, so a client watching the panel sees
        // it without asking again.
        let event = events.try_recv().expect("an event");
        assert_eq!(event.name(), "thread_diagnostics_updated");
        assert_eq!(
            event.payload["data"]["extPanIdHex"],
            json!("1122334455667788")
        );
        assert_eq!(event.payload["data"]["source"], json!("none"));
        assert_eq!(
            event.payload["data"]["partialReason"],
            json!("no_credentials")
        );
        assert_eq!(event.payload["data"]["nodes"], json!([]));
    }

    #[test]
    fn wifi_and_thread_strengths_follow_the_documented_buckets() {
        assert_eq!(thread_strength(0), "none");
        assert_eq!(thread_strength(1), "weak");
        assert_eq!(thread_strength(2), "medium");
        assert_eq!(thread_strength(3), "strong");
        assert_eq!(wifi_strength(-40), "strong");
        assert_eq!(wifi_strength(-65), "medium");
        assert_eq!(wifi_strength(-75), "weak");
        assert_eq!(wifi_strength(-95), "none");
    }
}
