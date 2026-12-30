//! A node's answer to a Thread diagnostics request, which is a TLV sequence.
//!
//! The types and layouts are the Thread specification's, as OpenThread writes
//! them (`src/core/thread/net_diag_tlvs.hpp`).

use crate::hex;
use crate::protocol::model::{
    ThreadChildTableEntry, ThreadConnectivity, ThreadDiagnosticsNode, ThreadLeaderData,
    ThreadMacCounters, ThreadMleCounters, ThreadMode, ThreadRoute64, ThreadRoute64Entry,
    ThreadUnknownTlv,
};
use crate::storage::thread_dataset::tlvs;

const EXT_ADDRESS: u8 = 0;
const RLOC16: u8 = 1;
const MODE: u8 = 2;
const TIMEOUT: u8 = 3;
const CONNECTIVITY: u8 = 4;
const ROUTE64: u8 = 5;
const LEADER_DATA: u8 = 6;
const IPV6_ADDRESSES: u8 = 8;
const MAC_COUNTERS: u8 = 9;
const BATTERY_LEVEL: u8 = 14;
const SUPPLY_VOLTAGE: u8 = 15;
const CHILD_TABLE: u8 = 16;
pub const TYPE_LIST: u8 = 18;
const MAX_CHILD_TIMEOUT: u8 = 19;
const EUI64: u8 = 23;
const VERSION: u8 = 24;
const VENDOR_NAME: u8 = 25;
const VENDOR_MODEL: u8 = 26;
const VENDOR_SW_VERSION: u8 = 27;
const THREAD_STACK_VERSION: u8 = 28;
const MLE_COUNTERS: u8 = 34;

/// What a node is asked for, which is the reference's own set. It leaves out the
/// Network Data: a border router forwards an answer in one DTLS record, of 768
/// bytes at most in OpenThread, and drops one that does not fit.
pub const REQUESTED: &[u8] = &[
    EXT_ADDRESS,
    RLOC16,
    MODE,
    CONNECTIVITY,
    ROUTE64,
    LEADER_DATA,
    IPV6_ADDRESSES,
    CHILD_TABLE,
    VERSION,
    VENDOR_NAME,
    VENDOR_MODEL,
    VENDOR_SW_VERSION,
    TIMEOUT,
    MAC_COUNTERS,
    MLE_COUNTERS,
    BATTERY_LEVEL,
    SUPPLY_VOLTAGE,
    MAX_CHILD_TIMEOUT,
    EUI64,
    THREAD_STACK_VERSION,
];

const MAX_ROUTER_ID: u8 = 62;

/// Read an answer. A value of the wrong size costs its own field only; `None` is
/// an answer whose framing is broken.
pub fn decode(answer: &[u8]) -> Option<ThreadDiagnosticsNode> {
    let mut node = ThreadDiagnosticsNode::default();
    let mut unknown = Vec::new();
    for (tlv_type, value) in tlvs(answer)? {
        match tlv_type {
            EXT_ADDRESS => node.ext_mac_address = fixed::<8>(value).map(|id| hex::encode(&id)),
            RLOC16 => node.rloc16 = fixed(value).map(u16::from_be_bytes),
            MODE => node.mode = fixed(value).map(|[flags]| mode(flags)),
            TIMEOUT => node.timeout = fixed(value).map(u32::from_be_bytes),
            CONNECTIVITY => node.connectivity = connectivity(value),
            ROUTE64 => node.route64 = route64(value),
            LEADER_DATA => node.leader_data = leader_data(value),
            IPV6_ADDRESSES => node.ipv6_addresses = entries::<16, _>(value, |id| hex::encode(&id)),
            MAC_COUNTERS => node.mac_counters = mac_counters(value),
            BATTERY_LEVEL => node.battery_level = fixed(value).map(u8::from_be_bytes),
            SUPPLY_VOLTAGE => node.supply_voltage = fixed(value).map(u16::from_be_bytes),
            CHILD_TABLE => node.child_table = entries(value, child),
            MAX_CHILD_TIMEOUT => node.max_child_timeout = fixed(value).map(u32::from_be_bytes),
            EUI64 => node.eui64 = fixed::<8>(value).map(|id| hex::encode(&id)),
            VERSION => node.version = fixed(value).map(u16::from_be_bytes),
            VENDOR_NAME => node.vendor_name = text(value),
            VENDOR_MODEL => node.vendor_model = text(value),
            VENDOR_SW_VERSION => node.vendor_sw_version = text(value),
            THREAD_STACK_VERSION => node.thread_stack_version = text(value),
            MLE_COUNTERS => node.mle_counters = mle_counters(value),
            _ => unknown.push(ThreadUnknownTlv {
                tlv_type,
                value: hex::encode(value),
            }),
        }
    }
    node.unknown = (!unknown.is_empty()).then_some(unknown);
    Some(node)
}

fn fixed<const N: usize>(value: &[u8]) -> Option<[u8; N]> {
    value.try_into().ok()
}

fn entries<const N: usize, T>(value: &[u8], read: impl Fn([u8; N]) -> T) -> Option<Vec<T>> {
    let (entries, rest) = value.as_chunks::<N>();
    rest.is_empty()
        .then(|| entries.iter().map(|entry| read(*entry)).collect())
}

fn text(value: &[u8]) -> Option<String> {
    std::str::from_utf8(value).ok().map(str::to_string)
}

fn mode(flags: u8) -> ThreadMode {
    ThreadMode {
        rx_on_when_idle: flags & 0b1000 != 0,
        ftd: flags & 0b0010 != 0,
        full_network_data: flags & 0b0001 != 0,
    }
}

/// The two values for sleepy children are optional; the defaults are the
/// specification's.
fn connectivity(value: &[u8]) -> Option<ThreadConnectivity> {
    let (required, optional) = value.split_first_chunk::<7>()?;
    let (sed_buffer_size, sed_datagram_count) = match optional {
        [] => (1280, 1),
        [high, low, count] => (u16::from_be_bytes([*high, *low]), *count),
        _ => return None,
    };
    let [flags, link_quality3, link_quality2, link_quality1, leader_cost, id_sequence, active_routers] =
        *required;
    Some(ThreadConnectivity {
        parent_priority: match flags >> 6 {
            0b01 => 1,
            0b11 => -1,
            _ => 0,
        },
        link_quality3,
        link_quality2,
        link_quality1,
        leader_cost,
        id_sequence,
        active_routers,
        sed_buffer_size,
        sed_datagram_count,
    })
}

/// A mask of the router ids in use, the lowest first, then one byte for each.
fn route64(value: &[u8]) -> Option<ThreadRoute64> {
    let (id_sequence, value) = value.split_first()?;
    let (mask, routes) = value.split_first_chunk::<8>()?;
    let mask = u64::from_be_bytes(*mask);
    let ids: Vec<u8> = (0..=MAX_ROUTER_ID)
        .filter(|id| mask >> (63 - id) & 1 == 1)
        .collect();
    (ids.len() == routes.len()).then(|| ThreadRoute64 {
        id_sequence: *id_sequence,
        entries: ids
            .into_iter()
            .zip(routes)
            .map(|(router_id, route)| ThreadRoute64Entry {
                router_id,
                link_quality_out: route >> 6,
                link_quality_in: route >> 4 & 0b11,
                route_cost: route & 0b1111,
            })
            .collect(),
    })
}

fn leader_data(value: &[u8]) -> Option<ThreadLeaderData> {
    let [a, b, c, d, weighting, data_version, stable_data_version, leader_router_id] =
        fixed(value)?;
    Some(ThreadLeaderData {
        partition_id: u32::from_be_bytes([a, b, c, d]),
        weighting,
        data_version,
        stable_data_version,
        leader_router_id,
    })
}

fn mac_counters(value: &[u8]) -> Option<ThreadMacCounters> {
    let counters: [u32; 9] = entries(value, u32::from_be_bytes)?.try_into().ok()?;
    Some(ThreadMacCounters {
        if_in_unknown_protos: counters[0],
        if_in_errors: counters[1],
        if_out_errors: counters[2],
        if_in_ucast_pkts: counters[3],
        if_in_broadcast_pkts: counters[4],
        if_in_discards: counters[5],
        if_out_ucast_pkts: counters[6],
        if_out_broadcast_pkts: counters[7],
        if_out_discards: counters[8],
    })
}

/// Five bits of timeout exponent, two of link quality and nine of child id, then
/// the mode. The timeout is `2^(exponent - 4)` seconds.
fn child([high, low, flags]: [u8; 3]) -> ThreadChildTableEntry {
    let word = u16::from_be_bytes([high, low]);
    let timeout_exponent = (word >> 11) as u8;
    ThreadChildTableEntry {
        timeout_exponent,
        timeout_seconds: 1 << (timeout_exponent.max(4) - 4),
        incoming_link_quality: (word >> 9 & 0b11) as u8,
        child_id: word & 0x1ff,
        mode: mode(flags),
    }
}

fn mle_counters(value: &[u8]) -> Option<ThreadMleCounters> {
    let (counts, times) = value.split_at_checked(18)?;
    let counts: [u16; 9] = entries(counts, u16::from_be_bytes)?.try_into().ok()?;
    let times: [u64; 6] = entries(times, u64::from_be_bytes)?.try_into().ok()?;
    Some(ThreadMleCounters {
        disabled_role: counts[0],
        detached_role: counts[1],
        child_role: counts[2],
        router_role: counts[3],
        leader_role: counts[4],
        attach_attempts: counts[5],
        partition_id_changes: counts[6],
        better_partition_attach_attempts: counts[7],
        parent_changes: counts[8],
        tracked_time: times[0],
        disabled_time: times[1],
        detached_time: times[2],
        child_time: times[3],
        router_time: times[4],
        leader_time: times[5],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// What `otbr-agent` 7c7c3bb answered as the leader of three routers, with
    /// one child.
    const LEADER: &str = "00086634d1c768d4d46001028c0002010f040a00020000003f03050001050c3f\
        0000002010010000f101f106086805f34640062823070d080b09028c000b0288eb0801000850fdce9937\
        33326638000000fffe00fc33fdce993733326638000000fffe00fc00fdce993733326638000000fffe00\
        8c00fdce99373332663837ea47f325c960acfe800000000000006434d1c768d4d4600924000000000000\
        0000000000000000001200000027000000000000000c0000001c00000000100366030c1304000000f017\
        0818b430000000000118020005190353696d1a0553696d42521b001c354f50454e5448524541442f6661\
        39373637632d64697274793b20504f5349583b2044656320333020323032362030393a30363a30322242\
        000000010000000000010001000100000000000000000001e32d000000000000011a0000000000003859\
        00000000000000000000000000000000000000000001a9ba";

    #[test]
    fn a_real_answer_is_read_whole() {
        let node = decode(&hex::decode(LEADER).unwrap()).unwrap();
        let node = serde_json::to_value(node).unwrap();
        assert_eq!(node["extMacAddress"], json!("6634D1C768D4D460"));
        assert_eq!(node["rloc16"], json!(0x8c00));
        assert_eq!(
            node["mode"],
            json!({ "rxOnWhenIdle": true, "ftd": true, "fullNetworkData": true })
        );
        assert_eq!(node["connectivity"]["linkQuality3"], json!(2));
        assert_eq!(node["connectivity"]["activeRouters"], json!(3));
        assert_eq!(node["connectivity"]["sedBufferSize"], json!(1280));
        assert_eq!(
            node["route64"]["entries"],
            json!([
                { "routerId": 26, "linkQualityIn": 3, "linkQualityOut": 3, "routeCost": 1 },
                { "routerId": 35, "linkQualityIn": 0, "linkQualityOut": 0, "routeCost": 1 },
                { "routerId": 47, "linkQualityIn": 3, "linkQualityOut": 3, "routeCost": 1 }
            ])
        );
        assert_eq!(node["leaderData"]["leaderRouterId"], json!(35));
        assert_eq!(node["ipv6Addresses"].as_array().unwrap().len(), 5);
        assert_eq!(node["macCounters"]["ifInUcastPkts"], json!(18));
        assert_eq!(node["macCounters"]["ifOutBroadcastPkts"], json!(28));
        assert_eq!(
            node["childTable"],
            json!([{
                "timeoutExponent": 12,
                "timeoutSeconds": 256,
                "incomingLinkQuality": 3,
                "childId": 3,
                "mode": { "rxOnWhenIdle": true, "ftd": false, "fullNetworkData": false }
            }])
        );
        assert_eq!(node["maxChildTimeout"], json!(240));
        assert_eq!(node["eui64"], json!("18B4300000000001"));
        assert_eq!(node["version"], json!(5));
        assert_eq!(node["vendorName"], json!("Sim"));
        assert_eq!(node["vendorModel"], json!("SimBR"));
        assert_eq!(node["mleCounters"]["leaderRole"], json!(1));
        assert_eq!(node["mleCounters"]["trackedTime"], json!(123_693));
        assert_eq!(node["mleCounters"]["leaderTime"], json!(108_986));
        // The Network Data, which is not asked for.
        assert_eq!(node["unknown"][0]["type"], json!(7));
    }

    #[test]
    fn a_value_of_the_wrong_size_costs_only_its_field() {
        let answer = [
            &[RLOC16, 2, 0x8c, 0x03][..],
            &[MODE, 2, 1, 1],
            &[ROUTE64, 9, 1, 0x80, 0, 0, 0, 0, 0, 0, 0],
            &[CHILD_TABLE, 2, 1, 1],
            &[CONNECTIVITY, 7, 0xc0, 1, 2, 3, 4, 5, 6],
        ]
        .concat();
        let node = decode(&answer).unwrap();
        assert_eq!(node.rloc16, Some(0x8c03));
        assert!(node.mode.is_none());
        assert!(node.route64.is_none(), "a router with no route");
        assert!(node.child_table.is_none());
        let connectivity = node.connectivity.unwrap();
        assert_eq!(connectivity.parent_priority, -1);
        assert_eq!(connectivity.sed_buffer_size, 1280);

        assert!(decode(&[RLOC16, 2, 0x8c]).is_none());
    }
}
