//! The commissioned-node store.
//!
//! Nodes are held in the exact shape they go on the wire, plus a small sidecar
//! of controller-only data (last known addresses) that must never leak into a
//! `MatterNodeData` response. Keeping the split explicit is what stops the
//! internal fields from drifting onto the protocol.
//!
//! Two ways to persist. `save` writes now, for the changes that are rare and
//! must not be lost — a node commissioned or removed, an import. `save_soon`
//! coalesces, for the changes that arrive in bursts: every subscription report
//! that moves an attribute used to serialise and fsync the whole store, some
//! 4 ms per report on a Pi's SD card and growing with node count, and a busy
//! fabric reports far more often than that is worth. A writer thread folds
//! everything that changed within a few minutes into one write, and the store
//! is flushed on the way out so nothing pending is lost to a clean shutdown.
//!
//! So `save_soon` is only for what the devices hold and are read for again
//! after a restart: attribute values, reachability, addresses.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::model::{AttributesData, MatterNodeData};

/// A node plus controller-only bookkeeping.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredNode {
    pub data: MatterNodeData,
    /// Last known operational addresses, used by `get_node_ip_addresses` with
    /// `prefer_cache` and as a commissioning fallback.
    #[serde(default)]
    pub ip_addresses: Vec<String>,
    /// The fabric slot *the device* assigned to this controller, recorded at
    /// commissioning. Removing ourselves from the node needs it, and an
    /// offline node cannot be asked for it.
    #[serde(default)]
    pub device_fabric_index: Option<u8>,
}

impl StoredNode {
    pub fn new(data: MatterNodeData) -> Self {
        Self {
            data,
            ip_addresses: Vec::new(),
            device_fabric_index: None,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Snapshot {
    #[serde(default)]
    nodes: Vec<StoredNode>,
}

/// How often coalesced writes go to disk at most. Each one rewrites the whole
/// store, which every couple of seconds is gigabytes a day on an SD card.
const WRITE_INTERVAL: Duration = Duration::from_secs(300);
/// How long the writer thread waits for more work before it stands down; a
/// quiet fabric should not keep a thread for nothing.
const WRITER_IDLE: Duration = Duration::from_secs(60);

/// What the writer thread and `save_soon` agree about.
#[derive(Default)]
struct WriterState {
    /// Changes not yet on disk.
    dirty: bool,
    /// Whether a writer thread is alive to take them.
    running: bool,
    /// When the store was last written, by anyone.
    last_write: Option<Instant>,
}

/// Thread-safe, optionally file-backed node store.
pub struct NodeStore {
    nodes: Mutex<BTreeMap<u64, StoredNode>>,
    path: Option<PathBuf>,
    /// Held for a whole save: two at once would share the temporary file, and
    /// the older snapshot could land last.
    saving: Mutex<()>,
    writer: Mutex<WriterState>,
    wake: Condvar,
    /// How many times the file has been written, for tests and diagnostics.
    writes: AtomicUsize,
    write_interval: Duration,
}

impl Default for NodeStore {
    fn default() -> Self {
        Self {
            nodes: Mutex::default(),
            path: None,
            saving: Mutex::default(),
            writer: Mutex::default(),
            wake: Condvar::new(),
            writes: AtomicUsize::new(0),
            write_interval: WRITE_INTERVAL,
        }
    }
}

impl NodeStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Load a snapshot. A missing file is an empty store; a malformed one is
    /// reported rather than silently discarded, because losing the node list
    /// means every device has to be re-commissioned.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let nodes = if path.exists() {
            let bytes = std::fs::read(&path)
                .with_context(|| format!("reading node state {}", path.display()))?;
            let mut json = serde_json::Deserializer::from_slice(&bytes);
            // A device's value may nest deeper than serde_json reads by default,
            // which it does not check when writing.
            json.disable_recursion_limit();
            let snapshot = Snapshot::deserialize(&mut json)
                .and_then(|snapshot| json.end().map(|()| snapshot))
                .with_context(|| format!("parsing node state {}", path.display()))?;
            snapshot
                .nodes
                .into_iter()
                .map(|node| (node.data.node_id, node))
                .collect()
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            nodes: Mutex::new(nodes),
            path: Some(path),
            saving: Mutex::default(),
            // Loading counts as a write, so the first burst after startup is
            // folded like any other rather than written the moment it starts.
            writer: Mutex::new(WriterState {
                last_write: Some(Instant::now()),
                ..WriterState::default()
            }),
            wake: Condvar::new(),
            writes: AtomicUsize::new(0),
            write_interval: WRITE_INTERVAL,
        })
    }

    /// Write the snapshot now, through a temporary file so an interrupted
    /// write cannot truncate the existing state.
    ///
    /// For changes that are rare and must not be lost. A change that arrives
    /// in bursts goes through `save_soon` instead. If the write fails, the
    /// changes stay pending for the next save or `flush`.
    pub fn save(&self) -> Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let _saving = self.saving.lock().unwrap();
        // Taken before the snapshot: a change made while the file is being
        // written stays dirty and is written next time.
        {
            let mut writer = self.writer.lock().unwrap();
            writer.dirty = false;
            writer.last_write = Some(Instant::now());
        }
        let written = self.write_snapshot(path);
        if written.is_err() {
            self.writer.lock().unwrap().dirty = true;
        }
        written
    }

    fn write_snapshot(&self, path: &Path) -> Result<()> {
        let snapshot = Snapshot {
            nodes: self.nodes.lock().unwrap().values().cloned().collect(),
        };
        super::private::write_private(path, &serde_json::to_vec_pretty(&snapshot)?)
            .with_context(|| format!("writing node state {}", path.display()))?;
        self.writes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Write the snapshot soon: within `WRITE_INTERVAL` of the last write,
    /// folded together with everything else that changes before then.
    ///
    /// Returns at once. A failure to write is logged by the writer thread,
    /// which is the only place it can be noticed; the caller has nothing to
    /// do about it either way.
    pub fn save_soon(self: &Arc<Self>) {
        if self.path.is_none() {
            return;
        }
        let mut writer = self.writer.lock().unwrap();
        writer.dirty = true;
        if !writer.running {
            writer.running = true;
            let store = Arc::downgrade(self);
            thread::Builder::new()
                .name("node-store-writer".into())
                .spawn(move || writer_loop(store))
                .expect("spawning the node store writer");
        }
        self.wake.notify_one();
    }

    /// Write anything `save_soon` has not written yet. For shutdown.
    pub fn flush(&self) -> Result<()> {
        if self.writer.lock().unwrap().dirty {
            self.save()?;
        }
        Ok(())
    }

    /// Whether `save_soon` has changes it has not written yet.
    pub fn is_dirty(&self) -> bool {
        self.writer.lock().unwrap().dirty
    }

    /// How many times the file has been written.
    pub fn write_count(&self) -> usize {
        self.writes.load(Ordering::Relaxed)
    }

    pub fn len(&self) -> usize {
        self.nodes.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, node_id: u64) -> bool {
        self.nodes.lock().unwrap().contains_key(&node_id)
    }

    pub fn get(&self, node_id: u64) -> Option<MatterNodeData> {
        self.nodes
            .lock()
            .unwrap()
            .get(&node_id)
            .map(|node| node.data.clone())
    }

    pub fn get_stored(&self, node_id: u64) -> Option<StoredNode> {
        self.nodes.lock().unwrap().get(&node_id).cloned()
    }

    /// All nodes, ordered by node id so responses are stable across calls.
    pub fn all(&self) -> Vec<MatterNodeData> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .map(|node| node.data.clone())
            .collect()
    }

    pub fn all_filtered(&self, only_available: bool) -> Vec<MatterNodeData> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .filter(|node| !only_available || node.data.available)
            .map(|node| node.data.clone())
            .collect()
    }

    /// Every node with a device behind it, and whether it is available.
    pub fn devices(&self) -> Vec<(u64, bool)> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .filter(|node| !node.data.is_test_node())
            .map(|node| (node.data.node_id, node.data.available))
            .collect()
    }

    pub fn highest_node_id(&self) -> Option<u64> {
        self.nodes
            .lock()
            .unwrap()
            .keys()
            .rev()
            .find(|id| **id < crate::protocol::model::TEST_NODE_START)
            .copied()
    }

    /// Whether this node has never been read from.
    ///
    /// True for a node adopted from another server: it is known to be on the
    /// fabric, but nothing has been read off the device yet. The first
    /// successful poll of such a node is its interview, not an update.
    pub fn awaiting_first_interview(&self, node_id: u64) -> bool {
        self.nodes
            .lock()
            .unwrap()
            .get(&node_id)
            .map(|node| node.data.attributes.is_empty() && node.data.interview_version == 0)
            .unwrap_or(false)
    }

    pub fn upsert(&self, node: StoredNode) {
        self.nodes.lock().unwrap().insert(node.data.node_id, node);
    }

    pub fn remove(&self, node_id: u64) -> bool {
        self.nodes.lock().unwrap().remove(&node_id).is_some()
    }

    /// Record availability, reporting whether it actually changed so callers
    /// only emit an event on a real transition.
    pub fn set_available(&self, node_id: u64, available: bool) -> Option<(MatterNodeData, bool)> {
        let mut nodes = self.nodes.lock().unwrap();
        let node = nodes.get_mut(&node_id)?;
        let changed = node.data.available != available;
        node.data.available = available;
        Some((node.data.clone(), changed))
    }

    pub fn set_ip_addresses(&self, node_id: u64, addresses: Vec<String>) {
        if let Some(node) = self.nodes.lock().unwrap().get_mut(&node_id) {
            node.ip_addresses = addresses;
        }
    }

    pub fn ip_addresses(&self, node_id: u64) -> Vec<String> {
        self.nodes
            .lock()
            .unwrap()
            .get(&node_id)
            .map(|node| node.ip_addresses.clone())
            .unwrap_or_default()
    }

    /// Merge interview results, reporting which individual attributes changed
    /// and which endpoints appeared or disappeared. The caller turns those into
    /// `attribute_updated` / `endpoint_added` / `endpoint_removed` events.
    pub fn apply_interview(
        &self,
        node_id: u64,
        attributes: AttributesData,
        interviewed_at: String,
    ) -> Option<InterviewDiff> {
        let mut nodes = self.nodes.lock().unwrap();
        let node = nodes.get_mut(&node_id)?;

        let endpoints_before = node.data.endpoints();
        let mut changed = Vec::new();
        for (path, value) in &attributes {
            if node.data.attributes.get(path) != Some(value) {
                changed.push((path.clone(), value.clone()));
            }
        }
        node.data.attributes = attributes;
        node.data.last_interview = interviewed_at;
        node.data.interview_version += 1;
        node.data.available = true;
        node.data.is_bridge = detect_bridge(&node.data.attributes);
        node.data.matter_version = detect_matter_version(&node.data.attributes);

        let endpoints_after = node.data.endpoints();
        let endpoints_added: Vec<u16> = endpoints_after
            .iter()
            .filter(|endpoint| !endpoints_before.contains(endpoint))
            .copied()
            .collect();
        let endpoints_removed: Vec<u16> = endpoints_before
            .iter()
            .filter(|endpoint| !endpoints_after.contains(endpoint))
            .copied()
            .collect();

        Some(InterviewDiff {
            node: node.data.clone(),
            changed_attributes: changed,
            endpoints_added,
            endpoints_removed,
        })
    }

    /// Merge fresh attribute values without treating them as an interview.
    ///
    /// Polling produces the same diff an interview does, but must not bump
    /// `interview_version` or `last_interview`: those describe an explicit
    /// re-interview, and clients use them to decide whether to rebuild their
    /// view of the node.
    ///
    /// `coverage` decides what an *absent* path means, and getting it wrong is
    /// not a subtle failure — see [`Coverage`].
    pub fn merge_attributes(
        &self,
        node_id: u64,
        mut attributes: AttributesData,
        coverage: Coverage,
    ) -> Option<InterviewDiff> {
        let mut nodes = self.nodes.lock().unwrap();
        let node = nodes.get_mut(&node_id)?;

        let endpoints_before = node.data.endpoints();
        let gone = match coverage {
            Coverage::Complete => BTreeSet::new(),
            Coverage::Partial => endpoints_dropped(&node.data.attributes, &attributes),
        };
        let remains = |path: &str| !endpoint_of(path).is_some_and(|id| gone.contains(&id));
        attributes.retain(|path, _| remains(path));
        let mut changed = Vec::new();
        for (path, value) in &attributes {
            if node.data.attributes.get(path) != Some(value) {
                changed.push((path.clone(), value.clone()));
            }
        }
        match coverage {
            Coverage::Complete => node.data.attributes = attributes,
            Coverage::Partial => {
                node.data.attributes.retain(|path, _| remains(path));
                node.data.attributes.extend(attributes);
            }
        }
        node.data.is_bridge = detect_bridge(&node.data.attributes);
        node.data.matter_version = detect_matter_version(&node.data.attributes);

        let endpoints_after = node.data.endpoints();
        Some(InterviewDiff {
            endpoints_added: endpoints_after
                .iter()
                .filter(|endpoint| !endpoints_before.contains(endpoint))
                .copied()
                .collect(),
            endpoints_removed: endpoints_before
                .iter()
                .filter(|endpoint| !endpoints_after.contains(endpoint))
                .copied()
                .collect(),
            node: node.data.clone(),
            changed_attributes: changed,
        })
    }

    pub fn attribute(&self, node_id: u64, path: &str) -> Option<Value> {
        let nodes = self.nodes.lock().unwrap();
        nodes.get(&node_id)?.data.attributes.get(path).cloned()
    }

    /// Record a single attribute value, reporting the node only when the value
    /// actually changed.
    pub fn set_attribute(&self, node_id: u64, path: &str, value: Value) -> Option<MatterNodeData> {
        let mut nodes = self.nodes.lock().unwrap();
        let node = nodes.get_mut(&node_id)?;
        if node.data.attributes.get(path) == Some(&value) {
            return None;
        }
        node.data.attributes.insert(path.to_string(), value);
        Some(node.data.clone())
    }
}

/// Whether a set of attribute values is everything the node has, or only what
/// just changed.
///
/// The distinction is the whole meaning of an absent path. A poll is a
/// wildcard read, so a path it does not carry is a path the node no longer
/// has. A subscription report carries only what changed, so a path it does
/// not carry says nothing at all.
///
/// Reading one as the other is destructive rather than merely inaccurate:
/// applying a device's first report as though it were complete empties the
/// store down to the handful of attributes that happened to change, and
/// announces every endpoint that reported nothing — endpoint 0 included — as
/// removed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coverage {
    /// Every attribute the node has. An absent path is a removal.
    Complete,
    /// Only what changed. An absent path means nothing, but an endpoint the node
    /// has taken off its PartsList is gone.
    Partial,
}

/// What changed when interview results were merged.
#[derive(Clone, Debug)]
pub struct InterviewDiff {
    pub node: MatterNodeData,
    pub changed_attributes: Vec<(String, Value)>,
    pub endpoints_added: Vec<u16>,
    pub endpoints_removed: Vec<u16>,
}

/// The writer thread: write when dirty, no more often than `WRITE_INTERVAL`,
/// and stand down after `WRITER_IDLE` with nothing to do.
///
/// Holds the store weakly, so it never keeps one alive; a store dropped with
/// changes pending writes them itself, in `Drop`.
fn writer_loop(weak_store: Weak<NodeStore>) {
    loop {
        let Some(store) = weak_store.upgrade() else {
            return;
        };
        let mut writer = store.writer.lock().unwrap();
        while !writer.dirty {
            let (guard, waited) = store.wake.wait_timeout(writer, WRITER_IDLE).unwrap();
            writer = guard;
            if waited.timed_out() && !writer.dirty {
                writer.running = false;
                return;
            }
        }
        // Not sooner than the interval after the last write, whoever wrote.
        let due = writer
            .last_write
            .map(|last| last + store.write_interval)
            .unwrap_or_else(Instant::now);
        drop(writer);
        // Do not keep the store alive while waiting for the write interval.
        // If its owner drops it here, NodeStore::drop flushes the pending
        // changes and this worker exits when it next tries to upgrade.
        drop(store);
        let now = Instant::now();
        if due > now {
            thread::sleep(due - now);
        }
        let Some(store) = weak_store.upgrade() else {
            return;
        };
        if let Err(error) = store.save() {
            log::warn!("Could not persist node state: {}", error);
        }
    }
}

impl Drop for NodeStore {
    /// Nothing pending survives the store going away except by being written
    /// here; the writer thread only ever borrows it.
    fn drop(&mut self) {
        if self.writer.lock().unwrap().dirty {
            if let Err(error) = self.save() {
                log::warn!("Could not persist node state on the way out: {}", error);
            }
        }
    }
}

fn endpoint_of(path: &str) -> Option<u64> {
    path.split('/').next()?.parse().ok()
}

/// The endpoints that were on a node's PartsList and are not on the one it now
/// reports. That of endpoint 0 names every endpoint, however deeply nested.
///
/// An endpoint that never was on the list is left alone: the node has it, and
/// its list is wrong.
fn endpoints_dropped(known: &AttributesData, reported: &AttributesData) -> BTreeSet<u64> {
    const PARTS_LIST: &str = "0/29/3";
    let parts = |attributes: &AttributesData| -> Option<BTreeSet<u64>> {
        let list = attributes.get(PARTS_LIST)?.as_array()?;
        Some(list.iter().filter_map(Value::as_u64).collect())
    };
    match (parts(known), parts(reported)) {
        (Some(before), Some(now)) => &before - &now,
        _ => BTreeSet::new(),
    }
}

/// A bridge exposes the Aggregator device type (0x000E) in some endpoint's
/// Descriptor DeviceTypeList (cluster 29, attribute 0).
fn detect_bridge(attributes: &AttributesData) -> bool {
    const AGGREGATOR_DEVICE_TYPE: u64 = 0x000E;
    attributes.iter().any(|(path, value)| {
        let is_device_type_list = path
            .split('/')
            .nth(1)
            .zip(path.split('/').nth(2))
            .map(|(cluster, attribute)| cluster == "29" && attribute == "0")
            .unwrap_or(false);
        is_device_type_list
            && value
                .as_array()
                .map(|entries| {
                    entries.iter().any(|entry| {
                        entry
                            .get("deviceType")
                            .or_else(|| entry.get("0"))
                            .and_then(Value::as_u64)
                            == Some(AGGREGATOR_DEVICE_TYPE)
                    })
                })
                .unwrap_or(false)
    })
}

/// The Matter specification version a node implements.
///
/// `BasicInformation::SpecificationVersion` (0x15) is authoritative, but only
/// devices from 1.3 onwards report it; older ones are estimated from
/// `DataModelRevision` (0x00). The estimate deliberately stops at revision 17
/// rather than guessing: a later revision maps to no single spec version, and
/// reporting nothing is better than reporting the wrong one.
fn detect_matter_version(attributes: &AttributesData) -> Option<String> {
    if let Some(raw) = attributes
        .get("0/40/21")
        .and_then(Value::as_u64)
        .filter(|raw| *raw > 0)
    {
        // uint32, most significant byte first: major, minor, patch, reserved.
        let major = (raw >> 24) & 0xFF;
        let minor = (raw >> 16) & 0xFF;
        let patch = (raw >> 8) & 0xFF;
        return Some(format!("{}.{}.{}", major, minor, patch));
    }
    match attributes.get("0/40/0").and_then(Value::as_u64) {
        Some(revision) if revision <= 16 => Some("<1.2.0".into()),
        Some(17) => Some("1.2.0".into()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn store_with_node(node_id: u64) -> NodeStore {
        let store = NodeStore::new();
        store.upsert(StoredNode::new(MatterNodeData::new(
            node_id,
            "2026-01-01T00:00:00.000Z".into(),
        )));
        store
    }

    #[test]
    fn interview_reports_changed_attributes_and_new_endpoints() {
        let store = store_with_node(1);
        let mut attributes = AttributesData::new();
        attributes.insert("0/40/1".into(), json!("ACME"));
        attributes.insert("1/6/0".into(), json!(false));

        let diff = store
            .apply_interview(1, attributes.clone(), "2026-01-02T00:00:00.000Z".into())
            .unwrap();
        assert_eq!(diff.changed_attributes.len(), 2);
        assert_eq!(diff.endpoints_added, vec![0, 1]);
        assert_eq!(diff.node.interview_version, 1);

        // A second identical interview changes nothing but bumps the version.
        let diff = store
            .apply_interview(1, attributes, "2026-01-03T00:00:00.000Z".into())
            .unwrap();
        assert!(diff.changed_attributes.is_empty());
        assert!(diff.endpoints_added.is_empty());
        assert_eq!(diff.node.interview_version, 2);
    }

    #[test]
    fn interview_reports_disappearing_endpoints() {
        let store = store_with_node(1);
        let mut attributes = AttributesData::new();
        attributes.insert("1/6/0".into(), json!(true));
        attributes.insert("2/6/0".into(), json!(true));
        store.apply_interview(1, attributes, "t1".into()).unwrap();

        let mut fewer = AttributesData::new();
        fewer.insert("1/6/0".into(), json!(true));
        let diff = store.apply_interview(1, fewer, "t2".into()).unwrap();
        assert_eq!(diff.endpoints_removed, vec![2]);
    }

    #[test]
    fn polling_diffs_attributes_without_bumping_the_interview_version() {
        let store = store_with_node(1);
        let mut attributes = AttributesData::new();
        attributes.insert("1/6/0".into(), json!(false));
        store
            .apply_interview(1, attributes.clone(), "t1".into())
            .unwrap();

        attributes.insert("1/6/0".into(), json!(true));
        let diff = store
            .merge_attributes(1, attributes, Coverage::Complete)
            .unwrap();
        assert_eq!(diff.changed_attributes.len(), 1);
        assert_eq!(diff.changed_attributes[0].0, "1/6/0");
        // A poll is not an interview.
        assert_eq!(diff.node.interview_version, 1);
        assert_eq!(diff.node.last_interview, "t1");
    }

    /// A bridge reports that a device is gone by a shorter PartsList, and says
    /// nothing else of it.
    #[test]
    fn an_endpoint_taken_off_the_parts_list_is_removed() {
        let store = store_with_node(1);
        let read = AttributesData::from([
            ("0/29/3".into(), json!([1, 2, 3])),
            ("1/29/3".into(), json!([2, 3])),
            ("2/6/0".into(), json!(true)),
            ("3/6/0".into(), json!(true)),
            // Not on the list, which is the node's mistake.
            ("9/6/0".into(), json!(true)),
        ]);
        store.merge_attributes(1, read, Coverage::Complete).unwrap();

        let reported = |attributes| {
            let diff = store.merge_attributes(1, attributes, Coverage::Partial);
            let diff = diff.unwrap();
            (diff.endpoints_removed, diff.node.endpoints())
        };
        let on = AttributesData::from([("2/6/0".into(), json!(false))]);
        assert_eq!(reported(on), (vec![], vec![0, 1, 2, 3, 9]));
        let without_3 = AttributesData::from([
            ("0/29/3".into(), json!([1, 2])),
            ("1/29/3".into(), json!([2])),
        ]);
        assert_eq!(reported(without_3), (vec![3], vec![0, 1, 2, 9]));
    }

    #[test]
    fn setting_an_unchanged_attribute_reports_no_update() {
        let store = store_with_node(1);
        assert!(store.set_attribute(1, "1/6/0", json!(true)).is_some());
        assert!(store.set_attribute(1, "1/6/0", json!(true)).is_none());
        assert!(store.set_attribute(1, "1/6/0", json!(false)).is_some());
    }

    #[test]
    fn availability_transitions_are_reported_once() {
        let store = store_with_node(1);
        assert!(
            store.set_available(1, false).unwrap().1,
            "the first change is reported"
        );
        assert!(
            !store.set_available(1, false).unwrap().1,
            "setting the same value again is not a change"
        );
    }

    #[test]
    fn bridges_are_detected_from_the_descriptor_device_type_list() {
        let store = store_with_node(1);
        let mut attributes = AttributesData::new();
        attributes.insert(
            "1/29/0".into(),
            json!([{ "deviceType": 14, "revision": 1 }]),
        );
        let diff = store.apply_interview(1, attributes, "t".into()).unwrap();
        assert!(diff.node.is_bridge);
    }

    #[test]
    fn matter_version_prefers_the_specification_version_attribute() {
        let store = store_with_node(1);
        let mut attributes = AttributesData::new();
        // SpecificationVersion is major/minor/patch/reserved, one byte each,
        // most significant first: 1.4.0 is 0x01040000.
        attributes.insert("0/40/21".into(), json!(0x0104_0000u64));
        attributes.insert("0/40/0".into(), json!(16));
        let diff = store.apply_interview(1, attributes, "t".into()).unwrap();
        assert_eq!(diff.node.matter_version.as_deref(), Some("1.4.0"));
    }

    #[test]
    fn matter_version_falls_back_to_the_data_model_revision() {
        let cases = [
            (json!(0x0103_0000u64), json!(17), "1.3.0"),
            (Value::Null, json!(17), "1.2.0"),
            (Value::Null, json!(16), "<1.2.0"),
            (Value::Null, json!(1), "<1.2.0"),
            // A zero specification version is "not reported", not 0.0.0.
            (json!(0), json!(17), "1.2.0"),
        ];
        for (specification, revision, expected) in cases {
            let store = store_with_node(1);
            let mut attributes = AttributesData::new();
            if !specification.is_null() {
                attributes.insert("0/40/21".into(), specification.clone());
            }
            attributes.insert("0/40/0".into(), revision.clone());
            let diff = store.apply_interview(1, attributes, "t".into()).unwrap();
            assert_eq!(
                diff.node.matter_version.as_deref(),
                Some(expected),
                "specification={:?} revision={:?}",
                specification,
                revision
            );
        }
    }

    #[test]
    fn an_unmappable_data_model_revision_reports_nothing() {
        let store = store_with_node(1);
        let mut attributes = AttributesData::new();
        // Newer than anything this build can map, with no specification
        // version to fall back on.
        attributes.insert("0/40/0".into(), json!(18));
        let diff = store.apply_interview(1, attributes, "t".into()).unwrap();
        assert_eq!(diff.node.matter_version, None);
    }

    #[test]
    fn ip_addresses_stay_out_of_the_wire_model() {
        let store = store_with_node(1);
        store.set_ip_addresses(1, vec!["fd00::1".into()]);
        let wire = serde_json::to_value(store.get(1).unwrap()).unwrap();
        assert!(wire.get("ip_addresses").is_none());
        assert_eq!(store.ip_addresses(1), vec!["fd00::1".to_string()]);
    }

    #[test]
    fn snapshots_round_trip_through_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nodes.json");
        {
            let store = NodeStore::load(&path).unwrap();
            let mut node = StoredNode::new(MatterNodeData::new(5, "t".into()));
            node.ip_addresses = vec!["fd00::5".into()];
            store.upsert(node);
            store.save().unwrap();
        }
        let reloaded = NodeStore::load(&path).unwrap();
        assert_eq!(reloaded.len(), 1);
        assert_eq!(reloaded.ip_addresses(5), vec!["fd00::5".to_string()]);
        assert_eq!(reloaded.highest_node_id(), Some(5));
    }

    /// A store whose write interval a test can wait out.
    fn quick_store(path: &Path) -> Arc<NodeStore> {
        let mut store = NodeStore::load(path).unwrap();
        store.write_interval = Duration::from_secs(1);
        Arc::new(store)
    }

    /// A burst of changes is one write, not one per change — and the write
    /// happens, without anyone asking for it again.
    #[test]
    fn a_burst_of_soon_saves_is_one_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nodes.json");
        let store = quick_store(&path);
        store.upsert(StoredNode::new(MatterNodeData::new(1, "t".into())));

        for i in 0..50 {
            store.set_attribute(1, "1/6/0", json!(i % 2 == 0));
            store.save_soon();
        }
        assert!(store.is_dirty());

        let deadline = Instant::now() + Duration::from_secs(10);
        while store.write_count() < 1 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !store.is_dirty(),
            "the writer never cleared the pending save"
        );
        assert_eq!(store.write_count(), 1);

        let reloaded = NodeStore::load(&path).unwrap();
        // The last value of the burst is what landed.
        assert_eq!(reloaded.get(1).unwrap().attributes["1/6/0"], json!(false));
    }

    /// Two bursts separated by more than the interval are two writes; two
    /// within it are still one.
    #[test]
    fn soon_saves_are_paced_by_the_last_write() {
        let dir = tempfile::tempdir().unwrap();
        let store = quick_store(&dir.path().join("nodes.json"));
        store.upsert(StoredNode::new(MatterNodeData::new(1, "t".into())));

        // An immediate save counts as the last write, so the soon-save that
        // follows waits out the interval rather than writing at once.
        store.save().unwrap();
        store.save_soon();
        thread::sleep(Duration::from_millis(300));
        assert!(store.is_dirty());
        assert_eq!(store.write_count(), 1);

        let deadline = Instant::now() + Duration::from_secs(10);
        while store.write_count() < 2 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(store.write_count(), 2);
    }

    #[test]
    fn flushing_writes_what_is_pending_and_only_that() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nodes.json");
        let store = Arc::new(NodeStore::load(&path).unwrap());
        // Nothing pending: nothing written.
        store.flush().unwrap();
        assert_eq!(store.write_count(), 0);

        store.upsert(StoredNode::new(MatterNodeData::new(7, "t".into())));
        store.save_soon();
        store.flush().unwrap();
        assert!(!store.is_dirty());
        assert_eq!(store.write_count(), 1);
        assert_eq!(NodeStore::load(&path).unwrap().len(), 1);
    }

    #[test]
    fn a_failed_save_stays_pending() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nodes.json");
        let store = Arc::new(NodeStore::load(&path).unwrap());
        store.upsert(StoredNode::new(MatterNodeData::new(7, "t".into())));

        // A directory where the temporary file goes makes the write fail.
        let obstacle = dir.path().join("nodes.tmp");
        std::fs::create_dir(&obstacle).unwrap();
        assert!(store.save().is_err());
        assert!(store.is_dirty());

        std::fs::remove_dir(&obstacle).unwrap();
        store.flush().unwrap();
        assert_eq!(NodeStore::load(&path).unwrap().len(), 1);
    }

    #[test]
    fn saves_from_several_threads_all_land() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nodes.json");
        let store = NodeStore::load(&path).unwrap();

        thread::scope(|scope| {
            for thread in 0..4 {
                let store = &store;
                scope.spawn(move || {
                    for i in 0..10 {
                        let id = thread * 10 + i + 1;
                        store.upsert(StoredNode::new(MatterNodeData::new(id, "t".into())));
                        store.save().unwrap();
                    }
                });
            }
        });
        assert_eq!(NodeStore::load(&path).unwrap().len(), 40);
    }

    #[test]
    fn a_deeply_nested_value_does_not_make_the_file_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nodes.json");
        let store = NodeStore::load(&path).unwrap();
        let mut node = StoredNode::new(MatterNodeData::new(1, "t".into()));
        let nested = (0..800).fold(json!(1), |value, _| json!([value]));
        node.data.attributes.insert("1/6/0".into(), nested.clone());
        store.upsert(node);
        store.save().unwrap();

        let reloaded = NodeStore::load(&path).unwrap();
        assert_eq!(reloaded.attribute(1, "1/6/0"), Some(nested));
    }

    #[test]
    fn a_store_dropped_with_changes_pending_writes_them() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nodes.json");
        {
            let store = Arc::new(NodeStore::load(&path).unwrap());
            store.upsert(StoredNode::new(MatterNodeData::new(9, "t".into())));
            store.save_soon();
            assert!(store.is_dirty());
        }
        assert_eq!(NodeStore::load(&path).unwrap().len(), 1);
    }

    #[test]
    fn a_store_without_a_file_has_nothing_to_write() {
        let store = Arc::new(NodeStore::new());
        store.save_soon();
        assert!(!store.is_dirty());
        store.flush().unwrap();
        assert_eq!(store.write_count(), 0);
    }

    #[test]
    fn test_nodes_do_not_advance_the_id_counter() {
        let store = NodeStore::new();
        store.upsert(StoredNode::new(MatterNodeData::new(
            crate::protocol::model::TEST_NODE_START + 1,
            "t".into(),
        )));
        assert_eq!(store.highest_node_id(), None);
        store.upsert(StoredNode::new(MatterNodeData::new(3, "t".into())));
        assert_eq!(store.highest_node_id(), Some(3));
    }
}
