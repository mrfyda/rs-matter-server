//! What the server knows while it runs, shared by everything that needs it.
//!
//! The API, the responder and the background loops all hold a [`ServerContext`]
//! and meet nowhere else. What has to survive a restart is in `storage`.

pub(crate) mod atomic_writes;
pub(crate) mod client_subscriptions;
pub(crate) mod confirmations;
pub(crate) mod events;
pub mod firmware;
pub(crate) mod subscriptions;
pub(crate) mod thread_diagnostics;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use async_channel::{Receiver, Sender};

use crate::camera::Cameras;
use crate::clients::dcl::DclClient;
use crate::matter::actor::{FabricInfo, MatterHandle};
use crate::protocol::error::ApiError;
use crate::protocol::model::MatterNodeEvent;
use crate::storage::{ConfigStore, NodeStore};
use crate::VERSION;

use confirmations::Queue;
use events::EventBus;
use firmware::OtaUploadRegistry;
use thread_diagnostics::ThreadDiagnosticsCache;

/// How many Matter events `diagnostics` reports, matching the reference.
const EVENT_HISTORY_SIZE: usize = 25;

/// The rs-matter version reported in `sdk_version`.
const RS_MATTER_VERSION: &str = "0.5.1";

/// Server capabilities and identity that do not change at runtime.
#[derive(Clone, Debug)]
pub struct RuntimeInfo {
    pub sdk_version: String,
    pub bluetooth_enabled: bool,
    pub ble_proxy_enabled: bool,
    /// Whether OTA support is enabled (`--disable-ota` turns it off, and the
    /// upload endpoint then does not exist at all).
    pub ota_enabled: bool,
    /// Whether Thread diagnostics collection is enabled.
    pub thread_diagnostics_enabled: bool,
    /// Whether devices are sent the time (`--enable-time-sync`). Off by
    /// default, matching the reference.
    pub time_sync_enabled: bool,
    /// The interfaces mDNS is limited to (`--mdns-interfaces`), or `None` for
    /// every usable one.
    pub mdns_interfaces: Option<Vec<String>>,
    /// A label pinned by `--default-fabric-label`, which
    /// `set_default_fabric_label` must not override.
    pub pinned_fabric_label: Option<String>,
    /// Whether to consult the CSA's *test* ledger for devices with test vendor
    /// ids. Off by default, matching the reference.
    pub test_net_dcl: bool,
    /// Leave subscribing to clients (`--disable-auto-subscription`), and send a
    /// device nothing that no client has asked for.
    pub auto_subscription_disabled: bool,
}

impl Default for RuntimeInfo {
    fn default() -> Self {
        Self {
            sdk_version: format!("rs-matter-server/{VERSION} (rs-matter/{RS_MATTER_VERSION})"),
            bluetooth_enabled: false,
            ble_proxy_enabled: false,
            ota_enabled: true,
            thread_diagnostics_enabled: true,
            time_sync_enabled: false,
            mdns_interfaces: None,
            pinned_fabric_label: None,
            test_net_dcl: false,
            auto_subscription_disabled: false,
        }
    }
}

/// Vendor ids the CSA reserves for test devices; their firmware lives in the
/// test ledger, not the production one.
fn is_test_vendor(vendor_id: u16) -> bool {
    (0xFFF1..=0xFFF4).contains(&vendor_id)
}

/// State shared by every connection.
pub struct ServerContext {
    pub matter: MatterHandle,
    pub nodes: Arc<NodeStore>,
    pub config: Arc<ConfigStore>,
    pub events: Arc<EventBus>,
    pub runtime: RuntimeInfo,
    pub ota: OtaUploadRegistry,
    /// The subscriptions this controller holds, shared between the monitor
    /// that establishes them and the report handler that receives them.
    pub subscriptions: subscriptions::Registry,
    /// Commands whose effect is still to be confirmed.
    pub confirmations: Queue,
    pub atomic_writes: atomic_writes::AtomicWrites,
    pub client_subscriptions: client_subscriptions::ClientSubscriptions,
    pub cameras: Cameras,
    /// The nodes that the server subscribes to although it is told not to. See
    /// [`ServerContext::auto_subscribes`].
    auto_subscribed: Mutex<BTreeSet<u64>>,
    /// The Thread networks' diagnostics, as last collected.
    pub thread_diagnostics: ThreadDiagnosticsCache,
    /// When each intermittently connected device last checked in.
    ///
    /// In memory only: a check-in says a device was awake a moment ago, which
    /// stops being true while this server is not running.
    check_ins: Mutex<BTreeMap<u64, SystemTime>>,
    /// Devices that are awake now, for the monitor.
    awake: (Sender<u64>, Receiver<u64>),
    /// Devices to look at as soon as there is room, for the monitor.
    due: (Sender<u64>, Receiver<u64>),
    dcl: Arc<DclClient>,
    test_dcl: Option<Arc<DclClient>>,
    console_loglevel: Mutex<String>,
    file_loglevel: Mutex<Option<String>>,
    /// The connection that owns `set_default_fabric_label`, if any.
    fabric_label_owner: AtomicU64,
    event_history: Mutex<VecDeque<MatterNodeEvent>>,
    /// The number of the last event heard of from each node.
    last_events: Mutex<BTreeMap<u64, u64>>,
    /// The controller's own fabric identity.
    ///
    /// Cached because every new connection is answered with `server_info`
    /// before it sends anything, and the fabric only changes when its label
    /// does. Caching it keeps connection setup off the Matter actor entirely.
    fabric: Mutex<Option<FabricInfo>>,
}

impl ServerContext {
    pub fn new(
        matter: MatterHandle,
        nodes: Arc<NodeStore>,
        config: Arc<ConfigStore>,
        runtime: RuntimeInfo,
        console_loglevel: String,
    ) -> Self {
        let test_dcl = runtime
            .test_net_dcl
            .then(|| Arc::new(DclClient::test_net()));
        let events = Arc::new(EventBus::new());
        Self {
            matter,
            nodes,
            config,
            events: events.clone(),
            runtime,
            ota: OtaUploadRegistry::new(),
            subscriptions: subscriptions::Registry::new(),
            confirmations: Queue::new(),
            atomic_writes: atomic_writes::AtomicWrites::default(),
            client_subscriptions: Default::default(),
            cameras: Cameras::new(events),
            auto_subscribed: Mutex::default(),
            thread_diagnostics: ThreadDiagnosticsCache::new(),
            check_ins: Mutex::new(BTreeMap::new()),
            awake: async_channel::bounded(64),
            due: async_channel::bounded(64),
            dcl: Arc::new(DclClient::main_net()),
            test_dcl,
            console_loglevel: Mutex::new(console_loglevel),
            file_loglevel: Mutex::new(None),
            fabric_label_owner: AtomicU64::new(0),
            event_history: Mutex::new(VecDeque::new()),
            last_events: Mutex::new(BTreeMap::new()),
            fabric: Mutex::new(None),
        }
    }

    /// The controller's fabric, fetched from the actor on first use.
    pub async fn fabric_info(&self) -> Result<FabricInfo, ApiError> {
        if let Some(fabric) = self.fabric.lock().unwrap().clone() {
            return Ok(fabric);
        }
        let fabric = self.matter.fabric_info().await?;
        *self.fabric.lock().unwrap() = Some(fabric.clone());
        Ok(fabric)
    }

    /// This server's id on its fabric, once it is known.
    pub fn own_node_id(&self) -> Option<u64> {
        let fabric = self.fabric.lock().unwrap();
        fabric.as_ref().map(|fabric| fabric.node_id)
    }

    /// Seed or replace the cached fabric identity.
    pub fn set_fabric_info(&self, fabric: FabricInfo) {
        *self.fabric.lock().unwrap() = Some(fabric);
    }

    /// Record a new fabric label without a Matter round-trip.
    pub fn update_cached_fabric_label(&self, label: &str) {
        if let Some(fabric) = self.fabric.lock().unwrap().as_mut() {
            fabric.label = label.to_string();
        }
    }

    /// Ask the appropriate ledger whether newer firmware exists.
    ///
    /// Returns `Ok(None)` both when the device is current and when its vendor
    /// has nothing in a ledger this server consults — the caller cannot tell
    /// those apart, and neither can the reference.
    pub async fn check_dcl(
        &self,
        vendor_id: u16,
        product_id: u16,
        current_version: u64,
    ) -> Result<Option<crate::protocol::model::MatterSoftwareVersion>, ApiError> {
        match self.ledger_for(vendor_id) {
            Some(client) => {
                blocking::unblock(move || {
                    client.check_update(vendor_id, product_id, current_version)
                })
                .await
            }
            None => Ok(None),
        }
    }

    /// The image a ledger publishes for one version of a product, if that
    /// version applies to a device on `current_version`. `None` for a test
    /// vendor with the test ledger off, as with `check_dcl`.
    pub async fn published_image(
        &self,
        vendor_id: u16,
        product_id: u16,
        software_version: u64,
        current_version: u64,
    ) -> Result<Option<crate::clients::dcl::PublishedImage>, ApiError> {
        match self.ledger_for(vendor_id) {
            Some(client) => {
                blocking::unblock(move || {
                    client.published_image(vendor_id, product_id, software_version, current_version)
                })
                .await
            }
            None => Ok(None),
        }
    }

    /// Which ledger speaks for a vendor: the test ledger for a test vendor id,
    /// when it is enabled, and the production one otherwise. A test device is
    /// not in the production ledger, so querying it would only produce a
    /// misleading "up to date".
    fn ledger_for(&self, vendor_id: u16) -> Option<Arc<DclClient>> {
        if is_test_vendor(vendor_id) {
            return self.test_dcl.clone();
        }
        Some(self.dcl.clone())
    }

    /// The name a ledger has for a vendor id, for the ids the reference's
    /// static table does not cover.
    ///
    /// A test vendor id is only looked up when the test ledger is enabled, as
    /// with `check_dcl`: the production ledger does not carry them, so asking
    /// it would spend a round-trip to learn nothing.
    pub async fn vendor_name_from_dcl(&self, vendor_id: u16) -> Option<String> {
        let client = self.ledger_for(vendor_id)?;
        blocking::unblock(move || client.vendor_name(vendor_id)).await
    }

    /// Record that a node checked in, which it does when it has no subscription
    /// with this server. It is awake for a few seconds at most.
    pub fn note_check_in(&self, node_id: u64, at: SystemTime) {
        self.check_ins.lock().unwrap().insert(node_id, at);
        self.subscriptions.forget(node_id);
        let _ = self.awake.0.try_send(node_id);
    }

    /// Whether the server subscribes to a node on its own.
    pub fn auto_subscribes(&self, node_id: u64) -> bool {
        !self.runtime.auto_subscription_disabled
            || self.auto_subscribed.lock().unwrap().contains(&node_id)
    }

    /// Switch the server's own subscription to one node, where that is not on for
    /// all.
    pub fn set_auto_subscribes(&self, node_id: u64, on: bool) {
        let mut nodes = self.auto_subscribed.lock().unwrap();
        if on {
            nodes.insert(node_id);
        } else {
            nodes.remove(&node_id);
            self.subscriptions.forget(node_id);
        }
    }

    /// Have the monitor look at a node as soon as there is room: something
    /// suggests that what is known of it is out of date. A node with a live
    /// subscription is left be.
    pub fn look_at(&self, node_id: u64) {
        let _ = self.due.0.try_send(node_id);
    }

    /// The next node to check in.
    pub async fn next_awake(&self) -> u64 {
        match self.awake.1.recv().await {
            Ok(node_id) => node_id,
            Err(_) => std::future::pending().await,
        }
    }

    /// The next node to look at before those whose turn it is.
    pub async fn next_due(&self) -> u64 {
        match self.due.1.recv().await {
            Ok(node_id) => node_id,
            Err(_) => std::future::pending().await,
        }
    }

    /// When a node last checked in, if it has since this server started.
    pub fn last_check_in(&self, node_id: u64) -> Option<SystemTime> {
        self.check_ins.lock().unwrap().get(&node_id).copied()
    }

    pub fn console_loglevel(&self) -> String {
        self.console_loglevel.lock().unwrap().clone()
    }

    pub fn set_console_loglevel(&self, level: &str) {
        *self.console_loglevel.lock().unwrap() = level.to_string();
    }

    pub fn file_loglevel(&self) -> Option<String> {
        self.file_loglevel.lock().unwrap().clone()
    }

    pub fn set_file_loglevel(&self, level: &str) {
        *self.file_loglevel.lock().unwrap() = Some(level.to_string());
    }

    /// Claim fabric-label ownership for a connection, or report whether this
    /// connection already holds it.
    ///
    /// The first connection to set the label owns it until it disconnects, so
    /// two clients (two Home Assistant instances, say) cannot fight over it.
    pub fn claim_fabric_label(&self, connection_id: u64) -> bool {
        self.fabric_label_owner
            .compare_exchange(0, connection_id, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
            || self.fabric_label_owner.load(Ordering::SeqCst) == connection_id
    }

    /// Release ownership when the owning connection goes away.
    pub fn release_fabric_label(&self, connection_id: u64) {
        let _ = self.fabric_label_owner.compare_exchange(
            connection_id,
            0,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    /// Which of the events a node remembers happened since it was last heard
    /// of. None of them the first time: some may be days old.
    pub fn missed_events(
        &self,
        node_id: u64,
        mut remembered: Vec<MatterNodeEvent>,
    ) -> Vec<MatterNodeEvent> {
        let newest = remembered.iter().map(|event| event.event_number).max();
        let mut last_events = self.last_events.lock().unwrap();
        let last = *last_events.entry(node_id).or_insert(newest.unwrap_or(0));
        remembered.retain(|event| event.event_number > last);
        remembered
    }

    pub fn record_node_event(&self, event: MatterNodeEvent) {
        let mut last_events = self.last_events.lock().unwrap();
        let last = last_events.entry(event.node_id).or_default();
        *last = event.event_number.max(*last);
        let mut history = self.event_history.lock().unwrap();
        history.push_back(event);
        while history.len() > EVENT_HISTORY_SIZE {
            history.pop_front();
        }
    }

    pub fn event_history(&self) -> Vec<MatterNodeEvent> {
        self.event_history.lock().unwrap().iter().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reported_rs_matter_version_is_the_one_built_against() {
        let lockfile = include_str!("../../Cargo.lock");
        let entry = format!("name = \"rs-matter\"\nversion = \"{RS_MATTER_VERSION}\"\n");
        assert!(lockfile.contains(&entry));
    }

    #[test]
    fn fabric_label_ownership_is_exclusive_until_release() {
        let context = crate::api::tests_support::test_context();
        assert!(context.claim_fabric_label(1));
        assert!(!context.claim_fabric_label(2));
        assert!(context.claim_fabric_label(1), "owner keeps its claim");
        context.release_fabric_label(1);
        assert!(context.claim_fabric_label(2));
    }

    #[test]
    fn event_history_is_capped() {
        let context = crate::api::tests_support::test_context();
        for index in 0..40 {
            context.record_node_event(MatterNodeEvent {
                node_id: 1,
                endpoint_id: 1,
                cluster_id: 6,
                event_id: index,
                event_number: index as u64,
                priority: 1,
                timestamp: 0,
                timestamp_type: 0,
                data: serde_json::Value::Null,
            });
        }
        let history = context.event_history();
        assert_eq!(history.len(), EVENT_HISTORY_SIZE);
        assert_eq!(history[0].event_id, 15);
    }
}
