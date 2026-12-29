//! Keeping devices' clocks set.
//!
//! A device with the Time Synchronization cluster may have no time source of
//! its own: no battery-backed clock, and no NTP client on a Thread mesh. The
//! IKEA ALPSTUGA is the motivating case — it shows the time on its display,
//! and forgets it whenever it loses power. Matter's answer is that an
//! administrator *pushes* the time with `SetUTCTime`, and that is what this
//! does, matching matterjs-server's `--enable-time-sync`: off unless asked
//! for, and when on, the time is sent
//!
//! * when a node is added, and whenever it comes back after being unreachable,
//!   since a device that went away may have rebooted without its time;
//! * when the device says it needs it — a `TimeFailure` event, or its
//!   `Granularity` falling to `NoTimeGranularity`;
//! * once a day otherwise, so a clock that drifts is pulled back.
//!
//! Only UTC is sent. A time zone and DST schedule are a statement about where
//! the device *is*, which this server does not know; a client sets those with
//! `device_command` (`setTimeZone`, `setDstOffset`), and nothing here
//! overwrites them.
//!
//! A host whose own clock is not synchronized is the one thing worse than not
//! syncing at all: it would push a wrong time to every device at once. So the
//! kernel is asked first, and nothing is sent while it says the clock is
//! unsynchronized.
//!
//! Everything this needs to know arrives on the event bus, so it runs beside
//! the monitor rather than inside it. The bus drops a subscriber that falls
//! behind, so the half that listens does nothing but note which nodes are due;
//! the half that talks to devices — slowly, through the one Matter actor —
//! works through that list on its own schedule.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::matter::clusters::FieldKind;
use crate::matter::tlv_json::TlvNode;
use crate::protocol::events::Event;
use crate::protocol::model::MatterNodeData;
use crate::state::ServerContext;

/// The Time Synchronization cluster.
pub const TIME_SYNC_CLUSTER: u32 = 0x0038;
/// `SetUTCTime`.
const SET_UTC_TIME_COMMAND: u32 = 0x00;
/// `UTCTime`: null while the device does not know the time.
const UTC_TIME_ATTRIBUTE: u32 = 0x00;
/// `Granularity`: `NoTimeGranularity` (0) while the device does not know it.
const GRANULARITY_ATTRIBUTE: u32 = 0x01;
/// `TimeFailure`: the device tried to keep time and could not.
const TIME_FAILURE_EVENT: u32 = 0x03;

/// `GranularityEnum`, the precision the time is offered at. A clock the
/// kernel says is synchronized is good to well under a millisecond on any
/// network a Matter controller sits on, and a device holding a better source
/// than that is entitled to decline the offer.
const GRANULARITY_SECONDS: u64 = 2;
const GRANULARITY_MILLISECONDS: u64 = 3;

/// Seconds from the Unix epoch to Matter's, 2000-01-01T00:00:00Z.
const MATTER_EPOCH_UNIX_SECS: u64 = 946_684_800;

/// How often a clock is pulled back even when nothing asked for it.
const RESYNC_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// The fewest seconds between two syncs of one node, whatever asked for them.
/// A device that raises `TimeFailure` straight after accepting a time would
/// otherwise be sent it again as fast as the actor can go.
const MIN_RESYNC_GAP: Duration = Duration::from_secs(60);

/// How long after startup before the first pass.
///
/// Availability is persisted, so a node can start out marked available
/// without anything having reached it yet. Giving the monitor this long to
/// establish contact means the first pass sends to devices that are there,
/// rather than spending a retransmit budget on one that is not.
const STARTUP_GRACE: Duration = Duration::from_secs(30);

/// How often the list of due nodes is looked at when nothing wakes it sooner.
const TICK: Duration = Duration::from_secs(60);

/// Pause between two nodes, as the monitor pauses between polls.
const STAGGER: Duration = Duration::from_millis(250);

/// Run time synchronization forever.
pub async fn run(context: Arc<ServerContext>) {
    log::info!(
        "Time synchronization is on: devices with a Time Synchronization cluster are sent UTC"
    );
    let due = Arc::new(Mutex::new(BTreeSet::new()));
    let (wake, woken) = async_channel::bounded::<()>(1);

    futures_lite::future::zip(
        listen(context.clone(), due.clone(), wake),
        sync(context, due, woken),
    )
    .await;
}

/// Note which nodes need the time, from what the event bus says about them.
async fn listen(
    context: Arc<ServerContext>,
    due: Arc<Mutex<BTreeSet<u64>>>,
    wake: async_channel::Sender<()>,
) {
    let mut watcher = Watcher::default();
    loop {
        let events = context.events.subscribe();
        while let Ok(event) = events.recv().await {
            if let Some(node_id) = watcher.observe(&event) {
                due.lock().unwrap().insert(node_id);
                // Full means a wake-up is already pending, which is enough.
                let _ = wake.try_send(());
            }
        }
        // The bus dropped this subscriber for falling behind. What it missed
        // is unknown, so every node is looked at again.
        log::debug!("Time synchronization fell behind the event bus; rechecking every node");
        due.lock()
            .unwrap()
            .extend(context.nodes.all().iter().map(|node| node.node_id));
    }
}

/// Send the time to every node that is due it.
async fn sync(
    context: Arc<ServerContext>,
    due: Arc<Mutex<BTreeSet<u64>>>,
    woken: async_channel::Receiver<()>,
) {
    async_io::Timer::after(STARTUP_GRACE).await;

    let mut last_synced: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut last_clock: Option<HostClock> = None;

    loop {
        let clock = host_clock();
        if last_clock != Some(clock) {
            match clock {
                HostClock::Unsynchronized => log::warn!(
                    "The host clock is not synchronized; no time is sent to devices until it is"
                ),
                HostClock::Unknown => log::info!(
                    "Cannot tell whether the host clock is synchronized; sending time at seconds granularity"
                ),
                HostClock::Synchronized if last_clock.is_some() => {
                    log::info!("The host clock is synchronized; sending time to devices")
                }
                HostClock::Synchronized => {}
            }
            last_clock = Some(clock);
        }

        if let Some(granularity) = clock.granularity() {
            let wanted = std::mem::take(&mut *due.lock().unwrap());
            let nodes = context.nodes.all();
            last_synced.retain(|node_id, _| nodes.iter().any(|node| node.node_id == *node_id));

            for node in nodes {
                let asked = wanted.contains(&node.node_id);
                let endpoints = time_sync_endpoints(&node);
                match next_step(&node, &endpoints, last_synced.get(&node.node_id), asked) {
                    Step::Skip => continue,
                    Step::Wait => {
                        due.lock().unwrap().insert(node.node_id);
                        continue;
                    }
                    Step::Send => {}
                }
                if sync_node(&context, &node, &endpoints, granularity).await {
                    last_synced.insert(node.node_id, Instant::now());
                } else {
                    due.lock().unwrap().insert(node.node_id);
                }
                async_io::Timer::after(STAGGER).await;
            }
        }

        // Whichever comes first: a node asking, or the next look at the clock.
        futures_lite::future::or(
            async {
                let _ = woken.recv().await;
            },
            async {
                async_io::Timer::after(TICK).await;
            },
        )
        .await;
    }
}

/// Send `SetUTCTime` to each of a node's Time Synchronization endpoints.
///
/// Returns whether the node is done with for now: it took the time, or it
/// answered and declined it. A device that declines — `TIME_NOT_ACCEPTED`
/// because it holds a better source — would decline again a minute later, so
/// only a node that could not be *reached* stays due.
async fn sync_node(
    context: &ServerContext,
    node: &MatterNodeData,
    endpoints: &[u16],
    granularity: u64,
) -> bool {
    let mut done = true;
    for &endpoint in endpoints {
        let Some(payload) = set_utc_time_payload(SystemTime::now(), granularity) else {
            return false;
        };
        match context
            .matter
            .invoke(
                node.node_id,
                endpoint,
                TIME_SYNC_CLUSTER,
                SET_UTC_TIME_COMMAND,
                payload,
                None,
                FieldKind::Other,
            )
            .await
        {
            Ok(_) => log::info!(
                "Set the time on node {} (endpoint {})",
                node.node_id,
                endpoint
            ),
            Err(error) if is_unreachable(&error) => {
                log::debug!(
                    "Node {} could not be reached to set its time: {}",
                    node.node_id,
                    error
                );
                done = false;
            }
            Err(error) => log::info!(
                "Node {} (endpoint {}) did not take the time: {}",
                node.node_id,
                endpoint,
                error
            ),
        }
    }
    done
}

/// Send a node the time now, whether time synchronization is on or not. Returns
/// whether it was sent.
pub async fn set_clock(context: &ServerContext, node_id: u64) -> bool {
    let (Some(node), Some(granularity)) = (context.nodes.get(node_id), host_clock().granularity())
    else {
        return false;
    };
    let endpoints = time_sync_endpoints(&node);
    !endpoints.is_empty() && sync_node(context, &node, &endpoints, granularity).await
}

fn is_unreachable(error: &crate::protocol::error::ApiError) -> bool {
    use crate::protocol::error::ErrorCode;
    matches!(
        error.code,
        ErrorCode::NodeNotResolving | ErrorCode::NodeNotReady
    )
}

/// What a pass does about one node.
#[derive(Debug, PartialEq, Eq)]
enum Step {
    Send,
    /// It asked within [`MIN_RESYNC_GAP`] of its last sync, so it stays due.
    Wait,
    Skip,
}

fn next_step(
    node: &MatterNodeData,
    endpoints: &[u16],
    last_synced: Option<&Instant>,
    asked: bool,
) -> Step {
    if node.is_test_node() || !node.available || endpoints.is_empty() {
        return Step::Skip;
    }
    match last_synced {
        // Not since this process started: a restart is a reconnect too.
        None => Step::Send,
        Some(at) if at.elapsed() >= RESYNC_INTERVAL => Step::Send,
        Some(_) if !asked => Step::Skip,
        Some(at) if at.elapsed() < MIN_RESYNC_GAP => Step::Wait,
        Some(_) => Step::Send,
    }
}

/// The endpoints a node hosts the Time Synchronization cluster on.
///
/// Read off the attribute cache, whose keys are `endpoint/cluster/attribute`:
/// every server cluster carries its global attributes, so an endpoint that
/// has the cluster has at least one key for it.
fn time_sync_endpoints(node: &MatterNodeData) -> Vec<u16> {
    let mut endpoints: Vec<u16> = node
        .attributes
        .keys()
        .filter_map(|path| {
            let mut parts = path.split('/');
            let endpoint = parts.next()?.parse::<u16>().ok()?;
            let cluster = parts.next()?.parse::<u32>().ok()?;
            (cluster == TIME_SYNC_CLUSTER).then_some(endpoint)
        })
        .collect();
    endpoints.sort_unstable();
    endpoints.dedup();
    endpoints
}

/// `SetUTCTime { UTCTime, Granularity }`, for the time `now`.
///
/// `TimeSource` is optional and left out: it describes where the time came
/// from in terms the host cannot vouch for.
fn set_utc_time_payload(now: SystemTime, granularity: u64) -> Option<TlvNode> {
    let unix_us = u64::try_from(now.duration_since(UNIX_EPOCH).ok()?.as_micros()).ok()?;
    let matter_us = unix_us.checked_sub(MATTER_EPOCH_UNIX_SECS * 1_000_000)?;
    Some(TlvNode::Struct(vec![
        (0, TlvNode::U64(matter_us)),
        (1, TlvNode::U64(granularity)),
    ]))
}

/// Reads the event stream and says which node, if any, an event makes due.
#[derive(Default)]
struct Watcher {
    /// Availability as last announced, so a reconnect can be told apart from
    /// the `node_updated` every attribute change also produces.
    available: BTreeMap<u64, bool>,
}

impl Watcher {
    fn observe(&mut self, event: &Event) -> Option<u64> {
        let data = event.payload.get("data")?;
        match event.name() {
            "node_added" => {
                let node_id = data.get("node_id")?.as_u64()?;
                self.available.insert(node_id, true);
                Some(node_id)
            }
            "node_updated" => {
                let node_id = data.get("node_id")?.as_u64()?;
                let available = data.get("available")?.as_bool()?;
                let before = self.available.insert(node_id, available);
                (available && before == Some(false)).then_some(node_id)
            }
            "node_removed" => {
                self.available.remove(&data.as_u64()?);
                None
            }
            "node_event" => {
                let cluster = data.get("cluster_id")?.as_u64()?;
                let event_id = data.get("event_id")?.as_u64()?;
                (cluster == TIME_SYNC_CLUSTER as u64 && event_id == TIME_FAILURE_EVENT as u64)
                    .then(|| data.get("node_id")?.as_u64())
                    .flatten()
            }
            "attribute_updated" => {
                let node_id = data.get(0)?.as_u64()?;
                let path = data.get(1)?.as_str()?;
                let value = data.get(2)?;
                lost_its_time(path, value).then_some(node_id)
            }
            _ => None,
        }
    }
}

/// Whether an attribute value says the device no longer knows the time.
fn lost_its_time(path: &str, value: &Value) -> bool {
    let mut parts = path.split('/').skip(1);
    let (Some(cluster), Some(attribute)) = (parts.next(), parts.next()) else {
        return false;
    };
    if cluster.parse::<u32>().ok() != Some(TIME_SYNC_CLUSTER) {
        return false;
    }
    match attribute.parse::<u32>().ok() {
        Some(UTC_TIME_ATTRIBUTE) => value.is_null(),
        Some(GRANULARITY_ATTRIBUTE) => value.as_u64() == Some(0),
        _ => false,
    }
}

/// What the kernel says about the host's own clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
enum HostClock {
    /// An NTP client (chrony, systemd-timesyncd, ntpd) is disciplining it.
    Synchronized,
    /// The kernel says it is not synchronized, so it may be anything.
    Unsynchronized,
    /// The kernel would not say, or this is not Linux.
    Unknown,
}

impl HostClock {
    /// The granularity the time is offered at, or `None` for not at all.
    fn granularity(self) -> Option<u64> {
        match self {
            Self::Synchronized => Some(GRANULARITY_MILLISECONDS),
            // Most likely right, but unvouched for: offered coarsely, so a
            // device with anything better keeps its own.
            Self::Unknown => Some(GRANULARITY_SECONDS),
            Self::Unsynchronized => None,
        }
    }
}

/// Ask the kernel whether the clock is synchronized.
///
/// `adjtimex` with no mode bits set only reads, which needs no privilege and
/// is allowed by Docker's default seccomp profile. It answers `TIME_ERROR`
/// while the clock is unsynchronized — the state an NTP client clears once it
/// has a source, and the one a host without an RTC boots into.
#[cfg(target_os = "linux")]
fn host_clock() -> HostClock {
    // SAFETY: `timex` is plain old data, for which all-zeroes is valid and
    // means "change nothing"; the kernel only writes into it.
    let mut timex: libc::timex = unsafe { std::mem::zeroed() };
    let state = unsafe { libc::adjtimex(&mut timex) };
    match state {
        -1 => HostClock::Unknown,
        libc::TIME_ERROR => HostClock::Unsynchronized,
        _ => HostClock::Synchronized,
    }
}

#[cfg(not(target_os = "linux"))]
fn host_clock() -> HostClock {
    HostClock::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::model::MatterNodeEvent;
    use serde_json::json;

    fn node(node_id: u64, available: bool, paths: &[&str]) -> MatterNodeData {
        let mut node = MatterNodeData::new(node_id, "2026-01-01T00:00:00.000Z".into());
        node.available = available;
        for path in paths {
            node.attributes.insert((*path).into(), json!(0));
        }
        node
    }

    fn updated(node_id: u64, available: bool) -> Event {
        Event::node_updated(&node(node_id, available, &[]))
    }

    #[test]
    fn the_endpoints_are_read_off_the_attribute_cache() {
        let alpstuga = node(
            1,
            true,
            &[
                "0/40/1",
                "0/56/0",
                "0/56/1",
                "0/56/65533",
                "1/1037/0",
                "2/56/0",
            ],
        );
        assert_eq!(time_sync_endpoints(&alpstuga), vec![0, 2]);
        assert!(time_sync_endpoints(&node(2, true, &["0/40/1", "1/6/0", "1/560/0"])).is_empty());
    }

    #[test]
    fn utc_is_sent_in_matter_epoch_microseconds() {
        // 2026-12-12T00:00:00Z.
        let now = UNIX_EPOCH + Duration::from_secs(1_797_033_600);
        assert_eq!(
            set_utc_time_payload(now, GRANULARITY_MILLISECONDS),
            Some(TlvNode::Struct(vec![
                (0, TlvNode::U64((1_797_033_600 - 946_684_800) * 1_000_000)),
                (1, TlvNode::U64(3)),
            ]))
        );
        // A clock before 2000 cannot be expressed, and is not sent.
        assert_eq!(set_utc_time_payload(UNIX_EPOCH, GRANULARITY_SECONDS), None);
    }

    #[test]
    fn a_node_is_synced_once_per_run_then_daily_or_when_it_asks() {
        let alpstuga = node(1, true, &["0/56/0"]);
        let step = |last_synced: Option<Instant>, asked| {
            next_step(&alpstuga, &[0], last_synced.as_ref(), asked)
        };

        assert_eq!(step(None, false), Step::Send, "first sight");
        assert_eq!(step(Some(Instant::now()), false), Step::Skip);
        if let Some(a_while_ago) = Instant::now().checked_sub(MIN_RESYNC_GAP * 2) {
            assert_eq!(step(Some(a_while_ago), true), Step::Send);
            assert_eq!(step(Some(a_while_ago), false), Step::Skip);
        }
        if let Some(yesterday) = Instant::now().checked_sub(RESYNC_INTERVAL) {
            assert_eq!(step(Some(yesterday), false), Step::Send);
        }
    }

    #[test]
    fn a_request_straight_after_a_sync_is_kept_for_later() {
        let alpstuga = node(1, true, &["0/56/0"]);
        assert_eq!(
            next_step(&alpstuga, &[0], Some(&Instant::now()), true),
            Step::Wait
        );
    }

    #[test]
    fn unreachable_and_clockless_nodes_are_left_alone() {
        let unreachable = node(1, false, &["0/56/0"]);
        let clockless = node(2, true, &["1/6/0"]);
        let test_node = node(0xFFFF_FFFE_0000_0001, true, &["0/56/0"]);
        assert_eq!(next_step(&unreachable, &[0], None, true), Step::Skip);
        assert_eq!(next_step(&clockless, &[], None, true), Step::Skip);
        assert_eq!(next_step(&test_node, &[0], None, true), Step::Skip);
    }

    #[test]
    fn a_reconnect_is_told_apart_from_an_attribute_change() {
        let mut watcher = Watcher::default();
        // Every report also publishes `node_updated`; none of these is news.
        assert_eq!(watcher.observe(&updated(1, true)), None);
        assert_eq!(watcher.observe(&updated(1, true)), None);
        assert_eq!(watcher.observe(&updated(1, false)), None);
        // Coming back is.
        assert_eq!(watcher.observe(&updated(1, true)), Some(1));
        assert_eq!(watcher.observe(&updated(1, true)), None);
    }

    #[test]
    fn a_new_node_is_due_at_once() {
        let mut watcher = Watcher::default();
        let added = Event::node_added(&node(5, true, &["0/56/0"]));
        assert_eq!(watcher.observe(&added), Some(5));
    }

    #[test]
    fn a_device_that_says_it_lost_the_time_is_due() {
        let mut watcher = Watcher::default();
        let failure = |cluster_id, event_id| {
            Event::node_event(&MatterNodeEvent {
                node_id: 3,
                endpoint_id: 0,
                cluster_id,
                event_id,
                event_number: 1,
                priority: 1,
                timestamp: 0,
                timestamp_type: 0,
                data: Value::Null,
            })
        };
        assert_eq!(
            watcher.observe(&failure(TIME_SYNC_CLUSTER, TIME_FAILURE_EVENT)),
            Some(3)
        );
        assert_eq!(
            watcher.observe(&failure(TIME_SYNC_CLUSTER, 1)),
            None,
            "DSTStatus"
        );
        assert_eq!(watcher.observe(&failure(40, TIME_FAILURE_EVENT)), None);

        let attribute = |path: &str, value| Event::attribute_updated(4, path, value);
        assert_eq!(watcher.observe(&attribute("0/56/1", json!(0))), Some(4));
        assert_eq!(watcher.observe(&attribute("0/56/1", json!(3))), None);
        assert_eq!(watcher.observe(&attribute("0/56/0", Value::Null)), Some(4));
        assert_eq!(
            watcher.observe(&attribute("0/56/0", json!(851_000_000))),
            None
        );
        assert_eq!(watcher.observe(&attribute("1/6/0", json!(0))), None);
    }

    #[test]
    fn an_unsynchronized_host_sends_nothing() {
        assert_eq!(HostClock::Unsynchronized.granularity(), None);
        assert_eq!(
            HostClock::Synchronized.granularity(),
            Some(GRANULARITY_MILLISECONDS)
        );
        assert_eq!(HostClock::Unknown.granularity(), Some(GRANULARITY_SECONDS));
    }
}
