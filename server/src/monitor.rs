//! Attribute monitoring.
//!
//! The protocol promises `attribute_updated` events, and clients build their
//! whole view of a device from them. A device that reports its own changes
//! produces them the moment they happen, so this loop's first job is to get
//! every node subscribed — and its second is to be the fallback for nodes that
//! will not subscribe, and the watchdog for subscriptions that go quiet.
//!
//! What it does for one node, in order:
//!
//! * **Reporting already?** Nothing to do. The device is pushing changes and
//!   `crate::responder::reports` is turning them into events.
//! * **Not subscribed?** Subscribe. The priming report that comes back is a
//!   full snapshot, so this is also the read that would otherwise have been
//!   done — one transaction, not two.
//! * **Would not subscribe?** Poll it, exactly as before. A device with no
//!   subscription slots left, or one that refuses a wildcard, still produces
//!   the same events; only the latency differs.
//! * **Went quiet?** A device owes a report every `max_interval` even when
//!   nothing changes, so silence for well over that means the subscription is
//!   gone. It is forgotten and re-established from scratch.
//!
//! The observable protocol behaviour is identical either way: a change
//! produces an `attribute_updated` event, a node that stops answering produces
//! a `node_updated` with `available: false`, and endpoints that come and go
//! produce endpoint events.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_lite::future::or;
use futures_util::stream::{FuturesUnordered, StreamExt};

use crate::protocol::error::{ApiError, ErrorCode as ProtocolError};
use crate::protocol::events::Event;
use crate::protocol::model::{AttributesData, MatterNodeData};
use crate::state::ServerContext;
use crate::storage::nodes::Coverage;
use crate::updates;

/// How soon a device may report a change: immediately.
///
/// Matter's floor is a rate limit, not a delay — a device may not report more
/// often than this. Zero is what a controller that wants a button press
/// reflected at once asks for, and it is what the reference asks for too.
const MIN_REPORT_INTERVAL_SECS: u16 = 0;

/// How long a device may stay silent before it owes a report anyway.
///
/// This is the subscription's keepalive, not its change latency: a change is
/// reported when it happens. It decides how soon a lamp switched off at the
/// wall is noticed, so a device that is always on is asked for a minute, as the
/// reference does. A sleepy one is not woken that often.
const MAX_REPORT_INTERVAL_SECS: u16 = 60;
const MAX_REPORT_INTERVAL_SLEEPY_SECS: u16 = 300;

/// The keepalive to ask of a node. Up to ten seconds, by node id, are added so
/// that the nodes of a home do not all report at the same moment.
fn max_report_interval(context: &ServerContext, node_id: u64) -> u16 {
    let sleepy = context
        .nodes
        .get(node_id)
        .is_some_and(|node| is_sleepy(&node));
    if sleepy {
        MAX_REPORT_INTERVAL_SLEEPY_SECS
    } else {
        MAX_REPORT_INTERVAL_SECS + (node_id % 11) as u16
    }
}

/// Whether a node says it sleeps: it has the ICD Management cluster, its Thread
/// routing role is that of a sleepy end device, or it runs on a battery.
///
/// A mains-powered bulb often has neither ICD Management nor a Power Source
/// cluster, so what a node does not say counts as always on.
pub(crate) fn is_sleepy(node: &MatterNodeData) -> bool {
    let attributes = &node.attributes;
    const ICD_MANAGEMENT: &str = "0/70/";
    const THREAD_ROUTING_ROLE: &str = "0/53/1";
    const SLEEPY_END_DEVICE: u64 = 2;
    attributes
        .keys()
        .any(|path| path.starts_with(ICD_MANAGEMENT))
        || attributes
            .get(THREAD_ROUTING_ROLE)
            .and_then(|role| role.as_u64())
            == Some(SLEEPY_END_DEVICE)
        || runs_on_battery(node)
}

/// Whether a node has a battery and no wired power source in use. The batteries
/// a bridge reports are those of the devices behind it.
fn runs_on_battery(node: &MatterNodeData) -> bool {
    const WIRED: u64 = 1 << 0;
    const BATTERY: u64 = 1 << 1;
    const ACTIVE: u64 = 1;
    let mut battery = false;
    for (path, features) in &node.attributes {
        let Some(endpoint) = path.strip_suffix("/47/65532") else {
            continue;
        };
        let features = features.as_u64().unwrap_or(0);
        let status = node.attributes.get(&format!("{endpoint}/47/0"));
        if features & WIRED != 0 && status.and_then(|status| status.as_u64()) == Some(ACTIVE) {
            return false;
        }
        battery |= features & BATTERY != 0;
    }
    battery && !node.is_bridge
}

/// How the monitor paces itself.
#[derive(Clone, Copy, Debug)]
pub struct MonitorConfig {
    /// How often a reachable node is re-read.
    pub interval: Duration,
    /// The longest wait before retrying a node that does not answer. Sleepy and
    /// unplugged devices are the common case, and hammering them wastes radio
    /// time that reachable nodes need. See [`offline_retry_delay`].
    pub offline_interval: Duration,
    /// Pause between individual node polls, so a large fabric does not produce
    /// a burst of traffic every cycle.
    pub stagger: Duration,
}

impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(30),
            offline_interval: Duration::from_secs(300),
            stagger: Duration::from_millis(250),
        }
    }
}

/// The monitor's last attempt at a node.
struct Attempt {
    at: Instant,
    /// How many attempts in a row have failed.
    misses: u32,
}

/// How long to leave a node alone after it has failed `misses` attempts in a
/// row: 15 seconds, doubling up to `longest`. A sleepy or rebooting device is
/// often back within the first minute.
fn offline_retry_delay(misses: u32, longest: Duration) -> Duration {
    const FIRST: Duration = Duration::from_secs(15);
    let doublings = misses.saturating_sub(1).min(16);
    (FIRST * (1 << doublings)).min(longest)
}

/// How many nodes are looked after at once. One that does not answer takes up
/// its place for as long as it takes to be sure.
const NODES_AT_ONCE: usize = 4;

/// Look after every known node forever.
pub async fn run(context: Arc<ServerContext>, config: MonitorConfig) {
    let mut attempts: BTreeMap<u64, Attempt> = BTreeMap::new();
    let mut busy: BTreeSet<u64> = BTreeSet::new();
    let mut running = FuturesUnordered::new();
    let mut awake: BTreeSet<u64> = BTreeSet::new();
    let mut due: Vec<u64> = Vec::new();
    let mut next_start = Instant::now();

    loop {
        // A subscription that stopped reporting is dropped before the node is
        // visited: `maintain_node` replaces whatever is recorded, and a silent
        // entry it has already replaced can no longer be named here.
        for node_id in context.subscriptions.forget_silent() {
            log::info!("Node {} stopped reporting; will re-subscribe", node_id);
        }
        for ended in context.client_subscriptions.end_silent() {
            context.events.publish(ended);
        }
        // Forget nodes that have been removed, so the map cannot grow without
        // bound over a long run.
        attempts.retain(|node_id, _| context.nodes.contains(*node_id));

        let has_room = running.len() < NODES_AT_ONCE && Instant::now() >= next_start;
        // One being visited stays until that is over: it may have been too early.
        let still_wanted = |node_id: &u64| {
            context.nodes.contains(*node_id)
                && context.auto_subscribes(*node_id)
                && !context.subscriptions.is_live(*node_id)
        };
        awake.retain(still_wanted);
        due.retain(still_wanted);
        // A node that checked in is asleep again before there is room.
        let next = awake.iter().find(|id| !busy.contains(id)).copied();
        let next = next.or_else(|| {
            let mut due = due.iter();
            due.find(|id| has_room && !busy.contains(id)).copied()
        });
        let next = next.or_else(|| {
            let devices = context.nodes.devices().into_iter();
            devices
                .filter(|(node_id, _)| has_room && !busy.contains(node_id))
                .filter(|(node_id, _)| context.auto_subscribes(*node_id))
                // A node that is reporting for itself needs nothing from here.
                .filter(|(node_id, _)| !context.subscriptions.is_live(*node_id))
                .find(|(node_id, available)| match attempts.get(node_id) {
                    Some(last) if *available => last.at.elapsed() >= config.interval,
                    Some(last) => {
                        last.at.elapsed()
                            >= offline_retry_delay(last.misses, config.offline_interval)
                    }
                    None => true,
                })
                .map(|(node_id, _)| node_id)
        });
        if let Some(node_id) = next {
            awake.remove(&node_id);
            due.retain(|id| *id != node_id);
            busy.insert(node_id);
            next_start = Instant::now() + config.stagger;
            let context = &context;
            running.push(async move {
                let at = Instant::now();
                maintain_node(context, node_id).await;
                (node_id, at)
            });
        }

        let finished = async {
            match running.next().await {
                Some((node_id, at)) => Wake::Finished(node_id, at),
                None => std::future::pending().await,
            }
        };
        let checked_in = async { Wake::CheckedIn(context.next_awake().await) };
        let look_at = async { Wake::LookAt(context.next_due().await) };
        let time = async {
            // Not before the next node may start, and then once a second.
            let look_again = Instant::now() + Duration::from_secs(1);
            let paced = next_start > Instant::now();
            async_io::Timer::at(if paced { next_start } else { look_again }).await;
            Wake::Time
        };
        match or(finished, or(checked_in, or(look_at, time))).await {
            Wake::Finished(node_id, at) => {
                busy.remove(&node_id);
                let answered = context.nodes.get(node_id).is_some_and(|n| n.available);
                let misses = match attempts.get(&node_id) {
                    _ if answered => 0,
                    Some(last) => last.misses.saturating_add(1),
                    None => 1,
                };
                attempts.insert(node_id, Attempt { at, misses });
            }
            Wake::CheckedIn(node_id) => {
                awake.insert(node_id);
            }
            Wake::LookAt(node_id) => {
                if !due.contains(&node_id) {
                    due.push(node_id);
                }
            }
            Wake::Time => {}
        }
    }
}

enum Wake {
    Finished(u64, Instant),
    CheckedIn(u64),
    LookAt(u64),
    Time,
}

/// Bring one node back under a subscription, or fall back to reading it.
///
/// A failure to *reach* the node is not followed by a read: opening the CASE
/// session is the expensive part and it has just failed, and retrying it costs
/// the whole retransmit budget again.
///
/// Whatever subscription is recorded for the node is not working, or this
/// would not be running. It is not forgotten here: a new one replaces it on
/// success, and on failure it stays until the pass that finds it silent, which
/// is the pass that logs it.
pub async fn maintain_node(context: &Arc<ServerContext>, node_id: u64) {
    let ceiling = max_report_interval(context, node_id);
    subscribe_node(context, node_id, ceiling).await;
    // The first report of a node nothing was known of may show it to be sleepy.
    let known = max_report_interval(context, node_id);
    if known != ceiling && context.subscriptions.is_live(node_id) {
        // It may drop the first subscription before it confirms the second.
        context.subscriptions.forget(node_id);
        subscribe_node(context, node_id, known).await;
    }
}

async fn subscribe_node(context: &Arc<ServerContext>, node_id: u64, ceiling: u16) {
    match context
        .matter
        .subscribe(node_id, MIN_REPORT_INTERVAL_SECS, ceiling)
        .await
    {
        Ok(subscription) => {
            log::info!(
                "Node {} is reporting on subscription {} (at least every {}s)",
                node_id,
                subscription.subscription_id,
                subscription.max_interval_secs
            );
            // The device has dropped every other subscription for this one.
            for ended in context.client_subscriptions.end_node(node_id) {
                context.events.publish(ended);
            }
            if !context.auto_subscribes(node_id) {
                // Switched off meanwhile. The device ends it at its next report.
                return;
            }
            // Told apart before the node may report any more.
            let missed = context.missed_events(node_id, subscription.priming.events);
            context.subscriptions.established(
                node_id,
                subscription.subscription_id,
                Duration::from_secs(subscription.max_interval_secs as u64),
            );
            context.cameras.watch.note_events(&missed);
            // The priming report is a full read, so it is published the same
            // way a poll's answer would have been.
            if !subscription.priming.attributes.is_empty() {
                read_in_full(context, node_id, subscription.priming.attributes);
            }
            mark_available(context, node_id, true);
            for event in missed {
                updates::event_reported(context, event);
            }
        }
        Err(error) if unreachable(&error) => {
            log::debug!(
                "Node {} could not be reached to subscribe: {}",
                node_id,
                error
            );
            mark_available(context, node_id, false);
        }
        Err(error) => {
            log::debug!(
                "Node {} would not subscribe ({}); polling it instead",
                node_id,
                error
            );
            poll_node(context, node_id).await;
        }
    }
}

/// Whether an error means the node could not be reached at all, as opposed to
/// having answered and declined.
pub(crate) fn unreachable(error: &ApiError) -> bool {
    matches!(
        error.code,
        ProtocolError::NodeNotResolving | ProtocolError::NodeNotReady
    )
}

/// A node that did not answer a request has probably lost power, whatever its
/// subscription says. Have the monitor find out now rather than when the
/// subscription runs out. A sleepy node may only have been asleep, and would be
/// again when the monitor tries.
pub(crate) fn look_if_unreachable(context: &ServerContext, node_id: u64, error: &ApiError) {
    let node = context.nodes.get(node_id);
    let sleepy = node.is_some_and(|node| is_sleepy(&node));
    if unreachable(error) && !sleepy {
        context.subscriptions.forget(node_id);
        context.look_at(node_id);
    }
}

/// Read one node and publish whatever changed.
pub async fn poll_node(context: &Arc<ServerContext>, node_id: u64) {
    let paths = crate::matter::interaction::interview_paths();
    match context.matter.read_in_background(node_id, paths).await {
        Ok(attributes) => {
            if attributes.is_empty() {
                return;
            }
            read_in_full(context, node_id, attributes);
            mark_available(context, node_id, true);
        }
        Err(error) => {
            log::debug!("Node {} did not answer a poll: {}", node_id, error);
            mark_available(context, node_id, false);
        }
    }
}

/// Store what a full read of a node returned.
///
/// The first read of a node this server never read before, one adopted from
/// another server, is its interview rather than a change to it.
fn read_in_full(context: &ServerContext, node_id: u64, attributes: AttributesData) {
    if !context.nodes.awaiting_first_interview(node_id) {
        updates::reported(context, node_id, attributes, Coverage::Complete);
        return;
    }
    if let Ok(node) = updates::interviewed(context, node_id, attributes) {
        log::info!(
            "Node {} answered for the first time; interviewed {} attribute(s)",
            node_id,
            node.attributes.len()
        );
    }
}

/// Record reachability, announcing only a real transition.
fn mark_available(context: &Arc<ServerContext>, node_id: u64, available: bool) {
    let Some((node, changed)) = context.nodes.set_available(node_id, available) else {
        return;
    };
    if !changed {
        return;
    }
    log::info!(
        "Node {} is now {}",
        node_id,
        if available {
            "available"
        } else {
            "unavailable"
        }
    );
    context.nodes.save_soon();
    context.events.publish(Event::node_updated(&node));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::test_context;
    use crate::matter::actor;
    use crate::storage::StoredNode;
    use futures_lite::future::block_on;
    use serde_json::json;

    fn context_with_node() -> Arc<ServerContext> {
        let context = test_context();
        context.nodes.upsert(StoredNode::new(MatterNodeData::new(
            1,
            "2026-01-01T00:00:00.000Z".into(),
        )));
        Arc::new(context)
    }

    /// A node that is reporting for itself must not also be polled: the whole
    /// point of subscribing is that the traffic stops.
    #[test]
    fn a_reporting_node_is_left_alone() {
        let context = context_with_node();
        assert!(!context.subscriptions.is_live(1));
        context
            .subscriptions
            .established(1, 42, Duration::from_secs(300));
        assert!(context.subscriptions.is_live(1));
    }

    /// A context with devices 1 to `nodes`, and what the monitor asks of them.
    fn monitored(nodes: u64) -> (Arc<ServerContext>, async_channel::Receiver<actor::Request>) {
        let (matter, requests) = actor::channel();
        let mut context = test_context();
        context.matter = matter;
        for id in 1..=nodes {
            let node = MatterNodeData::new(id, "2026-01-01T00:00:00.000Z".into());
            context.nodes.upsert(StoredNode::new(node));
        }
        (Arc::new(context), requests)
    }

    fn quick() -> MonitorConfig {
        MonitorConfig {
            stagger: Duration::from_millis(5),
            ..MonitorConfig::default()
        }
    }

    /// The node the monitor asks to report next, within a second.
    async fn next_subscribed(
        requests: &async_channel::Receiver<actor::Request>,
    ) -> (u64, actor::Request) {
        let late = async {
            async_io::Timer::after(Duration::from_secs(1)).await;
            panic!("nothing was asked of any node");
        };
        let request = or(async { requests.recv().await.unwrap() }, late).await;
        match request.op() {
            actor::MatterOp::Subscribe { node_id, .. } => (*node_id, request),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_node_that_does_not_answer_holds_up_no_other() {
        let (context, requests) = monitored(3);
        let asked = async {
            let mut waiting = Vec::new();
            for _ in 0..3 {
                waiting.push(next_subscribed(&requests).await);
            }
            waiting.iter().map(|(id, _)| *id).collect::<Vec<_>>()
        };
        let monitor = async {
            run(context.clone(), quick()).await;
            unreachable!()
        };
        assert_eq!(block_on(or(asked, monitor)), [1, 2, 3]);
    }

    #[test]
    fn nodes_that_answer_at_once_are_still_spaced_out() {
        let (context, requests) = monitored(3);
        let config = MonitorConfig {
            stagger: Duration::from_millis(100),
            ..MonitorConfig::default()
        };
        let started = Instant::now();
        let driver = async {
            for _ in 0..3 {
                let (id, request) = next_subscribed(&requests).await;
                request.answer(Err(ApiError::node_not_resolving(id)));
            }
        };
        let monitor = async {
            run(context.clone(), config).await;
        };
        block_on(or(driver, monitor));
        assert!(started.elapsed() >= Duration::from_millis(200));
    }

    #[test]
    fn a_node_that_checks_in_is_visited_at_once() {
        let (context, requests) = monitored(1);
        let driver = async {
            let (_, request) = next_subscribed(&requests).await;
            request.answer(Err(ApiError::node_not_resolving(1)));
            // Unavailable now, and not due again for fifteen seconds.
            async_io::Timer::after(Duration::from_millis(50)).await;
            assert!(requests.is_empty());

            context.note_check_in(1, std::time::SystemTime::now());
            let (_, request) = next_subscribed(&requests).await;

            // Checking in again while that visit is under way counts too.
            context.note_check_in(1, std::time::SystemTime::now());
            async_io::Timer::after(Duration::from_millis(50)).await;
            request.answer(Err(ApiError::node_not_resolving(1)));
            assert_eq!(next_subscribed(&requests).await.0, 1);
        };
        let monitor = async {
            run(context.clone(), quick()).await;
        };
        block_on(or(driver, monitor));
    }

    /// A node that was removed may still report, and is none of our business.
    #[test]
    fn a_node_that_is_not_known_is_not_visited() {
        let (context, requests) = monitored(0);
        context.note_check_in(1, std::time::SystemTime::now());
        let wait = async {
            async_io::Timer::after(Duration::from_millis(50)).await;
        };
        block_on(or(wait, run(context.clone(), quick())));
        assert!(requests.is_empty());
    }

    /// What a mains-powered Thread bulb reports: a router, with neither ICD
    /// Management nor a Power Source cluster.
    fn bulb(role: u8) -> AttributesData {
        AttributesData::from([
            (
                "0/29/1".into(),
                json!([29, 31, 40, 48, 49, 51, 53, 60, 62, 63]),
            ),
            ("0/53/1".into(), json!(role)),
            ("1/6/0".into(), json!(true)),
        ])
    }

    fn ceiling(request: &actor::Request) -> u16 {
        match request.op() {
            actor::MatterOp::Subscribe { terms, .. } => terms.max_interval_secs,
            other => panic!("unexpected {other:?}"),
        }
    }

    /// The ceiling the monitor asks of a node with these attributes.
    fn asked(node_id: u64, attributes: AttributesData) -> u16 {
        let (context, requests) = monitored(0);
        let mut node = MatterNodeData::new(node_id, "2026-01-01T00:00:00.000Z".into());
        node.attributes = attributes;
        context.nodes.upsert(StoredNode::new(node));
        let driver = async { ceiling(&next_subscribed(&requests).await.1) };
        block_on(or(driver, async {
            run(context.clone(), quick()).await;
            unreachable!()
        }))
    }

    #[test]
    fn a_node_that_is_always_on_must_report_every_minute() {
        for role in [3, 4, 5, 6] {
            assert!((60..=70).contains(&asked(1, bulb(role))), "role {role}");
        }
        // No Thread at all: Wi-Fi or Ethernet.
        let wifi = AttributesData::from([("1/6/0".into(), json!(true))]);
        assert!((60..=70).contains(&asked(1, wifi)));
        // Nodes commissioned one after the other do not all report together.
        let asked: BTreeSet<u16> = (1..=11).map(|id| asked(id, bulb(5))).collect();
        assert_eq!(asked, (60..=70).collect());
    }

    #[test]
    fn a_sleepy_node_is_not_woken_every_minute() {
        assert_eq!(asked(1, bulb(2)), 300);
        let mut icd = bulb(5);
        icd.insert("0/70/0".into(), json!(3600));
        assert_eq!(asked(1, icd), 300);
    }

    /// A Wi-Fi lock may have no ICD Management cluster, but does say that it has
    /// a battery.
    #[test]
    fn a_node_on_a_battery_is_not_woken_every_minute() {
        const BATTERY: (u8, u8) = (2, 1);
        const WIRED: (u8, u8) = (1, 1);
        const UNPLUGGED: (u8, u8) = (1, 3);
        let node = |sources: &[(u8, u8)]| {
            let mut node = MatterNodeData::new(1, "2026-01-01T00:00:00.000Z".into());
            for (endpoint, (features, status)) in sources.iter().enumerate() {
                let path = |attribute| format!("{endpoint}/47/{attribute}");
                node.attributes.insert(path(65532), json!(features));
                node.attributes.insert(path(0), json!(status));
            }
            node
        };
        assert_eq!(asked(1, node(&[BATTERY]).attributes), 300);
        assert!(is_sleepy(&node(&[UNPLUGGED, BATTERY])));
        assert!(!is_sleepy(&node(&[WIRED])));
        assert!(!is_sleepy(&node(&[BATTERY, WIRED])));

        let mut bridge = node(&[BATTERY, BATTERY]);
        bridge.is_bridge = true;
        assert!(!is_sleepy(&bridge), "the batteries are behind the bridge");
    }

    /// Nothing is known of a node before its first interview. It is asked for
    /// the short interval, and asked again at once if it proves to be sleepy.
    #[test]
    fn a_node_that_proves_to_be_sleepy_is_asked_again() {
        let first_answer = |role| {
            let (context, requests) = monitored(1);
            let driver = async {
                let (_, request) = next_subscribed(&requests).await;
                assert!((60..=70).contains(&ceiling(&request)));
                request.answer(Ok(actor::MatterOutcome::Subscribed(
                    crate::matter::read::Subscription {
                        subscription_id: 1,
                        max_interval_secs: 60,
                        priming: crate::matter::read::Report {
                            attributes: bulb(role),
                            events: Vec::new(),
                            ..Default::default()
                        },
                    },
                )));
                async_io::Timer::after(Duration::from_millis(100)).await;
                requests.try_recv().ok().map(|request| ceiling(&request))
            };
            block_on(or(driver, async {
                run(context.clone(), quick()).await;
                unreachable!()
            }))
        };
        assert_eq!(first_answer(2), Some(300));
        assert_eq!(first_answer(5), None);
    }

    /// The device may drop the first subscription as soon as it is asked for
    /// another, so if it is lost at that moment neither can be counted on.
    #[test]
    fn a_sleepy_node_lost_while_asked_again_is_not_taken_to_be_reporting() {
        let (context, requests) = monitored(1);
        let driver = async {
            let (_, request) = next_subscribed(&requests).await;
            request.answer(Ok(actor::MatterOutcome::Subscribed(
                crate::matter::read::Subscription {
                    subscription_id: 1,
                    max_interval_secs: 60,
                    priming: crate::matter::read::Report {
                        attributes: bulb(2),
                        events: Vec::new(),
                        ..Default::default()
                    },
                },
            )));
            let (_, request) = next_subscribed(&requests).await;
            // Being asked again is nothing a client has to know of.
            assert!(context.nodes.get(1).unwrap().available);
            request.answer(Err(ApiError::node_not_resolving(1)));
            async_io::Timer::after(Duration::from_millis(50)).await;
            assert!(!context.nodes.get(1).unwrap().available);
            assert!(!context.subscriptions.is_live(1));

            context.look_at(1);
            next_subscribed(&requests).await;
        };
        block_on(or(driver, run(context.clone(), quick())));
    }

    /// A device remembers its last events, and tells them all to a new
    /// subscriber. Those from before the server knew it are old, and those the
    /// server has heard of are not news.
    #[test]
    fn what_happened_while_a_node_was_not_subscribed_to_is_made_up_for() {
        let (context, requests) = monitored(1);
        let events = context.events.subscribe();
        let remembers = |numbers: std::ops::RangeInclusive<u64>| {
            let event = |event_number| crate::protocol::model::MatterNodeEvent {
                node_id: 1,
                endpoint_id: 1,
                cluster_id: 59,
                event_id: 1,
                event_number,
                priority: 1,
                timestamp: 0,
                timestamp_type: 1,
                data: json!({ "newPosition": 1 }),
            };
            crate::matter::read::Subscription {
                subscription_id: 1,
                max_interval_secs: 60,
                priming: crate::matter::read::Report {
                    attributes: AttributesData::new(),
                    events: numbers.map(event).collect(),
                    ..Default::default()
                },
            }
        };
        let driver = async {
            for subscription in [remembers(1..=3), remembers(1..=5), remembers(4..=5)] {
                let (_, request) = next_subscribed(&requests).await;
                request.answer(Ok(actor::MatterOutcome::Subscribed(subscription)));
                async_io::Timer::after(Duration::from_millis(50)).await;
                context.subscriptions.forget(1);
                context.look_at(1);
            }
        };
        block_on(or(driver, run(context.clone(), quick())));
        let mut heard = Vec::new();
        while let Ok(event) = events.try_recv() {
            let event: serde_json::Value = serde_json::from_str(event.text()).unwrap();
            if event["event"] == json!("node_event") {
                heard.push(event["data"]["event_number"].clone());
            }
        }
        assert_eq!(heard, [4, 5]);
    }

    /// Have `nodes` fail their first visit, so that none is due for a while.
    async fn all_fail_once(nodes: u64, requests: &async_channel::Receiver<actor::Request>) {
        for _ in 0..nodes {
            let (id, request) = next_subscribed(requests).await;
            request.answer(Err(ApiError::node_not_resolving(id)));
        }
        async_io::Timer::after(Duration::from_millis(50)).await;
        assert!(requests.is_empty());
    }

    /// Lamps that all come back after a power cut wait for room, and then get
    /// their turn in the order they came. A node that checks in cannot wait.
    #[test]
    fn nodes_to_look_at_wait_for_room_but_one_that_checks_in_does_not() {
        let (context, requests) = monitored(7);
        let driver = async {
            all_fail_once(7, &requests).await;
            for id in [6, 5, 4, 3, 2, 1] {
                context.look_at(id);
            }
            let mut visits = Vec::new();
            for expected in [6, 5, 4, 3] {
                let (id, request) = next_subscribed(&requests).await;
                assert_eq!(id, expected);
                visits.push(request);
            }
            async_io::Timer::after(Duration::from_millis(100)).await;
            assert!(requests.is_empty(), "more than {NODES_AT_ONCE} at once");

            context.note_check_in(7, std::time::SystemTime::now());
            let (id, request) = next_subscribed(&requests).await;
            assert_eq!(id, 7);
            request.answer(Err(ApiError::node_not_resolving(7)));

            let mut last = Vec::new();
            for (visit, expected) in visits.into_iter().zip([2, 1]) {
                visit.answer(Err(ApiError::node_not_resolving(0)));
                let (id, request) = next_subscribed(&requests).await;
                assert_eq!(id, expected);
                last.push(request);
            }
        };
        block_on(or(driver, run(context.clone(), quick())));
    }

    #[test]
    fn nodes_to_look_at_are_spaced_out() {
        let (context, requests) = monitored(3);
        let config = MonitorConfig {
            stagger: Duration::from_millis(100),
            ..MonitorConfig::default()
        };
        let driver = async {
            all_fail_once(3, &requests).await;
            async_io::Timer::after(config.stagger).await;
            let started = Instant::now();
            for id in 1..=3 {
                context.look_at(id);
            }
            let (_, _first) = next_subscribed(&requests).await;
            assert!(started.elapsed() < config.stagger, "there was room");
            let (_, _second) = next_subscribed(&requests).await;
            let (_, _third) = next_subscribed(&requests).await;
            assert!(started.elapsed() >= 2 * config.stagger);
        };
        block_on(or(driver, run(context.clone(), config)));
    }

    /// Whether a failure means "could not reach it" — which must not be
    /// followed by a read that would pay the same cost again — or "reached it
    /// and it said no", which polling can still work around.
    #[test]
    fn only_a_session_failure_stops_the_fallback_read() {
        assert!(unreachable(&ApiError::node_not_resolving(1)));
        assert!(unreachable(&ApiError::node_not_ready(1)));
        assert!(!unreachable(&ApiError::sdk("the device refused")));
        assert!(!unreachable(&ApiError::invalid_args("bad path")));
    }

    #[test]
    fn a_changed_attribute_produces_an_event() {
        let context = context_with_node();
        let events = context.events.subscribe();

        let mut attributes = AttributesData::new();
        attributes.insert("1/6/0".into(), json!(true));
        updates::reported(&context, 1, attributes.clone(), Coverage::Complete);

        let mut seen = Vec::new();
        while let Ok(event) = events.try_recv() {
            seen.push(event.name().to_string());
        }
        assert_eq!(
            seen,
            vec!["endpoint_added", "attribute_updated", "node_updated"]
        );

        // Polling again with the same values is silent.
        updates::reported(&context, 1, attributes, Coverage::Complete);
        assert!(events.try_recv().is_err());
    }

    #[test]
    fn a_nodes_first_read_arrives_as_one_complete_update() {
        // An adopted node: known to be on the fabric, never read from.
        let context = test_context();
        let mut imported =
            StoredNode::new(MatterNodeData::new(7, "2023-11-14T22:13:20.000Z".into()));
        imported.data.available = false;
        context.nodes.upsert(imported);
        let context = Arc::new(context);
        let events = context.events.subscribe();

        assert!(context.nodes.awaiting_first_interview(7));

        let mut attributes = AttributesData::new();
        attributes.insert("0/29/0".into(), json!([{ "0": 22, "1": 1 }]));
        attributes.insert("1/6/0".into(), json!(true));
        read_in_full(&context, 7, attributes);

        // One event, carrying the whole node: a client that received this node
        // with no attributes has no endpoints for per-attribute events to
        // land on, and rebuilds it from this instead.
        let event = events.try_recv().unwrap();
        assert_eq!(event.name(), "node_updated");
        assert_eq!(event.payload["data"]["node_id"], json!(7));
        assert_eq!(event.payload["data"]["attributes"]["1/6/0"], json!(true));
        assert_eq!(event.payload["data"]["interview_version"], json!(1));
        assert!(events.try_recv().is_err(), "exactly one event");

        // And it is no longer a first read, so ordinary polling takes over.
        assert!(!context.nodes.awaiting_first_interview(7));
        assert_eq!(
            context.nodes.get(7).unwrap().date_commissioned,
            "2023-11-14T22:13:20.000Z",
            "the commissioning date is history, not something an interview sets"
        );
    }

    #[test]
    fn availability_transitions_are_announced_once() {
        let context = context_with_node();
        let events = context.events.subscribe();

        mark_available(&context, 1, false);
        let event = events.try_recv().unwrap();
        assert_eq!(event.name(), "node_updated");
        assert_eq!(event.payload["data"]["available"], json!(false));

        // No further event while it stays unavailable.
        mark_available(&context, 1, false);
        assert!(events.try_recv().is_err());

        mark_available(&context, 1, true);
        assert_eq!(
            events.try_recv().unwrap().payload["data"]["available"],
            json!(true)
        );
    }

    /// Regression: the Shelly plug's first real subscription report.
    ///
    /// A device reports only what changed. Applied as though it were a poll's
    /// wildcard read, the two attributes in that report replaced all 179 the
    /// interview had stored, and endpoint 0 — which reported nothing, because
    /// nothing on it changed — was announced as removed.
    #[test]
    fn a_subscription_report_does_not_erase_what_it_does_not_mention() {
        let context = context_with_node();

        let mut interviewed = AttributesData::new();
        interviewed.insert("0/40/1".into(), json!("Shelly"));
        interviewed.insert("0/40/3".into(), json!("Shelly Plug S Gen3"));
        interviewed.insert("1/5/3".into(), json!(false));
        interviewed.insert("1/6/0".into(), json!(false));
        updates::reported(&context, 1, interviewed, Coverage::Complete);

        let events = context.events.subscribe();

        // What the device actually sent when its button was pressed.
        let mut report = AttributesData::new();
        report.insert("1/6/0".into(), json!(true));
        updates::reported(&context, 1, report, Coverage::Partial);

        let node = context.nodes.get(1).unwrap();
        assert_eq!(
            node.attributes.len(),
            4,
            "the report replaced the node instead of updating it: {:?}",
            node.attributes
        );
        assert_eq!(node.attributes.get("1/6/0"), Some(&json!(true)));
        assert_eq!(node.attributes.get("0/40/1"), Some(&json!("Shelly")));

        let seen: Vec<String> = std::iter::from_fn(|| events.try_recv().ok())
            .map(|event| event.name().to_string())
            .collect();
        assert!(
            !seen.iter().any(|name| name == "endpoint_removed"),
            "a delta cannot remove an endpoint: {:?}",
            seen
        );
        assert_eq!(seen, vec!["attribute_updated", "node_updated"]);
    }

    #[test]
    fn polling_an_unknown_node_is_harmless() {
        let context = context_with_node();
        let events = context.events.subscribe();
        mark_available(&context, 99, true);
        updates::reported(&context, 99, AttributesData::new(), Coverage::Complete);
        assert!(events.try_recv().is_err());
    }

    #[test]
    fn offline_nodes_are_polled_less_often() {
        let config = MonitorConfig::default();
        assert!(config.offline_interval > config.interval);
    }

    #[test]
    fn a_silent_node_is_retried_soon_and_then_less_and_less() {
        let delays = |longest| {
            [1, 2, 3, 4, 5, 6, u32::MAX]
                .map(|misses| offline_retry_delay(misses, Duration::from_secs(longest)).as_secs())
        };
        assert_eq!(delays(300), [15, 30, 60, 120, 240, 300, 300]);
        assert_eq!(delays(10), [10; 7]);
    }
}
