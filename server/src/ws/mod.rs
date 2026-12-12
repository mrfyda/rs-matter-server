//! The server: listener, Matter runtime, and connection dispatch.
//!
//! Everything that touches `Matter` — the transport, mDNS, and the controller
//! actor — is polled on one executor thread, because `Matter` is `!Send`.
//! Connections run on their own threads and reach it only through the actor's
//! channel.

pub mod connection;
pub mod http;

use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use anyhow::{Context, Result};
use async_io::Async;
use futures_lite::future::block_on;

use rand_core_10::UnwrapErr;
use rs_matter::crypto::{default_crypto, Crypto};
use rs_matter::dm::devices::test::DAC_PRIVKEY;
#[cfg(all(feature = "bluetooth", target_os = "linux"))]
use rs_matter::transport::network::btp::Btp;
#[cfg(target_os = "macos")]
use rs_matter::transport::network::mdns::astro::AstroMdns;
#[cfg(not(target_os = "macos"))]
use rs_matter::transport::network::mdns::builtin::{BuiltinMdns, Host};
use rs_matter::transport::network::tcp::TcpNetwork;
use rs_matter::transport::network::{Address, ChainedNetwork};

use crate::api::{RuntimeInfo, ServerContext};
use crate::matter::actor::{self, ActorContext};
use crate::matter::controller::MatterController;
use crate::matter::responder;
use crate::monitor::{self, MonitorConfig};
use crate::protocol::events::Event;
use crate::storage::{ConfigStore, NodeStore};

/// Everything the server needs to start.
pub struct ServerConfig {
    pub listen: SocketAddr,
    pub runtime: RuntimeInfo,
    pub console_loglevel: String,
    pub monitor: MonitorConfig,
}

/// Start the server and run until the Matter transport stops.
pub async fn run(
    config: ServerConfig,
    controller: MatterController,
    nodes: Arc<NodeStore>,
    store: Arc<ConfigStore>,
) -> Result<()> {
    let listener = TcpListener::bind(config.listen)?;
    listener.set_nonblocking(true)?;
    let listener = Async::new(listener)?;

    let MatterController {
        matter,
        issuer_private_key,
        storage_path,
        origin: _,
    } = controller;

    // The port a device will look for. It is what mDNS advertises for this
    // node, so binding anything else — an ephemeral port, say — would publish
    // an address nothing answers on, and every device-initiated exchange (an
    // OTA download, an ICD following up) would arrive nowhere.
    let matter_port = matter.port();
    let matter_socket =
        Async::<UdpSocket>::bind(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, matter_port, 0, 0))
            .with_context(|| {
                format!(
                    "binding the Matter port {}. Another Matter stack — a matterjs-server \
             or python-matter-server on this host — may already have it; \
             --matter-port moves this one",
                    matter_port
                )
            })?;

    // The same port over TCP, which is what the operational record advertises
    // and what a peer uses for a payload MRP cannot carry: a camera's SDP
    // offer is several kilobytes against MRP's roughly one.
    let matter_tcp = MatterTcp::new(
        Async::<TcpListener>::bind(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, matter_port, 0, 0))
            .with_context(|| format!("binding the Matter port {} for TCP", matter_port))?,
    );
    let crypto = default_crypto(UnwrapErr(getrandom::SysRng), DAC_PRIVKEY);

    let (handle, requests) = actor::channel();
    let monitor_config = config.monitor;
    let context = Arc::new(ServerContext::new(
        handle,
        nodes,
        store,
        config.runtime,
        config.console_loglevel,
    ));

    // Attribute monitoring runs off the Matter thread: it holds only the actor
    // handle, so it queues work exactly as a connection does.
    {
        let context = context.clone();
        thread::spawn(move || block_on(monitor::run(context, monitor_config)));
    }

    // Time synchronization, when asked for, is driven by the event stream and
    // reaches devices through the actor handle, like the monitor.
    if context.runtime.time_sync_enabled {
        let context = context.clone();
        thread::spawn(move || block_on(crate::time_sync::run(context)));
    }

    // The topology watcher only reads the node store and the event stream, so
    // it needs neither Matter nor a connection.
    {
        let context = context.clone();
        thread::spawn(move || block_on(crate::api::network::watch_topology(context)));
    }

    // Prepared before the actor context, which borrows the BTP state machine
    // out of it.
    let ble = prepare_ble();

    let shutdown = Arc::new(AtomicBool::new(false));
    // rs-matter's crypto backend is not `Clone`, but `&C` implements `Crypto`
    // and is `Copy`, so the actor holds a reference and the transport keeps
    // the backend itself.
    // The responder persists into the same directory, so the actor takes a
    // clone rather than the only copy.
    let responder_storage = storage_path.clone();
    let actor_context = ActorContext {
        matter: &matter,
        crypto: &crypto,
        issuer_private_key: &issuer_private_key,
        storage_path,
        #[cfg(all(feature = "bluetooth", target_os = "linux"))]
        btp: &ble.btp,
    };

    // mDNS is set up before the run loop rather than inside it. Matter cannot
    // work without it — devices are found and reached by mDNS — so failing to
    // start it is a startup error, and the operator needs to be told why
    // instead of watching the process exit after a lone log line.
    let mdns = prepare_mdns()?;

    // `or` polls both branches and returns when either finishes. The transport,
    // mDNS, responder, actor, and accept loops are all long-lived, so any of
    // them exiting ends the server — which is what should happen if the radio
    // stops.
    //
    // The responder shares this thread with the transport and the actor
    // deliberately: `Matter` is `!Send`, and rs-matter's responder is written
    // as one future running several handlers concurrently, so it needs no
    // thread or executor of its own.
    let network = futures_lite::future::or(
        run_transport(&matter, &crypto, &matter_socket, &matter_tcp, &ble),
        futures_lite::future::or(
            run_mdns(&matter, &crypto, &mdns),
            responder::run(&matter, &crypto, responder_storage, context.clone()),
        ),
    );
    let work = futures_lite::future::or(
        actor::run(actor_context, requests),
        accept_loop(listener, shutdown.clone(), context.clone()),
    );
    futures_lite::future::or(network, work).await;

    // Tell every listening client before the socket goes away; a client that
    // sees this reconnects instead of waiting for a timeout.
    context.events.publish(Event::server_shutdown());
    shutdown.store(true, Ordering::SeqCst);
    // Whatever the last reports changed and the writer has not yet written.
    if let Err(error) = context.nodes.flush() {
        log::warn!("Could not persist node state at shutdown: {}", error);
    }
    Ok(())
}

/// Run the Matter transport with BTP and TCP chained in next to UDP.
///
/// Chaining is what keeps everything above the transport transport-agnostic: a
/// device reached over Bluetooth, or a peer that answered over TCP, is just
/// another `Address`, so the flow in `matter::commissioning` does not care
/// which it is. Multicast stays on the UDP socket alone — neither `Btp` nor
/// `TcpNetwork` has a `NetworkMulticast` impl, and mDNS has no business on a
/// GATT link or a stream.
#[cfg(all(feature = "bluetooth", target_os = "linux"))]
async fn run_transport<C: Crypto>(
    matter: &rs_matter::Matter<'_>,
    crypto: &C,
    socket: &Async<UdpSocket>,
    tcp: &MatterTcp,
    ble: &BleSetup,
) {
    // Two chains rather than one: `run` takes send and receive separately, and
    // each needs its own value to borrow mutably.
    let send = ChainedNetwork::new(
        Address::is_btp,
        &ble.btp,
        ChainedNetwork::new(Address::is_tcp, tcp, socket),
    );
    let recv = ChainedNetwork::new(
        Address::is_btp,
        &ble.btp,
        ChainedNetwork::new(Address::is_tcp, tcp, socket),
    );

    if let Err(error) = matter.run(crypto, send, recv, socket).await {
        log::error!("Matter transport stopped: {:?}", error);
    }
}

#[cfg(not(all(feature = "bluetooth", target_os = "linux")))]
async fn run_transport<C: Crypto>(
    matter: &rs_matter::Matter<'_>,
    crypto: &C,
    socket: &Async<UdpSocket>,
    tcp: &MatterTcp,
    _ble: &BleSetup,
) {
    let send = ChainedNetwork::new(Address::is_tcp, tcp, socket);
    let recv = ChainedNetwork::new(Address::is_tcp, tcp, socket);

    if let Err(error) = matter.run(crypto, send, recv, socket).await {
        log::error!("Matter transport stopped: {:?}", error);
    }
}

/// How many TCP connections this node keeps at once.
///
/// A stream is opened per peer that needs one, and only for a payload too
/// large for MRP — a camera's SDP, in practice. Four is more cameras than a
/// home has and still a bounded amount of buffer.
type MatterTcp = TcpNetwork<4>;

/// What the Bluetooth transport needs before the run loop starts.
///
/// `Btp` is the protocol state machine, not a connection: it is chained into
/// the transport once and lives for the process, while the per-device GATT
/// connection comes and goes with each commissioning. It holds a single
/// session, so one Bluetooth commissioning runs at a time.
#[cfg(all(feature = "bluetooth", target_os = "linux"))]
struct BleSetup {
    btp: Btp,
}

/// Bluetooth compiled out: nothing to prepare, and `run_transport` ignores it.
#[cfg(not(all(feature = "bluetooth", target_os = "linux")))]
struct BleSetup;

#[cfg(all(feature = "bluetooth", target_os = "linux"))]
fn prepare_ble() -> BleSetup {
    let btp = Btp::new();
    // Central role: a controller reaches out to a device, rather than
    // advertising and waiting to be found the way an accessory does.
    btp.set_initiator(true);

    BleSetup { btp }
}

#[cfg(not(all(feature = "bluetooth", target_os = "linux")))]
fn prepare_ble() -> BleSetup {
    BleSetup
}

/// What mDNS needs before the run loop starts. macOS delegates to the system
/// responder and so has nothing to prepare.
#[cfg(target_os = "macos")]
struct MdnsSetup;

#[cfg(target_os = "macos")]
fn prepare_mdns() -> Result<MdnsSetup> {
    Ok(MdnsSetup)
}

#[cfg(target_os = "macos")]
async fn run_mdns<C: Crypto>(matter: &rs_matter::Matter<'_>, _crypto: &C, _setup: &MdnsSetup) {
    // macOS routes mDNS through the system responder; a second responder on
    // port 5353 would conflict with it.
    let mut mdns = AstroMdns::new();
    if let Err(error) = mdns.run(matter).await {
        log::error!("mDNS stopped: {:?}", error);
    }
}

/// The interface and socket the responder runs on.
#[cfg(not(target_os = "macos"))]
struct MdnsSetup {
    interface: MdnsInterface,
    socket: Async<UdpSocket>,
    hostname: String,
}

/// Choose an interface and bind the responder's socket.
///
/// Matter is IPv6-first, so this is one dual-stack socket joined to both the
/// IPv4 and IPv6 mDNS groups. `SO_REUSEPORT` matters in deployment rather than
/// in tests: hosts that matter here — Raspberry Pi OS, Home Assistant OS — run
/// `avahi-daemon`, which already holds port 5353.
///
/// Both failures are diagnosed rather than logged and shrugged off. Matter
/// finds and reaches devices over mDNS, so a server that cannot start it is
/// not going to work, and the operator needs to know why.
#[cfg(not(target_os = "macos"))]
fn prepare_mdns() -> Result<MdnsSetup> {
    let interface = select_interface().map_err(|error| {
        anyhow::anyhow!(
            "Cannot start mDNS: {error}. Matter finds and reaches devices over mDNS \
             on an IPv6-capable interface, so the server cannot run without one. In \
             a container this usually means bridge networking — run it with host \
             networking instead."
        )
    })?;
    log::info!(
        "Using interface {} ({} / {}) for mDNS",
        interface.name,
        interface.ipv4,
        interface
            .ipv6
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    );

    let socket = bind_mdns_socket(&interface).map_err(|error| {
        anyhow::anyhow!(
            "Cannot bind the mDNS socket on port 5353: {error}. Another mDNS responder \
             may be holding it without SO_REUSEPORT."
        )
    })?;

    Ok(MdnsSetup {
        interface,
        socket,
        hostname: std::env::var("HOSTNAME").unwrap_or_else(|_| "rs-matter-server".to_string()),
    })
}

#[cfg(not(target_os = "macos"))]
async fn run_mdns<C: Crypto>(matter: &rs_matter::Matter<'_>, crypto: &C, setup: &MdnsSetup) {
    let host = Host {
        hostname: &setup.hostname,
        ip: setup.interface.ipv4,
        ipv6: &setup.interface.ipv6,
    };
    if let Err(error) = BuiltinMdns::new()
        .run(
            &setup.socket,
            &setup.socket,
            &host,
            Some(setup.interface.ipv4),
            Some(setup.interface.index),
            matter,
            crypto,
        )
        .await
    {
        log::error!("mDNS stopped: {:?}", error);
    }
}

/// The interface mDNS advertises and listens on.
#[cfg(not(target_os = "macos"))]
struct MdnsInterface {
    name: String,
    index: u32,
    ipv4: std::net::Ipv4Addr,
    /// Every IPv6 address advertised in the host's AAAA records, routable
    /// ones first. See [`advertised_ipv6`].
    ipv6: Vec<Ipv6Addr>,
}

/// Pick the first interface that is up, not loopback, and has both an IPv4 and
/// an IPv6 address — Matter needs IPv6 to reach devices, and mDNS needs IPv4
/// for the v4 group.
///
/// `getifaddrs` reports one entry per address, so an interface with both
/// families appears more than once. This walks the list once and groups the
/// entries by interface, keeping the first IPv4 address and every IPv6 one.
/// Interfaces are then considered in the order they were first seen, and the
/// chosen one's IPv6 addresses are filtered and ordered by [`advertised_ipv6`].
#[cfg(not(target_os = "macos"))]
fn select_interface() -> anyhow::Result<MdnsInterface> {
    use nix::net::if_::InterfaceFlags;

    /// An interface as it is being assembled from its addresses. Either family
    /// may still be missing, in which case the interface is unusable.
    struct Candidate {
        name: String,
        ipv4: Option<std::net::Ipv4Addr>,
        ipv6: Vec<Ipv6Addr>,
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    let flags = read_ipv6_flags();

    for entry in nix::ifaddrs::getifaddrs()? {
        if !entry.flags.contains(InterfaceFlags::IFF_UP)
            || entry
                .flags
                .intersects(InterfaceFlags::IFF_LOOPBACK | InterfaceFlags::IFF_POINTOPOINT)
        {
            continue;
        }

        let Some(address) = entry.address.as_ref() else {
            continue;
        };

        // Found by index rather than `iter_mut().find()`, which would hold the
        // borrow across the push in the `None` arm.
        let candidate = match candidates
            .iter()
            .position(|candidate| candidate.name == entry.interface_name)
        {
            Some(index) => &mut candidates[index],
            None => {
                candidates.push(Candidate {
                    name: entry.interface_name.clone(),
                    ipv4: None,
                    ipv6: Vec::new(),
                });
                candidates.last_mut().expect("just pushed")
            }
        };

        if let Some(ipv4) = address.as_sockaddr_in() {
            candidate.ipv4.get_or_insert(ipv4.ip());
        } else if let Some(ipv6) = address.as_sockaddr_in6() {
            if !candidate.ipv6.contains(&ipv6.ip()) {
                candidate.ipv6.push(ipv6.ip());
            }
        }
    }

    candidates
        .into_iter()
        .find_map(|candidate| {
            let ipv4 = candidate.ipv4?;
            let ipv6 = advertised_ipv6(candidate.ipv6, |address| {
                flags.get(&(candidate.name.clone(), *address)).copied()
            });
            if ipv6.is_empty() {
                return None;
            }
            Some(MdnsInterface {
                index: nix::net::if_::if_nametoindex(candidate.name.as_str()).unwrap_or(0),
                name: candidate.name,
                ipv4,
                ipv6,
            })
        })
        .ok_or_else(|| anyhow::anyhow!("no interface is up with both an IPv4 and an IPv6 address"))
}

/// The IPv6 addresses to advertise, in the order to advertise them.
///
/// All of them, as rs-matter asks: a peer on this link reaches the host by
/// its link-local address, but one on the far side of a router — a Thread
/// device fetching a firmware image or checking in, which reaches this host
/// through its border router — can only use a routable one, and the first
/// address the OS listed is as likely as not to be `fe80::`. The list also
/// feeds rs-matter's own resolver, which prefers a peer address sharing a /64
/// with one of these.
///
/// Routable addresses go first, unique local ahead of global: a Thread border
/// router routes the whole of `fc00::/7` into its mesh whether or not the
/// infrastructure link has a route to the internet, while a global address is
/// reachable from the mesh only when it does. Within a tier the OS's order is
/// kept.
///
/// Left out are addresses a device must not cache: temporary (privacy)
/// addresses rotate, deprecated ones are on their way out, and one that
/// failed duplicate address detection belongs to someone else. `flags` gives
/// the kernel's `IFA_F_*` bits for an address where they are known.
#[cfg(not(target_os = "macos"))]
fn advertised_ipv6(
    addresses: Vec<Ipv6Addr>,
    flags: impl Fn(&Ipv6Addr) -> Option<u8>,
) -> Vec<Ipv6Addr> {
    const IFA_F_TEMPORARY: u8 = 0x01;
    const IFA_F_DADFAILED: u8 = 0x08;
    const IFA_F_DEPRECATED: u8 = 0x20;
    const UNUSABLE: u8 = IFA_F_TEMPORARY | IFA_F_DADFAILED | IFA_F_DEPRECATED;

    let mut ranked: Vec<(u8, Ipv6Addr)> = addresses
        .into_iter()
        .filter(|address| flags(address).is_none_or(|bits| bits & UNUSABLE == 0))
        .filter_map(|address| {
            let tier = if address.is_unique_local() {
                0
            } else if address.segments()[0] & 0xe000 == 0x2000 {
                1
            } else if address.is_unicast_link_local() {
                2
            } else {
                return None;
            };
            Some((tier, address))
        })
        .collect();
    ranked.sort_by_key(|(tier, _)| *tier);
    ranked.into_iter().map(|(_, address)| address).collect()
}

/// The kernel's flags for every IPv6 address, keyed by interface and address.
///
/// `getifaddrs` does not carry them; Linux publishes them in
/// `/proc/net/if_inet6`, one address per line: the address as 32 hex digits,
/// then the interface index, prefix length, scope and flags in hex, then the
/// interface name. Anywhere that file cannot be read, nothing is known and no
/// address is filtered on its flags.
#[cfg(not(target_os = "macos"))]
fn read_ipv6_flags() -> std::collections::BTreeMap<(String, Ipv6Addr), u8> {
    std::fs::read_to_string("/proc/net/if_inet6")
        .map(|text| parse_ipv6_flags(&text))
        .unwrap_or_default()
}

#[cfg(not(target_os = "macos"))]
fn parse_ipv6_flags(text: &str) -> std::collections::BTreeMap<(String, Ipv6Addr), u8> {
    text.lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let [address, _index, _prefix, _scope, flags, name] = fields[..] else {
                return None;
            };
            let address = u128::from_str_radix(address, 16).ok()?;
            let flags = u8::from_str_radix(flags, 16).ok()?;
            Some(((name.to_string(), Ipv6Addr::from(address)), flags))
        })
        .collect()
}

#[cfg(not(target_os = "macos"))]
fn bind_mdns_socket(interface: &MdnsInterface) -> anyhow::Result<Async<UdpSocket>> {
    use rs_matter::transport::network::mdns::{
        MDNS_IPV4_BROADCAST_ADDR, MDNS_IPV6_BROADCAST_ADDR, MDNS_SOCKET_DEFAULT_BIND_ADDR,
    };
    use socket2::{Domain, Protocol, Socket, Type};

    let socket = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    // Lets the responder share port 5353 with the host's own mDNS daemon.
    socket.set_reuse_port(true)?;
    // Dual stack, so one socket carries both mDNS groups.
    socket.set_only_v6(false)?;
    socket.bind(&MDNS_SOCKET_DEFAULT_BIND_ADDR.into())?;

    let socket = Async::<UdpSocket>::new_nonblocking(socket.into())?;
    socket
        .get_ref()
        .join_multicast_v6(&MDNS_IPV6_BROADCAST_ADDR, interface.index)?;
    socket
        .get_ref()
        .join_multicast_v4(&MDNS_IPV4_BROADCAST_ADDR, &interface.ipv4)?;
    Ok(socket)
}

/// Accept connections and hand each to its own thread.
///
/// The loop wakes periodically even when idle so a shutdown request is noticed
/// without needing a connection to arrive first.
async fn accept_loop(
    listener: Async<TcpListener>,
    shutdown: Arc<AtomicBool>,
    context: Arc<ServerContext>,
) {
    while !shutdown.load(Ordering::SeqCst) {
        let accept = async { listener.accept().await.map(|(stream, _)| stream) };
        let tick = async {
            async_io::Timer::after(std::time::Duration::from_millis(200)).await;
            Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "tick"))
        };

        let stream = match futures_lite::future::or(accept, tick).await {
            Ok(stream) => stream,
            Err(_) => continue,
        };

        let peer = stream
            .get_ref()
            .peer_addr()
            .map(|address| address.to_string())
            .unwrap_or_else(|_| "unknown".to_string());

        let stream: TcpStream = match stream.into_inner() {
            Ok(stream) => stream,
            Err(error) => {
                log::debug!("{}: could not take the accepted socket: {}", peer, error);
                continue;
            }
        };

        let context = context.clone();
        thread::spawn(move || {
            let Ok(stream) = Async::new(stream) else {
                return;
            };
            block_on(connection::serve(stream, peer, context));
        });
    }
}

/// A server bound to an ephemeral port with no Matter behind it, for protocol
/// tests.
pub struct TestServer {
    pub port: u16,
    pub context: Arc<ServerContext>,
    shutdown: Arc<AtomicBool>,
    join: Option<thread::JoinHandle<()>>,
}

impl TestServer {
    pub fn port(&self) -> u16 {
        self.port
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

/// Start a test server. The Matter actor is absent, so commands that need a
/// radio fail fast with the SDK error while the protocol surface stays live.
pub async fn test_start() -> TestServer {
    test_start_with(|context| context).await
}

/// Start a test server, adjusting the context first (seeding nodes, say).
pub async fn test_start_with(prepare: impl FnOnce(ServerContext) -> ServerContext) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener.set_nonblocking(true).expect("set non-blocking");
    let port = listener.local_addr().unwrap().port();

    let (handle, requests) = actor::channel();
    drop(requests);

    let context = ServerContext::new(
        handle,
        Arc::new(NodeStore::new()),
        Arc::new(ConfigStore::in_memory()),
        RuntimeInfo::default(),
        "info".to_string(),
    );
    context.set_fabric_info(actor::FabricInfo {
        fabric_id: 1,
        compressed_fabric_id: 0x1234_5678_9ABC_DEF0,
        fabric_index: 1,
        node_id: 112233,
        vendor_id: 0xFFF1,
        label: "HomeAssistant".to_string(),
    });
    let context = Arc::new(prepare(context));

    let shutdown = Arc::new(AtomicBool::new(false));
    let join = {
        let context = context.clone();
        let shutdown = shutdown.clone();
        thread::spawn(move || {
            let listener = Async::new(listener).expect("wrap the listener");
            block_on(accept_loop(listener, shutdown, context));
        })
    };

    // Give the accept loop a moment to reach its first poll.
    async_io::Timer::after(std::time::Duration::from_millis(50)).await;
    TestServer {
        port,
        context,
        shutdown,
        join: Some(join),
    }
}

#[cfg(all(test, not(target_os = "macos")))]
mod tests {
    use super::*;

    fn addr(text: &str) -> Ipv6Addr {
        text.parse().unwrap()
    }

    #[test]
    fn routable_addresses_are_advertised_ahead_of_link_local() {
        let advertised = advertised_ipv6(
            vec![
                addr("fe80::1"),
                addr("2001:db8::1"),
                addr("fd00:1::1"),
                addr("fd00:2::1"),
            ],
            |_| None,
        );
        assert_eq!(
            advertised,
            vec![
                addr("fd00:1::1"),
                addr("fd00:2::1"),
                addr("2001:db8::1"),
                addr("fe80::1"),
            ]
        );
    }

    #[test]
    fn addresses_a_device_must_not_cache_are_left_out() {
        let flags = |address: &Ipv6Addr| match address.segments()[7] {
            1 => Some(0x80), // permanent
            2 => Some(0x01), // temporary
            3 => Some(0x20), // deprecated
            4 => Some(0x08), // failed DAD
            5 => Some(0x40), // tentative: valid in a moment, so kept
            _ => None,
        };
        let advertised = advertised_ipv6(
            (1..=5).map(|n| addr(&format!("2001:db8::{n}"))).collect(),
            flags,
        );
        assert_eq!(advertised, vec![addr("2001:db8::1"), addr("2001:db8::5")]);
    }

    #[test]
    fn only_unicast_addresses_are_advertised() {
        let advertised = advertised_ipv6(
            vec![
                addr("::"),
                addr("::1"),
                addr("ff02::fb"),
                addr("::ffff:192.0.2.1"),
            ],
            |_| None,
        );
        assert!(advertised.is_empty());
    }

    #[test]
    fn the_kernels_address_flags_are_read() {
        let text = "\
fdfada62b015058f079993dcab6c9951 09 58 00 80 zt0
fe800000000000000022a9fffefff501 1277 40 20 80 veth0
20010db8000000000000000000000002 02 40 00 01 eth0
garbage
";
        let flags = parse_ipv6_flags(text);
        assert_eq!(flags.len(), 3);
        assert_eq!(
            flags.get(&("eth0".to_string(), addr("2001:db8::2"))),
            Some(&0x01)
        );
        assert_eq!(
            flags.get(&("veth0".to_string(), addr("fe80::22:a9ff:feff:f501"))),
            Some(&0x80)
        );
    }
}
