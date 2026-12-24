//! The server: listener, Matter runtime, and connection dispatch.
//!
//! Everything that touches `Matter` — the transport, mDNS, and the controller
//! actor — is polled on one executor thread, because `Matter` is `!Send`.
//! Connections run on their own threads and reach it only through the actor's
//! channel.

pub mod connection;
pub mod http;
#[cfg(not(target_os = "macos"))]
pub mod mdns;

use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};
use async_channel::Sender;
use async_io::Async;
use futures_lite::future::block_on;

use rand_core_10::UnwrapErr;
use rs_matter::crypto::{default_crypto, Crypto};
use rs_matter::dm::devices::test::DAC_PRIVKEY;
#[cfg(all(feature = "bluetooth", target_os = "linux"))]
use rs_matter::transport::network::btp::Btp;
#[cfg(target_os = "macos")]
use rs_matter::transport::network::mdns::astro::AstroMdns;
use rs_matter::transport::network::tcp::{TcpCapability, TcpConfig, TcpNetwork, TcpNetworkBuffers};
use rs_matter::transport::network::{Address, ChainedNetwork};
use rs_matter::transport::MAX_RX_BUF_SIZE;

use crate::api::{RuntimeInfo, ServerContext};
use crate::matter::actor::{self, ActorContext};
use crate::matter::controller::{persist_fabric, MatterController};
use crate::matter::responder;
use crate::monitor::{self, MonitorConfig};
use crate::protocol::events::Event;
use crate::storage::{ConfigStore, NodeStore};

/// How many connections are served at once. Each takes a thread and a
/// descriptor.
const MAX_CONNECTIONS: usize = 128;

/// How long to leave the listener alone after it fails to accept.
const ACCEPT_RETRY: Duration = Duration::from_secs(1);

/// Everything the server needs to start.
pub struct ServerConfig {
    pub listen: SocketAddr,
    pub runtime: RuntimeInfo,
    pub console_loglevel: String,
    pub monitor: MonitorConfig,
}

/// Start the server and run until `stop` says to.
///
/// Anything else that ends it is an error, so that a supervisor restarts it.
pub async fn run(
    config: ServerConfig,
    controller: MatterController,
    nodes: Arc<NodeStore>,
    store: Arc<ConfigStore>,
    stop: async_channel::Receiver<()>,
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
    let tcp_listener =
        Async::<TcpListener>::bind(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, matter_port, 0, 0))
            .with_context(|| format!("binding the Matter port {} for TCP", matter_port))?;
    let tcp_buffers = Box::new(TcpNetworkBuffers::new());
    let matter_tcp = MatterTcp::new(tcp_listener, &tcp_buffers, &TcpConfig::new())
        .map_err(|error| anyhow::anyhow!("setting up TCP: {:?}", error.code()))?;
    // Advertised in mDNS, which is how a peer knows it may use TCP.
    matter
        .transport()
        .set_tcp_capability(TcpCapability::ClientAndServer(MAX_RX_BUF_SIZE as u32));
    let crypto = default_crypto(UnwrapErr(getrandom::SysRng), DAC_PRIVKEY);

    let fabric = matter.with_state(|state| state.fabrics.iter().next().map(|f| f.fab_idx()));
    let fabric = fabric.context("no fabric is installed on the controller")?;
    if responder::admit_devices(&matter, fabric)
        .map_err(|error| anyhow::anyhow!("setting up device access: {:?}", error.code()))?
    {
        persist_fabric(&matter, &storage_path)?;
    }

    let (handle, requests) = actor::channel();
    let monitor_config = config.monitor;
    let context = Arc::new(ServerContext::new(
        handle,
        nodes,
        store,
        config.runtime,
        config.console_loglevel,
    ));

    let (ended, background) = async_channel::bounded(1);

    // Attribute monitoring runs off the Matter thread: it holds only the actor
    // handle, so it queues work exactly as a connection does.
    {
        let context = context.clone();
        spawn_background("monitor", &ended, move || {
            block_on(monitor::run(context, monitor_config))
        })?;
    }

    {
        let context = context.clone();
        spawn_background("confirmations", &ended, move || {
            block_on(crate::confirm::run(context))
        })?;
    }

    // Time synchronization, when asked for, is driven by the event stream and
    // reaches devices through the actor handle, like the monitor.
    if context.runtime.time_sync_enabled {
        let context = context.clone();
        spawn_background("time-sync", &ended, move || {
            block_on(crate::time_sync::run(context))
        })?;
    }

    // The topology watcher only reads the node store and the event stream, so
    // it needs neither Matter nor a connection.
    {
        let context = context.clone();
        spawn_background("topology", &ended, move || {
            block_on(crate::api::network::watch_topology(context))
        })?;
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
    let mdns = prepare_mdns(context.runtime.mdns_interfaces.as_deref())?;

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
            run_tcp(&matter_tcp),
            futures_lite::future::or(
                run_mdns(&matter, mdns, context.runtime.mdns_interfaces.as_deref()),
                responder::run(&matter, &crypto, responder_storage, context.clone()),
            ),
        ),
    );
    let work = futures_lite::future::or(
        actor::run(actor_context, requests),
        accept_loop(listener, shutdown.clone(), context.clone()),
    );
    let stopped = async {
        let _ = stop.recv().await;
        Ok(())
    };
    let failed = async {
        match background.recv().await {
            Ok(name) => Err(anyhow::anyhow!("the {} thread stopped", name)),
            Err(_) => std::future::pending().await,
        }
    };
    let ended = async {
        futures_lite::future::or(network, work).await;
        Err(anyhow::anyhow!("the Matter stack stopped"))
    };
    let outcome = futures_lite::future::or(stopped, futures_lite::future::or(failed, ended)).await;

    // Tell every listening client before the socket goes away; a client that
    // sees this reconnects instead of waiting for a timeout.
    context.events.publish(Event::server_shutdown());
    shutdown.store(true, Ordering::SeqCst);
    // Whatever the last reports changed and the writer has not yet written.
    if let Err(error) = context.nodes.flush() {
        log::warn!("Could not persist node state at shutdown: {}", error);
    }
    outcome
}

/// Run one of the loops that last as long as the server on its own thread, and
/// say so if it ends. It would only end by panicking.
fn spawn_background(
    name: &'static str,
    ended: &Sender<&'static str>,
    work: impl FnOnce() + Send + 'static,
) -> Result<()> {
    let ended = ended.clone();
    thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
            let _ = ended.try_send(name);
        })
        .with_context(|| format!("starting the {} thread", name))?;
    Ok(())
}

/// Accept and open the TCP connections `run_transport` sends and receives over.
async fn run_tcp(tcp: &MatterTcp<'_>) {
    if let Err(error) = tcp.run().await {
        log::error!("Matter over TCP stopped: {:?}", error);
    }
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
    tcp: &MatterTcp<'_>,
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
    tcp: &MatterTcp<'_>,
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
type MatterTcp<'a> = TcpNetwork<'a, Async<TcpListener>>;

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
fn prepare_mdns(names: Option<&[String]>) -> Result<MdnsSetup> {
    if names.is_some() {
        anyhow::bail!(
            "--mdns-interfaces is not supported on macOS, whose own responder advertises on \
             every interface"
        );
    }
    Ok(MdnsSetup)
}

#[cfg(target_os = "macos")]
async fn run_mdns(matter: &rs_matter::Matter<'_>, _setup: MdnsSetup, _names: Option<&[String]>) {
    // macOS routes mDNS through the system responder; a second responder on
    // port 5353 would conflict with it.
    let mut mdns = AstroMdns::new();
    if let Err(error) = mdns.run(matter).await {
        log::error!("mDNS stopped: {:?}", error);
    }
}

#[cfg(not(target_os = "macos"))]
use mdns::{prepare as prepare_mdns, run as run_mdns};

/// Accept connections and hand each to its own thread.
///
/// The loop wakes periodically even when idle so a shutdown request is noticed
/// without needing a connection to arrive first.
async fn accept_loop(
    listener: Async<TcpListener>,
    shutdown: Arc<AtomicBool>,
    context: Arc<ServerContext>,
) {
    // Cloned once per open connection.
    let open = Arc::new(());

    while !shutdown.load(Ordering::SeqCst) {
        let accept = async { Some(listener.accept().await) };
        let tick = async {
            async_io::Timer::after(Duration::from_millis(200)).await;
            None
        };

        let stream = match futures_lite::future::or(accept, tick).await {
            Some(Ok((stream, _))) => stream,
            Some(Err(error)) => {
                // Out of descriptors, Linux keeps the connection queued: another
                // accept fails at once, and this loop would never yield to Matter.
                log::warn!("Could not accept a connection: {}", error);
                async_io::Timer::after(ACCEPT_RETRY).await;
                continue;
            }
            None => continue,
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

        if Arc::strong_count(&open) > MAX_CONNECTIONS {
            log::warn!(
                "{}: refused, {} connections are open",
                peer,
                MAX_CONNECTIONS
            );
            continue;
        }

        let context = context.clone();
        let open = open.clone();
        let spawned = thread::Builder::new()
            .name("connection".into())
            .spawn(move || {
                let _open = open;
                let Ok(stream) = Async::new(stream) else {
                    return;
                };
                block_on(connection::serve(stream, peer, context));
            });
        if let Err(error) = spawned {
            log::warn!("Could not start a thread for a connection: {}", error);
        }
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
    async_io::Timer::after(Duration::from_millis(50)).await;
    TestServer {
        port,
        context,
        shutdown,
        join: Some(join),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_background_thread_that_panics_is_noticed() {
        let (ended, background) = async_channel::bounded(1);
        spawn_background("doomed", &ended, || panic!("expected by the test")).unwrap();
        assert_eq!(background.recv_blocking(), Ok("doomed"));
    }
}
