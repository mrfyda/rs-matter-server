//! Client connections: the listener, the WebSocket lifecycle, and the HTTP
//! endpoints.

pub mod connection;
pub mod http;

use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use async_io::Async;
use futures_lite::future::block_on;

use crate::matter::actor;
use crate::state::{RuntimeInfo, ServerContext};
use crate::storage::{ConfigStore, NodeStore};

/// How many connections are served at once. Each takes a thread and a
/// descriptor.
const MAX_CONNECTIONS: usize = 128;

/// How long to leave the listener alone after it fails to accept.
const ACCEPT_RETRY: Duration = Duration::from_secs(1);

/// Accept connections and hand each to its own thread.
///
/// The loop wakes periodically even when idle so a shutdown request is noticed
/// without needing a connection to arrive first.
pub async fn accept_loop(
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
