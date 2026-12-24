//! A server for the integration tests.

use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use async_io::Async;
use futures_lite::future::block_on;

use crate::matter::actor;
use crate::state::{RuntimeInfo, ServerContext};
use crate::storage::{ConfigStore, NodeStore};

use super::accept_loop;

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
