//! The server and a Matter light, talking to each other.
//!
//! The light is rs-matter's own, in this process. Everything between a client
//! and the device is what the server runs, except mDNS: a stub answers where the
//! device is, so that no test depends on the network it runs on.

mod matterjs;

use std::net::{IpAddr, Ipv6Addr, SocketAddrV6, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use async_io::{Async, Timer};
use async_tungstenite::tungstenite::Message;
use async_tungstenite::WebSocketStream;
use futures_lite::future::{block_on, or};
use futures_lite::StreamExt;
use rand_core_10::UnwrapErr;
use serde_json::{json, Value};

use rs_matter::crypto::{default_crypto, test_only_crypto, Crypto};
use rs_matter::dm::clusters::app::on_off::{self, test::TestOnOffDeviceLogic, OnOffHooks};
use rs_matter::dm::clusters::desc::{self, ClusterHandler as _};
use rs_matter::dm::devices::test::{DAC_PRIVKEY, TEST_DEV_ATT, TEST_DEV_COMM, TEST_DEV_DET};
use rs_matter::dm::devices::DEV_TYPE_ON_OFF_LIGHT;
use rs_matter::dm::networks::SysNetifs;
use rs_matter::dm::{endpoints, Async as DmAsync, Dataver, Endpoint, Node};
use rs_matter::im::{InteractionModel, InteractionModelState};
use rs_matter::persist::{DummyKvBlobStore, VENDOR_KEYS_START};
use rs_matter::respond::DefaultResponder;
use rs_matter::transport::network::mdns::{DottedName, MdnsRemoteService};
use rs_matter::transport::network::NoNetwork;
use rs_matter::transport::MatterBuffers;
use rs_matter::utils::futures::select3;
use rs_matter::{clusters, devices, root_endpoint, Matter};
use rs_matter_server::matter::actor;
use rs_matter_server::matter::controller::{
    init_controller, init_controller_with_import, FabricConfig, MatterController,
};
use rs_matter_server::monitor::{self, MonitorConfig};
use rs_matter_server::responder;
use rs_matter_server::state::{RuntimeInfo, ServerContext};
use rs_matter_server::storage::{ConfigStore, NodeStore};
use rs_matter_server::ws::accept_loop;

/// A Matter stack needs more than a thread's default, most of all unoptimized.
const STACK: usize = 64 << 20;

const LIGHT: Node<'static> = Node {
    endpoints: &[
        root_endpoint!(eth),
        Endpoint::new(
            1,
            devices!(DEV_TYPE_ON_OFF_LIGHT),
            clusters!(desc::DescHandler::CLUSTER, TestOnOffDeviceLogic::CLUSTER),
        ),
    ],
};

fn on_a_large_stack(work: impl FnOnce() + Send + 'static) {
    let thread = thread::Builder::new().stack_size(STACK);
    thread.spawn(work).unwrap();
}

/// Start a light, ready to be commissioned, and return its port.
fn light() -> u16 {
    let socket = UdpSocket::bind(("::1", 0)).unwrap();
    let port = socket.local_addr().unwrap().port();
    on_a_large_stack(move || {
        let matter = Matter::new(&TEST_DEV_DET, TEST_DEV_COMM, &TEST_DEV_ATT, port);
        let crypto = test_only_crypto();
        let mut rand = crypto.rand().unwrap();
        let buffers: Box<MatterBuffers> = Box::new(MatterBuffers::new());
        let state: InteractionModelState<3, 0> = InteractionModelState::new();
        let kv = matter.kv(DummyKvBlobStore);
        let on_off = on_off::OnOffHandler::new_standalone(
            Dataver::new_rand(&mut rand),
            1,
            VENDOR_KEYS_START + 0x10,
            TestOnOffDeviceLogic::new(false),
        );
        let descriptor = desc::DescHandler::new(Dataver::new_rand(&mut rand));
        let handler = endpoints::EthSysHandlerBuilder::new()
            .netif_diag(&SysNetifs)
            .build(&matter, rand)
            .chain(
                |endpoint, cluster| endpoint == 1 && cluster == desc::DescHandler::CLUSTER.id,
                DmAsync(descriptor.adapt()),
            )
            .chain(
                |endpoint, cluster| endpoint == 1 && cluster == TestOnOffDeviceLogic::CLUSTER.id,
                DmAsync(on_off::HandlerAdaptor(&on_off)),
            );
        let model =
            InteractionModel::new(&matter, &crypto, &*buffers, (LIGHT, handler), &kv, &state);
        matter.open_basic_comm_window(900, &crypto, &()).unwrap();

        let responder = DefaultResponder::new(&model);
        let socket = Async::new(socket).unwrap();
        let _ = block_on(select3(
            matter.run(&crypto, &socket, &socket, NoNetwork),
            responder.run::<4, 4>(),
            model.run(),
        ));
    });
    port
}

/// Stands between the server and a light, `late` each way, as a mesh does. It
/// loses the next packet to the light when told to.
fn mesh(light: u16, late: Duration, lose_next: Arc<AtomicBool>) -> u16 {
    let server_side = Arc::new(UdpSocket::bind(("::1", 0)).unwrap());
    let light_side = Arc::new(UdpSocket::bind(("::1", 0)).unwrap());
    light_side.connect(("::1", light)).unwrap();
    let port = server_side.local_addr().unwrap().port();
    let server = Arc::new(Mutex::new(None));

    let later = move |send: Box<dyn FnOnce() + Send>| {
        thread::spawn(move || {
            thread::sleep(late);
            send();
        });
    };
    let (from, to, address) = (server_side.clone(), light_side.clone(), server.clone());
    thread::spawn(move || {
        let mut buf = [0; 2048];
        while let Ok((len, sender)) = from.recv_from(&mut buf) {
            *address.lock().unwrap() = Some(sender);
            if !lose_next.swap(false, Ordering::SeqCst) {
                let (to, packet) = (to.clone(), buf[..len].to_vec());
                later(Box::new(move || drop(to.send(&packet))));
            }
        }
    });
    thread::spawn(move || {
        let mut buf = [0; 2048];
        while let Ok(len) = light_side.recv(&mut buf) {
            let sender = server.lock().unwrap().unwrap();
            let (to, packet) = (server_side.clone(), buf[..len].to_vec());
            later(Box::new(move || drop(to.send_to(&packet, sender))));
        }
    });
    port
}

/// Answer every question about where a device is with `port`.
async fn stub_mdns(matter: &Matter<'_>, port: u16) {
    let responder = matter.transport().mdns_responder();
    loop {
        let service = responder.wait_resolve_request().await;
        let mut name = rs_matter::utils::storage::String::<128>::new();
        service.instance_name(&mut name);
        let found = MdnsRemoteService {
            instance_name: DottedName(name.as_str()),
            port: Some(port),
            addrs: std::iter::once(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            txt: None::<(&str, &str)>.into_iter(),
            scope_id: 0,
        };
        matter.transport().try_deposit_mdns_resolve(&found, &[]);
    }
}

/// Start a server that finds every device at `device`, and return its port.
fn server(device: u16) -> (Arc<ServerContext>, u16) {
    server_with(device, |storage| {
        init_controller(storage, &FabricConfig::default()).unwrap()
    })
}

/// The same, with the controller that `init` makes in a storage directory.
fn server_with(
    device: u16,
    init: impl FnOnce(&str) -> MatterController + Send + 'static,
) -> (Arc<ServerContext>, u16) {
    let (started, start) = std::sync::mpsc::channel();
    on_a_large_stack(move || {
        let dir = tempfile::tempdir().unwrap();
        let controller = init(dir.path().to_str().unwrap());
        let matter = &controller.matter;
        let crypto = default_crypto(UnwrapErr(getrandom::SysRng), DAC_PRIVKEY);
        let socket =
            Async::<UdpSocket>::bind(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap();
        let listener = Async::<TcpListener>::bind(([127, 0, 0, 1], 0)).unwrap();
        let port = listener.get_ref().local_addr().unwrap().port();

        let (handle, requests) = actor::channel();
        let context = Arc::new(ServerContext::new(
            handle,
            Arc::new(NodeStore::new()),
            Arc::new(ConfigStore::in_memory()),
            RuntimeInfo::default(),
            "info".into(),
        ));
        started.send((context.clone(), port)).unwrap();

        let actor = actor::ActorContext {
            matter,
            crypto: &crypto,
            issuer_private_key: &controller.issuer_private_key,
            storage_path: controller.storage_path.clone(),
        };
        let storage = controller.storage_path.clone();
        let stack = or(
            async { drop(matter.run(&crypto, &socket, &socket, NoNetwork).await) },
            or(
                stub_mdns(matter, device),
                responder::run(matter, &crypto, storage, context.clone()),
            ),
        );
        let never = Arc::new(AtomicBool::new(false));
        let work = or(
            actor::run(actor, requests),
            accept_loop(listener, never, context),
        );
        block_on(or(stack, work));
    });
    start.recv().unwrap()
}

/// A client that has commissioned one light.
struct Client {
    socket: WebSocketStream<Async<TcpStream>>,
    node_id: u64,
}

impl Client {
    async fn commission(server: u16, device: u16) -> Self {
        let stream = Async::<TcpStream>::connect(([127, 0, 0, 1], server)).await;
        let (socket, _) = async_tungstenite::client_async("ws://localhost/ws", stream.unwrap())
            .await
            .unwrap();
        let mut client = Self { socket, node_id: 0 };
        let args = json!({ "setup_pin_code": 20202021, "ip_addr": format!("[::1]:{device}") });
        client
            .send("commission", "commission_on_network", args)
            .await;
        let answer = client.answers(1).await.remove(0);
        let node_id = answer["result"]["node_id"].as_u64();
        client.node_id = node_id.unwrap_or_else(|| panic!("not commissioned: {answer}"));
        client
    }

    async fn send(&mut self, id: &str, command: &str, args: Value) {
        let frame = json!({ "message_id": id, "command": command, "args": args });
        self.socket
            .send(Message::text(frame.to_string()))
            .await
            .unwrap();
    }

    async fn turn(&mut self, id: usize, on: bool) {
        let args = json!({
            "node_id": self.node_id,
            "endpoint_id": 1,
            "cluster_id": 6,
            "command_name": if on { "On" } else { "Off" },
            "payload": {},
        });
        self.send(&id.to_string(), "device_command", args).await;
    }

    async fn next(&mut self) -> Value {
        loop {
            let late = async {
                Timer::after(Duration::from_secs(20)).await;
                panic!("the server said nothing for 20 seconds");
            };
            let message = or(self.socket.next(), late).await;
            let Message::Text(text) = message.expect("a message").expect("readable") else {
                continue;
            };
            let message: Value = serde_json::from_str(&text).unwrap();
            // The greeting is neither an answer nor an event.
            if message.get("schema_version").is_none() {
                return message;
            }
        }
    }

    async fn answers(&mut self, count: usize) -> Vec<Value> {
        let mut answers = Vec::new();
        while answers.len() < count {
            let message = self.next().await;
            if message.get("message_id").is_some() {
                answers.push(message);
            }
        }
        answers
    }

    async fn is_on(&mut self) -> Value {
        let args = json!({ "node_id": self.node_id, "attribute_path": "1/6/0" });
        self.send("read", "read_attribute", args).await;
        self.answers(1).await[0]["result"]["1/6/0"].clone()
    }
}

/// More than the five exchanges a node has, as a scene sends to a bridge.
#[test]
fn commands_sent_together_all_reach_the_device() {
    let light = light();
    let device = mesh(light, Duration::from_millis(20), Arc::default());
    let (_, server) = server(device);
    block_on(async {
        let mut client = Client::commission(server, device).await;
        for id in 0..12 {
            client.turn(id, id % 2 == 0).await;
        }
        for answer in client.answers(12).await {
            assert!(answer.get("error_code").is_none(), "{answer}");
        }
        assert_eq!(client.is_on().await, json!(false), "the last one was off");
    });
}

#[test]
fn commands_keep_their_order_when_a_packet_is_lost() {
    let light = light();
    let lose_next = Arc::new(AtomicBool::new(false));
    let device = mesh(light, Duration::from_millis(20), lose_next.clone());
    let (_, server) = server(device);
    block_on(async {
        let mut client = Client::commission(server, device).await;
        // The last acknowledgement of the commissioning is not the one to lose.
        Timer::after(Duration::from_millis(500)).await;
        lose_next.store(true, Ordering::SeqCst);
        client.turn(1, true).await;
        client.turn(2, false).await;
        client.answers(2).await;
        assert!(!lose_next.load(Ordering::SeqCst), "nothing was lost");
        assert_eq!(client.is_on().await, json!(false));
    });
}

/// Send a timed request to a light that has just lost power, and return the
/// error code of the answer.
fn asked_of_a_lost_light(command: &str, mut args: Value) -> Value {
    let light = light();
    let lose_next = Arc::new(AtomicBool::new(false));
    let device = mesh(light, Duration::ZERO, lose_next.clone());
    let (_, server) = server(device);
    block_on(async {
        let mut client = Client::commission(server, device).await;
        Timer::after(Duration::from_millis(500)).await;
        args["node_id"] = json!(client.node_id);
        args["timed_request_timeout_ms"] = json!(5000);
        lose_next.store(true, Ordering::SeqCst);
        client.send("timed", command, args).await;
        let lose_all = async {
            loop {
                lose_next.store(true, Ordering::SeqCst);
                Timer::after(Duration::from_millis(1)).await;
            }
        };
        or(client.answers(1), lose_all).await[0]["error_code"].clone()
    })
}

/// A timed request starts with a handshake of its own, which is then what goes
/// unanswered.
#[test]
fn a_timed_command_nobody_answers_is_not_resolving() {
    let args = json!({
        "endpoint_id": 1,
        "cluster_id": 6,
        "command_name": "On",
        "payload": {},
    });
    assert_eq!(asked_of_a_lost_light("device_command", args), json!(4));
}

#[test]
fn a_timed_write_nobody_answers_is_not_resolving() {
    let args = json!({ "attribute_path": "0/40/5", "value": "lamp" });
    assert_eq!(asked_of_a_lost_light("write_attribute", args), json!(4));
}

/// A user who moves over from matterjs-server goes on adding devices.
#[test]
fn a_new_device_joins_an_imported_fabric() {
    for with_icac in [false, true] {
        let light = light();
        let (_, server) = server_with(light, move |storage| {
            let source = tempfile::tempdir().unwrap();
            matterjs::write_source(source.path(), &matterjs::generate(with_icac));
            let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
            let config = FabricConfig::default();
            init_controller_with_import(storage, &config, Some(&import.fabric)).unwrap()
        });
        block_on(async {
            let mut client = Client::commission(server, light).await;
            client.turn(1, true).await;
            client.answers(1).await;
            assert_eq!(client.is_on().await, json!(true));
        });
    }
}

/// The light is subscribed to, and what it says of itself reaches the client.
#[test]
fn a_change_is_reported_by_the_device_itself() {
    let light = light();
    let (context, server) = server(light);
    block_on(async {
        let mut client = Client::commission(server, light).await;
        let config = MonitorConfig::default();
        let watched = context.clone();
        thread::spawn(move || block_on(monitor::run(watched, config)));
        client.send("listen", "start_listening", json!({})).await;
        client.answers(1).await;

        // Not `confirm`, which is not running here: only a report can say this.
        while !context.nodes.get(client.node_id).unwrap().available {
            Timer::after(Duration::from_millis(20)).await;
        }
        Timer::after(Duration::from_secs(1)).await;
        client.turn(1, true).await;
        let expected = json!([client.node_id, "1/6/0", true]);
        loop {
            let message = client.next().await;
            if message["event"] == json!("attribute_updated") && message["data"] == expected {
                break;
            }
        }
    });
}

/// A light back from a long power cut reports on the subscription it still
/// remembers. The server gave that one up meanwhile, but the light is there, so
/// a new subscription is due now and not at the next retry.
#[test]
fn a_report_on_a_subscription_given_up_brings_a_new_one() {
    let light = light();
    let (context, server) = server(light);
    block_on(async {
        let mut client = Client::commission(server, light).await;
        let node_id = client.node_id;
        let watched = context.clone();
        thread::spawn(move || block_on(monitor::run(watched, MonitorConfig::default())));
        while !context.subscriptions.is_live(node_id) {
            Timer::after(Duration::from_millis(20)).await;
        }

        context.subscriptions.forget(node_id);
        client.turn(1, true).await;
        client.answers(1).await;
        // Well before the 30 seconds after which the monitor would try anyway.
        for _ in 0..50 {
            if context.subscriptions.is_live(node_id) {
                return;
            }
            Timer::after(Duration::from_millis(100)).await;
        }
        panic!("the light was not subscribed to again");
    });
}
