//! The server and a Matter device, a light or a camera, talking to each other.
//!
//! The device is rs-matter's own, in this process. Everything between a client
//! and the device is what the server runs, except mDNS: a stub answers where the
//! device is, so that no test depends on the network it runs on.

use std::net::{IpAddr, Ipv6Addr, SocketAddrV6, TcpListener, TcpStream, UdpSocket};
use std::num::NonZeroU8;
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
use rs_matter::dm::clusters::app::webrtc_prov::{
    AnswerOutcome, OfferParams, OutboundWork, SolicitOutcome, WebRtcError, WebRtcHooks,
    WebRtcProvHandler,
};
use rs_matter::dm::clusters::decl::globals::{ICECandidateStruct, WebRTCEndReasonEnum};
use rs_matter::dm::clusters::desc::{self, ClusterHandler as _};
use rs_matter::dm::devices::test::{DAC_PRIVKEY, TEST_DEV_ATT, TEST_DEV_COMM, TEST_DEV_DET};
use rs_matter::dm::devices::{DEV_TYPE_CAMERA, DEV_TYPE_ON_OFF_LIGHT};
use rs_matter::dm::networks::SysNetifs;
use rs_matter::dm::{endpoints, Async as DmAsync, Dataver, Endpoint, Node};
use rs_matter::im::{InteractionModel, InteractionModelState};
use rs_matter::persist::{DummyKvBlobStore, VENDOR_KEYS_START};
use rs_matter::respond::DefaultResponder;
use rs_matter::tlv::TLVArray;
use rs_matter::transport::network::mdns::{DottedName, MdnsRemoteService};
use rs_matter::transport::network::tcp::{TcpConfig, TcpNetwork, TcpNetworkBuffers};
use rs_matter::transport::network::{Address, ChainedNetwork, NoNetwork};
use rs_matter::transport::MatterBuffers;
use rs_matter::utils::futures::{select3, select4};
use rs_matter::{clusters, devices, root_endpoint, Matter};
use rs_matter_server::matter::actor;
use rs_matter_server::matter::controller::{init_controller, FabricConfig};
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

/// Answers an offer with the very description it was offered, and makes one of
/// `SDP_SIZE` when asked to, for which it takes the same back as the answer.
#[derive(Default)]
struct Echo {
    offered: Mutex<String>,
    due: Mutex<Vec<OutboundWork>>,
}

fn session_description(size: usize) -> String {
    let lines = (0..).map(|i| format!("a=candidate:{i} 1 udp 1 10.0.0.1 {i} typ host\r\n"));
    let mut sdp = String::from("v=0\r\n");
    sdp.extend(lines.take(size / 40));
    sdp
}

impl WebRtcHooks for Echo {
    async fn on_solicit_offer(
        &self,
        session_id: u16,
        _: &OfferParams,
    ) -> Result<SolicitOutcome, WebRtcError> {
        self.due
            .lock()
            .unwrap()
            .push(OutboundWork::Offer { session_id });
        Ok(SolicitOutcome {
            deferred: false,
            video_stream_id: None,
            audio_stream_id: None,
        })
    }

    async fn on_offer(
        &self,
        session_id: u16,
        sdp: &str,
        _: &OfferParams,
    ) -> Result<AnswerOutcome, WebRtcError> {
        *self.offered.lock().unwrap() = sdp.to_owned();
        self.due
            .lock()
            .unwrap()
            .push(OutboundWork::Answer { session_id });
        Ok(AnswerOutcome {
            video_stream_id: None,
            audio_stream_id: None,
        })
    }

    async fn on_answer(&self, _: u16, sdp: &str) -> Result<(), WebRtcError> {
        let expected = sdp == session_description(SDP_SIZE);
        expected.then_some(()).ok_or(WebRtcError::DynamicConstraint)
    }

    async fn on_ice_candidates(
        &self,
        _: u16,
        _: &TLVArray<'_, ICECandidateStruct<'_>>,
    ) -> Result<(), WebRtcError> {
        Ok(())
    }

    async fn on_end_session(&self, _: u16, _: WebRTCEndReasonEnum) -> Result<(), WebRtcError> {
        Ok(())
    }

    async fn next_outbound(&self) -> OutboundWork {
        loop {
            if let Some(work) = self.due.lock().unwrap().pop() {
                return work;
            }
            Timer::after(Duration::from_millis(5)).await;
        }
    }

    async fn take_answer_sdp(&self, _: u16, out: &mut [u8]) -> Result<usize, WebRtcError> {
        let offered = self.offered.lock().unwrap();
        out[..offered.len()].copy_from_slice(offered.as_bytes());
        Ok(offered.len())
    }

    async fn take_offer_sdp(&self, _: u16, out: &mut [u8]) -> Result<usize, WebRtcError> {
        let offer = session_description(SDP_SIZE);
        out[..offer.len()].copy_from_slice(offer.as_bytes());
        Ok(offer.len())
    }
}

/// More than any real one, and well more than fits a UDP message.
const SDP_SIZE: usize = 20_000;
const CAMERA_ENDPOINT: u16 = 1;
type Provider<'a> = WebRtcProvHandler<'a, Echo, 3, 32768, 1024, 128, 4>;

const CAMERA: Node<'static> = Node {
    endpoints: &[
        root_endpoint!(eth),
        Endpoint::new(
            CAMERA_ENDPOINT,
            devices!(DEV_TYPE_CAMERA),
            clusters!(desc::DescHandler::CLUSTER, Provider::CLUSTER),
        ),
    ],
};

/// Start a camera, ready to be commissioned, and return its port.
fn camera() -> u16 {
    let listener = TcpListener::bind(("::1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let socket = UdpSocket::bind(("::1", port)).unwrap();
    on_a_large_stack(move || {
        let matter = Matter::new(&TEST_DEV_DET, TEST_DEV_COMM, &TEST_DEV_ATT, port);
        let crypto = test_only_crypto();
        let mut rand = crypto.rand().unwrap();
        let buffers: Box<MatterBuffers> = Box::new(MatterBuffers::new());
        let state: InteractionModelState<3, 0> = InteractionModelState::new();
        let kv = matter.kv(DummyKvBlobStore);
        let descriptor = desc::DescHandler::new(Dataver::new_rand(&mut rand));
        let provider = Provider::new(
            Dataver::new_rand(&mut rand),
            &matter,
            CAMERA_ENDPOINT,
            Echo::default(),
        );
        let handler = endpoints::EthSysHandlerBuilder::new()
            .netif_diag(&SysNetifs)
            .build(&matter, rand)
            .chain(
                |endpoint, cluster| {
                    endpoint == CAMERA_ENDPOINT && cluster == desc::DescHandler::CLUSTER.id
                },
                DmAsync(descriptor.adapt()),
            )
            .chain(
                |endpoint, cluster| endpoint == CAMERA_ENDPOINT && cluster == Provider::CLUSTER.id,
                provider.adapt(),
            );
        let model =
            InteractionModel::new(&matter, &crypto, &*buffers, (CAMERA, handler), &kv, &state);
        matter.open_basic_comm_window(900, &crypto, &()).unwrap();

        let responder = DefaultResponder::new(&model);
        let socket = Async::new(socket).unwrap();
        let tcp_buffers: Box<TcpNetworkBuffers> = Box::default();
        let tcp = TcpNetwork::new(
            Async::new(listener).unwrap(),
            &tcp_buffers,
            &TcpConfig::new(),
        );
        let tcp = tcp.unwrap();
        let _ = block_on(select4(
            matter.run(
                &crypto,
                ChainedNetwork::new(Address::is_tcp, &tcp, &socket),
                ChainedNetwork::new(Address::is_tcp, &tcp, &socket),
                NoNetwork,
            ),
            tcp.run(),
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

/// Answer every question about where a device is with `port`, and every search
/// with a device that can be commissioned.
async fn stub_mdns(matter: &Matter<'_>, port: u16) {
    let responder = matter.transport().mdns_responder();
    let searches = async {
        loop {
            responder.wait_browse_request().await;
            matter
                .transport()
                .try_deposit_mdns_browse(&MdnsRemoteService {
                    instance_name: DottedName("0000000000000001._matterc._udp.local"),
                    port: Some(port),
                    addrs: std::iter::once(IpAddr::V6(Ipv6Addr::LOCALHOST)),
                    txt: [("D", "3840"), ("CM", "1")].into_iter(),
                    scope_id: 0,
                });
        }
    };
    let questions = async {
        loop {
            let service = responder.wait_resolve_request().await;
            let mut name = rs_matter::utils::storage::String::<128>::new();
            service.instance_name(&mut name);
            let found = MdnsRemoteService {
                instance_name: DottedName(name.as_str()),
                port: Some(port),
                addrs: std::iter::once(IpAddr::V6(Ipv6Addr::LOCALHOST)),
                // Reachable over TCP too, which only a camera is asked to be.
                txt: std::iter::once(("T", "4")),
                scope_id: 0,
            };
            matter.transport().try_deposit_mdns_resolve(&found, &[]);
        }
    };
    or(searches, questions).await
}

/// Start a server that finds every device at `device`, and return its port.
fn server(device: u16) -> (Arc<ServerContext>, u16) {
    server_with(device, RuntimeInfo::default())
}

fn server_with(device: u16, runtime: RuntimeInfo) -> (Arc<ServerContext>, u16) {
    let (started, start) = std::sync::mpsc::channel();
    on_a_large_stack(move || {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let controller = init_controller(path, &FabricConfig::default()).unwrap();
        let matter = &controller.matter;
        responder::admit_devices(matter, NonZeroU8::MIN).unwrap();
        let crypto = default_crypto(UnwrapErr(getrandom::SysRng), DAC_PRIVKEY);
        let socket =
            Async::<UdpSocket>::bind(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap();
        let tcp_buffers: Box<TcpNetworkBuffers> = Box::default();
        let tcp = TcpNetwork::new(
            Async::<TcpListener>::bind(([0, 0, 0, 0, 0, 0, 0, 1], 0)).unwrap(),
            &tcp_buffers,
            &TcpConfig::new(),
        );
        let tcp = tcp.unwrap();
        let listener = Async::<TcpListener>::bind(([127, 0, 0, 1], 0)).unwrap();
        let port = listener.get_ref().local_addr().unwrap().port();

        let (handle, requests) = actor::channel();
        let context = Arc::new(ServerContext::new(
            handle,
            Arc::new(NodeStore::new()),
            Arc::new(ConfigStore::in_memory()),
            runtime,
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
        let send = ChainedNetwork::new(Address::is_tcp, &tcp, &socket);
        let recv = ChainedNetwork::new(Address::is_tcp, &tcp, &socket);
        let stack = or(
            or(
                async { drop(matter.run(&crypto, send, recv, NoNetwork).await) },
                async { drop(tcp.run().await) },
            ),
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

/// A client that has commissioned one device.
struct Client {
    socket: WebSocketStream<Async<TcpStream>>,
    node_id: u64,
}

impl Client {
    async fn connect(server: u16) -> Self {
        let stream = Async::<TcpStream>::connect(([127, 0, 0, 1], server)).await;
        let (socket, _) = async_tungstenite::client_async("ws://localhost/ws", stream.unwrap())
            .await
            .unwrap();
        Self { socket, node_id: 0 }
    }

    async fn commission(server: u16, device: u16) -> Self {
        let mut client = Self::connect(server).await;
        let args = json!({ "setup_pin_code": 20202021, "ip_addr": format!("[::1]:{device}") });
        client
            .send("commission", "commission_on_network", args)
            .await;
        let answer = client.answers(1).await.remove(0);
        client.node_id = answer["result"]["node_id"].as_u64().expect("a node id");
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

/// The wrong code does not keep the right one from working.
#[test]
fn a_wrong_passcode_is_reported_as_such() {
    let light = light();
    let (_, server) = server(light);
    block_on(async {
        let mut client = Client::connect(server).await;
        let commission =
            |passcode| json!({ "setup_pin_code": passcode, "ip_addr": format!("[::1]:{light}") });
        client
            .send("wrong", "commission_on_network", commission(20202022))
            .await;
        let answer = client.answers(1).await.remove(0);
        assert_eq!(answer["error_code"], json!(1), "{answer}");
        assert_eq!(answer["reason"], json!("passcode-mismatch"), "{answer}");

        client
            .send("right", "commission_on_network", commission(20202021))
            .await;
        let answer = client.answers(1).await.remove(0);
        assert!(answer["result"]["node_id"].is_u64(), "{answer}");
    });
}

#[test]
fn a_discovery_timeout_covers_finding_the_device_and_reaching_it() {
    // It is announced, but never answers.
    let silent = UdpSocket::bind(("::1", 0)).unwrap();
    let (_, server) = server(silent.local_addr().unwrap().port());
    block_on(async {
        let mut client = Client::connect(server).await;
        let search = |discriminator| {
            json!({ "setup_pin_code": 20202021, "filter_type": 2, "filter": discriminator,
                "discovery_timeout_s": 2 })
        };
        for (discriminator, reason) in [(3840, "timeout"), (1, "not-discovered")] {
            let started = std::time::Instant::now();
            let args = search(discriminator);
            client.send("search", "commission_on_network", args).await;
            let answer = client.answers(1).await.remove(0);
            assert_eq!(answer["error_code"], json!(1), "{answer}");
            assert_eq!(answer["reason"], json!(reason), "{answer}");
            // The search only looks at the clock once a second.
            assert!(started.elapsed() < Duration::from_secs(5), "{answer}");
        }
    });
}

#[test]
fn an_open_window_is_described_by_more_than_its_codes() {
    let light = light();
    let (_, server) = server(light);
    block_on(async {
        let mut client = Client::commission(server, light).await;
        let args = json!({ "node_id": client.node_id, "timeout": 200, "discriminator": 1234 });
        client.send("open", "open_commissioning_window", args).await;
        let answer = client.answers(1).await.remove(0);
        let window = &answer["result"];
        assert_eq!(window["discriminator"], json!(1234), "{answer}");
        assert_eq!(window["commissioning_timeout"], json!(200));
        assert_eq!(window["vendor_id"], json!(TEST_DEV_DET.vid));
        assert_eq!(window["product_id"], json!(TEST_DEV_DET.pid));
    });
}

/// The light has no On/Off cluster on endpoint 0, and says so.
#[test]
fn a_refusal_carries_the_status_the_device_answered_with() {
    const UNSUPPORTED_CLUSTER: u16 = 0xC3;
    let light = light();
    let (_, server) = server(light);
    block_on(async {
        let mut client = Client::commission(server, light).await;
        let node_id = client.node_id;
        let on =
            json!({ "node_id": node_id, "endpoint_id": 0, "cluster_id": 6, "command_name": "On" });
        let on_off = json!({ "node_id": node_id, "attribute_path": "0/6/0" });
        for (command, args) in [("device_command", on), ("read_attribute", on_off)] {
            client.send("refused", command, args).await;
            let answer = client.answers(1).await.remove(0);
            assert_eq!(answer["error_code"], json!(7), "{answer}");
            assert_eq!(answer["status"], json!(UNSUPPORTED_CLUSTER), "{answer}");
            assert!(answer.get("cluster_status").is_none(), "{answer}");
        }
        let on_time = json!({ "node_id": node_id, "attribute_path": "0/6/16385", "value": 1 });
        client.send("refused", "write_attribute", on_time).await;
        let answer = client.answers(1).await.remove(0);
        assert_eq!(answer["result"][0]["Status"], json!(UNSUPPORTED_CLUSTER));

        client
            .send("bad", "device_command", json!({ "node_id": node_id }))
            .await;
        let answer = client.answers(1).await.remove(0);
        assert!(answer.get("status").is_none(), "{answer}");
    });
}

/// What a client words itself: a read, a batch, and a write to every endpoint.
#[test]
fn requests_that_a_client_words_itself_reach_the_device() {
    let light = light();
    let (_, server) = server(light);
    block_on(async {
        let mut client = Client::commission(server, light).await;
        let node_id = client.node_id;
        let args = json!({ "node_id": node_id, "attribute_paths": ["1/6/0", "1/6/9999"],
            "event_paths": [{ "path": "0/40/0" }] });
        client.send("read", "read", args).await;
        let answer = client.answers(1).await.remove(0);
        let report = &answer["result"];
        assert_eq!(report["attributes"], json!({ "1/6/0": false }), "{answer}");
        assert_eq!(report["attribute_status"]["1/6/9999"]["status"], json!(134));
        assert!(report["events"].is_array());
        let version = report["data_versions"]["1/6"].clone();
        assert!(version.is_u64(), "{answer}");

        // Nothing has changed since, so there is nothing to tell.
        let args = json!({ "node_id": node_id, "attribute_paths": ["1/6/0"],
            "data_version_filters": [{ "path": "1/6", "data_version": version }] });
        client.send("again", "read", args).await;
        let answer = client.answers(1).await.remove(0);
        assert_eq!(answer["result"]["attributes"], json!({}), "{answer}");

        let on = json!({ "endpoint_id": 1, "cluster_id": 6, "command_name": "On" });
        let args = json!({ "node_id": node_id, "commands": [on] });
        client.send("batch", "batched_device_commands", args).await;
        let answer = client.answers(1).await.remove(0);
        assert_eq!(answer["result"], json!([{ "status": 0 }]), "{answer}");
        assert_eq!(client.is_on().await, json!(true));

        let args = json!({ "node_id": node_id, "attribute_path": "*/40/5", "value": "lamp" });
        client.send("label", "write_attribute", args).await;
        let answer = client.answers(1).await.remove(0);
        let path = json!({ "EndpointId": 0, "ClusterId": 40, "AttributeId": 5 });
        assert_eq!(
            answer["result"],
            json!([{ "Path": path, "Status": 0 }]),
            "{answer}"
        );
    });
}

/// The server leaves subscribing to the client, whose reports then come from the
/// light itself.
#[test]
fn a_client_gets_the_reports_it_has_subscribed_to() {
    let light = light();
    let runtime = RuntimeInfo {
        auto_subscription_disabled: true,
        ..RuntimeInfo::default()
    };
    let (_, server) = server_with(light, runtime);
    block_on(async {
        let mut client = Client::commission(server, light).await;
        let node_id = client.node_id;
        let args = json!({ "node_id": node_id, "attribute_paths": ["1/6/0"],
            "min_interval": 0, "max_interval": 60 });
        client.send("subscribe", "subscribe", args).await;
        let answer = client.answers(1).await.remove(0);
        assert_eq!(
            answer["result"]["attributes"],
            json!({ "1/6/0": false }),
            "{answer}"
        );
        let id = answer["result"]["subscription_id"].clone();

        client.turn(1, true).await;
        let report = loop {
            let message = client.next().await;
            if message["event"] == json!("subscription_report") {
                break message["data"].clone();
            }
        };
        assert_eq!(report["subscription_id"], id);
        assert_eq!(report["attributes"], json!({ "1/6/0": true }), "{report}");

        let args = json!({ "node_id": node_id, "subscription_id": id });
        client.send("unsubscribe", "unsubscribe", args).await;
        let answer = client.answers(1).await.remove(0);
        assert_eq!(answer["result"], json!(null), "{answer}");
    });
}

#[test]
fn a_commissioned_node_has_its_endpoint_parents() {
    let light = light();
    let (_, server) = server(light);
    block_on(async {
        let mut client = Client::commission(server, light).await;
        let args = json!({ "node_id": client.node_id });
        client.send("node", "get_node", args).await;
        let answer = client.answers(1).await.remove(0);
        assert_eq!(answer["result"]["endpoint_parents"], json!({ "1": 0 }));
    });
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

/// A camera takes and makes an offer over TCP only, however small it is.
#[test]
fn a_session_description_of_real_size_goes_both_ways() {
    let camera = camera();
    let (_, server) = server(camera);
    block_on(async {
        let mut client = Client::commission(server, camera).await;
        client.send("listen", "start_listening", json!({})).await;
        client.answers(1).await;
        for (command, size, event) in [
            ("ProvideOffer", 100, "answer"),
            ("ProvideOffer", SDP_SIZE, "answer"),
            ("SolicitOffer", SDP_SIZE, "offer"),
        ] {
            let sdp = session_description(size);
            // Where the camera is to call is not the client's to say.
            let mut payload = json!({ "streamUsage": 3, "originatingEndpointID": 7 });
            if command == "ProvideOffer" {
                payload["webRTCSessionID"] = Value::Null;
                payload["sdp"] = json!(sdp);
            }
            let args = json!({
                "node_id": client.node_id,
                "endpoint_id": CAMERA_ENDPOINT,
                "command_name": command,
                "payload": payload,
            });
            client
                .send("offer", "send_webrtc_provider_command", args)
                .await;
            // The camera may call back before its answer to the command is relayed.
            let (mut answer, mut callback) = (Value::Null, Value::Null);
            while answer.is_null() || callback.is_null() {
                let message = client.next().await;
                assert!(message.get("error_code").is_none(), "{message}");
                if message.get("message_id").is_some() {
                    answer = message["result"].clone();
                } else if message["event"] == json!("webrtc_callback") {
                    callback = message["data"].clone();
                }
            }
            let session = answer["webRtcSessionID"].clone();
            assert!(session.is_u64(), "{answer}");
            let expected = json!({
                "webrtc_session_id": session,
                "node_id": client.node_id,
                "endpoint_id": CAMERA_ENDPOINT,
                "fabric_index": 1,
                "event_type": event,
                "data": { "sdp": sdp },
            });
            assert_eq!(callback, expected);
            if event == "offer" {
                let args = json!({
                    "node_id": client.node_id,
                    "endpoint_id": CAMERA_ENDPOINT,
                    "command_name": "ProvideAnswer",
                    "payload": { "webRTCSessionID": session, "sdp": sdp },
                });
                client
                    .send("answer", "send_webrtc_provider_command", args)
                    .await;
                let answer = client.answers(1).await.remove(0);
                assert_eq!(answer, json!({ "message_id": "answer", "result": null }));
            }
        }
    });
}

/// The same command by its other way in, and the first to need TCP.
#[test]
fn a_device_command_too_large_for_a_datagram_arrives() {
    let camera = camera();
    let (_, server) = server(camera);
    block_on(async {
        let mut client = Client::commission(server, camera).await;
        let args = json!({
            "node_id": client.node_id,
            "endpoint_id": CAMERA_ENDPOINT,
            "cluster_id": Provider::CLUSTER.id,
            "command_name": "ProvideOffer",
            "payload": {
                "webRTCSessionID": null,
                "sdp": session_description(SDP_SIZE),
                "streamUsage": 3,
                "originatingEndpointID": 0,
            },
        });
        client.send("offer", "device_command", args).await;
        let answer = client.answers(1).await.remove(0);
        assert!(answer["result"]["webRtcSessionID"].is_u64(), "{answer}");
    });
}
