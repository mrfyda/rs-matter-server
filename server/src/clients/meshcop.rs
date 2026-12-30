//! Thread diagnostics over MeshCoP, through any border router of the network.
//!
//! A border router accepts whoever knows the network's PSKc as its commissioner,
//! over CoAP on DTLS, and forwards datagrams between a commissioner and the mesh.
//! The leader names every router, and each router its children, so the mesh is
//! walked from the leader with one request to each node.
//!
//! A network has one commissioner at a time, so a session lasts no longer than
//! its collection. Everything here blocks, and runs on the collection thread
//! `state::thread_diagnostics` spawns.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use rand_core_10::{Rng, UnwrapErr};
use rs_thread_coap::message::{Code, Message, MessageBuilder, Type};
use rs_thread_core::crypto::ecjpake::SoftP256;
use rs_thread_core::crypto::SoftCrypto;
use rs_thread_core::time::{Duration as ThreadDuration, Instant as ThreadInstant};
use rs_thread_dtls::{CloseReason, Config, Session as Dtls, State};

use super::diagnostic_tlvs;
use crate::protocol::model::{ThreadDiagnosticsNode, ThreadDiagnosticsPartial};
use crate::storage::thread_dataset::{tlvs, CommissionerCredentials};

/// The handshake is given up after three seconds: the timeout doubles once.
const FIRST_RETRANSMIT: ThreadDuration = ThreadDuration::from_millis(1000);
const LAST_RETRANSMIT: ThreadDuration = ThreadDuration::from_millis(2000);
/// How long the border router has to answer a request, and how often it is sent.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(6);
const REQUEST_INTERVAL: Duration = Duration::from_secs(2);
const RESIGN_TIMEOUT: Duration = Duration::from_secs(1);
/// How often a silent node is asked, and how many times: a sleepy one only hears
/// a request when it wakes up.
const NODE_INTERVAL: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 5000 });
const NODE_ATTEMPTS: u8 = 3;
/// How many nodes are asked at a time. The mesh has 250 kbit/s for all of them.
const NODES_AT_ONCE: usize = 8;
/// A border router drops a commissioner it has not heard from for 50 seconds, and
/// this one sends no keep-alive.
const COLLECTION_LIMIT: Duration = Duration::from_secs(40);
const TICK: Duration = Duration::from_millis(100);

const MAX_DATAGRAM: usize = 1500;
/// Where every node takes management requests.
const TMF_PORT: u16 = 61631;
/// The address of whichever router is the leader.
const LEADER: u16 = 0xfc00;

const COMMISSIONER_ID: u8 = 10;
const COMMISSIONER_SESSION_ID: u8 = 11;
const STATE: u8 = 16;
const UDP_ENCAPSULATION: u8 = 48;
const IPV6_ADDRESS: u8 = 49;

const ACCEPT: u8 = 1;
const REJECT: u8 = 0xff;

#[derive(Clone)]
pub struct Commissioner {
    pub credentials: CommissionerCredentials,
    /// Must differ from every other commissioner's: a border router lets a
    /// second one of the same name take over from the first.
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MeshcopError {
    /// Nothing answered at the address, or it stopped answering.
    Unreachable(String),
    /// The DTLS session failed, which is what a wrong PSKc looks like.
    Dtls(String),
    /// Another commissioner is active.
    Refused(String),
    /// The border router accepted the commissioner, but no node answered.
    Silent,
}

impl MeshcopError {
    /// The reason a batch carries when this ends a collection.
    pub fn partial_reason(&self) -> ThreadDiagnosticsPartial {
        match self {
            Self::Unreachable(_) => ThreadDiagnosticsPartial::BorderRouterUnreachable,
            Self::Dtls(_) => ThreadDiagnosticsPartial::DtlsFailed,
            Self::Refused(_) => ThreadDiagnosticsPartial::PetitionRejected,
            Self::Silent => ThreadDiagnosticsPartial::Timeout,
        }
    }
}

impl fmt::Display for MeshcopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreachable(detail) => write!(f, "border router unreachable: {}", detail),
            Self::Dtls(detail) => write!(f, "DTLS session failed: {}", detail),
            Self::Refused(detail) => write!(f, "commissioner refused: {}", detail),
            Self::Silent => write!(f, "no node answered"),
        }
    }
}

type Result<T> = std::result::Result<T, MeshcopError>;

/// Collect the whole mesh through the first border router that lets us, handing
/// over each node as it answers. A node that does not answer is skipped.
pub fn collect(
    border_routers: &[SocketAddr],
    commissioner: &Commissioner,
    on_node: &dyn Fn(ThreadDiagnosticsNode),
) -> Result<()> {
    let mut failure = MeshcopError::Unreachable("it advertised no usable address".into());
    for address in border_routers {
        match Session::open(*address, commissioner) {
            Ok(mut session) => {
                let collected = session.collect(on_node);
                session.resign();
                return collected;
            }
            // Every border router asks the same leader.
            Err(refused @ MeshcopError::Refused(_)) => return Err(refused),
            Err(error) => {
                log::debug!("No MeshCoP session with {}: {}", address, error);
                if !matches!(failure, MeshcopError::Dtls(_)) {
                    failure = error;
                }
            }
        }
    }
    Err(failure)
}

/// A DTLS connection to a border router.
struct Link {
    dtls: Dtls<SoftCrypto, SoftP256>,
    socket: UdpSocket,
    /// When the clock that `dtls` is told about began.
    epoch: Instant,
    received: VecDeque<Vec<u8>>,
}

impl Link {
    fn connect(address: SocketAddr, pskc: &[u8; 16]) -> Result<Self> {
        let any: SocketAddr = match address {
            SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
            SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
        };
        let socket = UdpSocket::bind(any).map_err(unreachable)?;
        socket.connect(address).map_err(unreachable)?;
        let config = Config {
            hs_timeout_min: FIRST_RETRANSMIT,
            hs_timeout_max: LAST_RETRANSMIT,
            ..Config::OPENTHREAD
        };
        let dtls = Dtls::client(
            SoftCrypto,
            SoftP256,
            pskc,
            config,
            ThreadInstant::ZERO,
            &mut UnwrapErr(getrandom::SysRng),
        )
        .map_err(|error| MeshcopError::Dtls(format!("{:?}", error)))?;
        let mut link = Self {
            dtls,
            socket,
            epoch: Instant::now(),
            received: VecDeque::new(),
        };
        link.transmit()?;
        while !link.dtls.is_connected() {
            link.wait(Instant::now() + TICK)?;
        }
        Ok(link)
    }

    fn now(&self) -> ThreadInstant {
        ThreadInstant::from_micros(self.epoch.elapsed().as_micros() as u64)
    }

    fn transmit(&mut self) -> Result<()> {
        let mut datagram = [0; MAX_DATAGRAM];
        while let Some(length) = self.dtls.poll_transmit(&mut datagram) {
            self.socket.send(&datagram[..length]).map_err(unreachable)?;
        }
        Ok(())
    }

    fn send(&mut self, message: &[u8]) -> Result<()> {
        let mut datagram = [0; MAX_DATAGRAM];
        let length = self
            .dtls
            .send(message, &mut datagram)
            .map_err(|error| MeshcopError::Unreachable(format!("{:?}", error)))?;
        self.socket.send(&datagram[..length]).map_err(unreachable)?;
        Ok(())
    }

    /// Take in one datagram, or return at `until` without one.
    fn wait(&mut self, until: Instant) -> Result<()> {
        let left = until.saturating_duration_since(Instant::now());
        // A timeout of zero means none.
        let left = left.max(Duration::from_millis(1));
        self.socket
            .set_read_timeout(Some(left))
            .map_err(unreachable)?;
        let mut datagram = [0; MAX_DATAGRAM];
        match self.socket.recv(&mut datagram) {
            Ok(length) => self.open_records(&datagram[..length]),
            Err(error) => match error.kind() {
                ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted => {}
                _ => return Err(unreachable(error)),
            },
        }
        self.dtls.handle_timeout(self.now());
        self.transmit()?;
        match self.dtls.state() {
            State::Closed(CloseReason::Timeout) => {
                Err(MeshcopError::Unreachable("it does not answer".into()))
            }
            State::Closed(reason) => Err(MeshcopError::Dtls(format!("{:?}", reason))),
            _ => Ok(()),
        }
    }

    fn open_records(&mut self, datagram: &[u8]) {
        let now = self.now();
        let mut rest = datagram;
        while !rest.is_empty() {
            let mut data = [0; MAX_DATAGRAM];
            let mut random = UnwrapErr(getrandom::SysRng);
            // An error is about a record that nobody has authenticated.
            let Ok(record) = self.dtls.handle_datagram(now, &mut random, rest, &mut data) else {
                return;
            };
            if let Some(length) = record.app_data {
                self.received.push_back(data[..length].to_vec());
            }
            rest = &rest[record.consumed..];
        }
    }
}

fn unreachable(error: std::io::Error) -> MeshcopError {
    MeshcopError::Unreachable(error.to_string())
}

/// A response, by the token of its request.
struct Response {
    token: u16,
    accepted: bool,
    payload: Vec<u8>,
}

enum Received {
    FromBorderRouter(Response),
    FromNode(Response),
}

/// An accepted commissioner.
struct Session {
    link: Link,
    id: Vec<u8>,
    mesh_local_prefix: [u8; 8],
    last_token: u16,
}

impl Session {
    fn open(address: SocketAddr, commissioner: &Commissioner) -> Result<Self> {
        let pskc = &commissioner.credentials.pskc;
        let link = match Link::connect(address, pskc) {
            // One forged datagram ends a DTLS handshake.
            Err(MeshcopError::Dtls(_)) => Link::connect(address, pskc)?,
            connected => connected?,
        };
        let mut session = Self {
            link,
            id: Vec::new(),
            mesh_local_prefix: commissioner.credentials.mesh_local_prefix,
            last_token: UnwrapErr(getrandom::SysRng).next_u32() as u16,
        };
        let petition = tlv(COMMISSIONER_ID, commissioner.name.as_bytes());
        let answer = session.request("c/cp", &petition, REQUEST_TIMEOUT)?;
        let answer = tlvs(&answer).unwrap_or_default();
        let value = |wanted| answer.iter().find(|tlv| tlv.0 == wanted).map(|tlv| tlv.1);
        match (value(STATE), value(COMMISSIONER_SESSION_ID)) {
            (Some([ACCEPT]), Some(id)) => session.id = id.to_vec(),
            _ => {
                let active = value(COMMISSIONER_ID).map(String::from_utf8_lossy);
                return Err(MeshcopError::Refused(match active {
                    Some(name) => format!("{:?} is the network's commissioner", name),
                    None => "the leader gave no reason".into(),
                }));
            }
        }
        Ok(session)
    }

    fn resign(mut self) {
        let mut resignation = tlv(STATE, &[REJECT]);
        resignation.extend(tlv(COMMISSIONER_SESSION_ID, &self.id));
        if let Err(error) = self.request("c/ca", &resignation, RESIGN_TIMEOUT) {
            log::debug!("The border router did not confirm the resignation: {error}");
        }
        self.link.dtls.close();
        let _ = self.link.transmit();
    }

    fn next_token(&mut self) -> u16 {
        self.last_token = self.last_token.wrapping_add(1);
        self.last_token
    }

    /// Send the border router a request, until it answers.
    fn request(&mut self, path: &str, payload: &[u8], timeout: Duration) -> Result<Vec<u8>> {
        let token = self.next_token();
        let message = post(Type::Con, token, path, payload);
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            self.link.send(&message)?;
            let again = deadline.min(Instant::now() + REQUEST_INTERVAL);
            while Instant::now() < again {
                match self.receive(again)? {
                    Some(Received::FromBorderRouter(response)) if response.token == token => {
                        return match response.accepted {
                            true => Ok(response.payload),
                            false => Err(MeshcopError::Refused(format!("{} failed", path))),
                        };
                    }
                    _ => {}
                }
            }
        }
        Err(MeshcopError::Unreachable(format!("no answer to {}", path)))
    }

    /// The next response, or `None` when there is none until then.
    fn receive(&mut self, until: Instant) -> Result<Option<Received>> {
        if self.link.received.is_empty() {
            self.link.wait(until)?;
        }
        let Some(data) = self.link.received.pop_front() else {
            return Ok(None);
        };
        let Ok(message) = Message::parse(&data) else {
            return Ok(None);
        };
        if message.is_confirmable() {
            self.link.send(&acknowledgement(message.message_id()))?;
        }
        Ok(if message.uri_path_is("c/ur") {
            from_node(message.payload()).map(Received::FromNode)
        } else {
            response(&message).map(Received::FromBorderRouter)
        })
    }

    /// Have the border router send a request to a node.
    fn ask(&mut self, request: &[u8]) -> Result<()> {
        let token = self.next_token();
        self.link.send(&post(Type::Non, token, "c/ut", request))
    }

    fn diagnostic_request(&mut self, rloc16: u16) -> (u16, Vec<u8>) {
        let token = self.next_token();
        let types = tlv(diagnostic_tlvs::TYPE_LIST, diagnostic_tlvs::REQUESTED);
        let mut datagram = [TMF_PORT.to_be_bytes(), TMF_PORT.to_be_bytes()].concat();
        datagram.extend(post(Type::Con, token, "d/dg", &types));
        let mut address = self.mesh_local_prefix.to_vec();
        address.extend([0, 0, 0, 0xff, 0xfe, 0]);
        address.extend(rloc16.to_be_bytes());
        let mut request = tlv(UDP_ENCAPSULATION, &datagram);
        request.extend(tlv(IPV6_ADDRESS, &address));
        (token, request)
    }

    fn collect(&mut self, on_node: &dyn Fn(ThreadDiagnosticsNode)) -> Result<()> {
        struct Question {
            rloc16: u16,
            request: Vec<u8>,
            attempts: u8,
            asked_at: Instant,
        }
        let deadline = Instant::now() + COLLECTION_LIMIT;
        let mut known = BTreeSet::from([LEADER]);
        let mut waiting = VecDeque::from([LEADER]);
        let mut open: BTreeMap<u16, Question> = BTreeMap::new();
        let mut answered = 0;

        while !(waiting.is_empty() && open.is_empty()) && Instant::now() < deadline {
            while open.len() < NODES_AT_ONCE {
                let Some(rloc16) = waiting.pop_front() else {
                    break;
                };
                let (token, request) = self.diagnostic_request(rloc16);
                self.ask(&request)?;
                let question = Question {
                    rloc16,
                    request,
                    attempts: 1,
                    asked_at: Instant::now(),
                };
                open.insert(token, question);
            }
            for question in open.values_mut() {
                if question.asked_at.elapsed() >= NODE_INTERVAL {
                    if question.attempts < NODE_ATTEMPTS {
                        self.ask(&question.request)?;
                    }
                    question.attempts += 1;
                    question.asked_at = Instant::now();
                }
            }
            open.retain(|_, question| {
                let silent = question.attempts > NODE_ATTEMPTS;
                if silent {
                    log::debug!("Node {:04x} did not answer", question.rloc16);
                }
                !silent
            });

            let Some(Received::FromNode(response)) = self.receive(Instant::now() + TICK)? else {
                continue;
            };
            if open.remove(&response.token).is_none() {
                continue;
            }
            let Some(node) = diagnostic_tlvs::decode(&response.payload) else {
                continue;
            };
            let Some(rloc16) = node.rloc16 else {
                continue;
            };
            known.insert(rloc16);
            let routers = node.route64.iter().flat_map(|route| &route.entries);
            let routers = routers.map(|entry| u16::from(entry.router_id) << 10);
            let children = node.child_table.iter().flatten();
            let children = children.map(|child| rloc16 & 0xfc00 | child.child_id);
            waiting.extend(routers.chain(children).filter(|other| known.insert(*other)));
            answered += 1;
            on_node(node);
        }
        if answered == 0 {
            return Err(MeshcopError::Silent);
        }
        Ok(())
    }
}

/// What a node said, out of the datagram that the border router forwarded.
fn from_node(forwarded: &[u8]) -> Option<Response> {
    let tlvs = tlvs(forwarded)?;
    let (_, datagram) = tlvs.iter().find(|tlv| tlv.0 == UDP_ENCAPSULATION)?;
    let (_ports, message) = datagram.split_first_chunk::<4>()?;
    response(&Message::parse(message).ok()?)
}

fn response(message: &Message) -> Option<Response> {
    message.is_response().then_some(())?;
    Some(Response {
        token: u16::from_be_bytes(message.token().try_into().ok()?),
        accepted: message.code().class() == 2,
        payload: message.payload().to_vec(),
    })
}

/// A request, with its token for a message id as well.
fn post(kind: Type, token: u16, path: &str, payload: &[u8]) -> Vec<u8> {
    let mut message = [0; 512];
    let length = MessageBuilder::new(&mut message, kind, Code::POST, token, &token.to_be_bytes())
        .and_then(|mut builder| {
            builder.uri_path(path)?;
            builder.finish_with_payload(payload)
        })
        .expect("a request is far shorter than its buffer");
    message[..length].to_vec()
}

fn acknowledgement(message_id: u16) -> Vec<u8> {
    const EMPTY_ACK: [u8; 2] = [0x60, 0];
    [EMPTY_ACK, message_id.to_be_bytes()].concat()
}

/// The values written here are all shorter than the 255 bytes that need an
/// extended length.
fn tlv(tlv_type: u8, value: &[u8]) -> Vec<u8> {
    let mut out = vec![tlv_type, value.len() as u8];
    out.extend(value);
    out
}

/// A border router with a mesh behind it, for the tests here and in
/// `state::thread_diagnostics`. It answers the way OpenThread's does.
#[cfg(test)]
pub mod mock {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread::{self, JoinHandle};

    use super::*;

    pub const PSKC: [u8; 16] = [7; 16];

    pub fn commissioner() -> Commissioner {
        Commissioner {
            credentials: CommissionerCredentials {
                pskc: PSKC,
                mesh_local_prefix: [0xfd, 1, 2, 3, 4, 5, 6, 7],
            },
            name: "the tests".into(),
        }
    }

    #[derive(Clone, Default)]
    pub struct Mesh {
        /// Each node's answer. The first is the leader's.
        pub nodes: Vec<(u16, Vec<u8>)>,
        /// Whoever is the commissioner already.
        pub active: Option<&'static str>,
        /// How many requests to a node get lost.
        pub lost: usize,
        /// Send datagrams that anyone could have forged along with every answer.
        pub forged: bool,
        /// A forged alert that ends the first handshake, as level and description.
        pub forged_alert: Option<[u8; 2]>,
    }

    #[derive(Default)]
    pub struct Seen {
        pub commissioners: Vec<String>,
        pub asked: Vec<u16>,
        pub resigned: Vec<Vec<u8>>,
    }

    pub struct MockBorderAgent {
        pub address: SocketAddr,
        pub seen: Arc<Mutex<Seen>>,
        stop: Arc<AtomicBool>,
        thread: Option<JoinHandle<()>>,
    }

    impl MockBorderAgent {
        pub fn start(mesh: Mesh) -> Self {
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            let address = socket.local_addr().unwrap();
            let seen = Arc::new(Mutex::new(Seen::default()));
            let stop = Arc::new(AtomicBool::new(false));
            let thread = {
                let (seen, stop) = (seen.clone(), stop.clone());
                thread::spawn(move || serve(socket, mesh, &seen, &stop))
            };
            Self {
                address,
                seen,
                stop,
                thread: Some(thread),
            }
        }
    }

    impl Drop for MockBorderAgent {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    fn serve(socket: UdpSocket, mut mesh: Mesh, seen: &Mutex<Seen>, stop: &AtomicBool) {
        socket
            .set_read_timeout(Some(Duration::from_millis(5)))
            .unwrap();
        let mut random = UnwrapErr(getrandom::SysRng);
        let mut client: Option<(SocketAddr, Dtls<SoftCrypto, SoftP256>)> = None;
        while !stop.load(Ordering::Relaxed) {
            let mut datagram = [0; MAX_DATAGRAM];
            let Ok((length, from)) = socket.recv_from(&mut datagram) else {
                continue;
            };
            if client.as_ref().is_none_or(|(address, _)| *address != from) {
                if let Some([level, description]) = mesh.forged_alert.take() {
                    let header = [21, 0xfe, 0xfd, 0, 0, 0, 0, 0, 0, 0, 9, 0, 2];
                    let alert = [&header[..], &[level, description]].concat();
                    socket.send_to(&alert, from).unwrap();
                    continue;
                }
                let config = Config::OPENTHREAD;
                let server = Dtls::server(SoftCrypto, SoftP256, &PSKC, config, b"id", &mut random);
                client = Some((from, server.unwrap()));
            }
            let (_, dtls) = client.as_mut().unwrap();
            let mut data = [0; MAX_DATAGRAM];
            let mut rest = &datagram[..length];
            while !rest.is_empty() {
                let now = ThreadInstant::ZERO;
                let Ok(record) = dtls.handle_datagram(now, &mut random, rest, &mut data) else {
                    break;
                };
                rest = &rest[record.consumed..];
                let Some(length) = record.app_data else {
                    continue;
                };
                for answer in answers(&data[..length], &mut mesh, seen) {
                    if mesh.forged {
                        let oversized = [&[23, 0xfe, 0xfd, 0, 1][..], &[9; 6], &[5, 0], &[1; 1280]];
                        socket.send_to(&oversized.concat(), from).unwrap();
                        socket.send_to(&[0xff; 40], from).unwrap();
                    }
                    let mut datagram = [0; MAX_DATAGRAM];
                    let length = dtls.send(&answer, &mut datagram).unwrap();
                    socket.send_to(&datagram[..length], from).unwrap();
                }
            }
            let mut datagram = [0; MAX_DATAGRAM];
            while let Some(length) = dtls.poll_transmit(&mut datagram) {
                socket.send_to(&datagram[..length], from).unwrap();
            }
        }
    }

    fn message(kind: Type, code: Code, token: &[u8], path: &str, payload: &[u8]) -> Vec<u8> {
        let id = u16::from_be_bytes(token.try_into().unwrap());
        let mut out = [0; 1024];
        let mut builder = MessageBuilder::new(&mut out, kind, code, id, token).unwrap();
        if !path.is_empty() {
            builder.uri_path(path).unwrap();
        }
        let length = builder.finish_with_payload(payload).unwrap();
        out[..length].to_vec()
    }

    fn answers(data: &[u8], mesh: &mut Mesh, seen: &Mutex<Seen>) -> Vec<Vec<u8>> {
        let request = Message::parse(data).unwrap();
        let sent = tlvs(request.payload()).unwrap();
        let value = |wanted| sent.iter().find(|tlv| tlv.0 == wanted).unwrap().1;
        let mut seen = seen.lock().unwrap();
        // The leader decides, so the border router acknowledges first.
        let from_leader = |payload: &[u8]| {
            vec![
                acknowledgement(request.message_id()),
                message(Type::Non, Code::CHANGED, request.token(), "", payload),
            ]
        };
        if request.uri_path_is("c/cp") {
            let name = String::from_utf8_lossy(value(COMMISSIONER_ID)).into_owned();
            seen.commissioners.push(name);
            return from_leader(&match mesh.active {
                Some(active) => [
                    tlv(STATE, &[REJECT]),
                    tlv(COMMISSIONER_ID, active.as_bytes()),
                ]
                .concat(),
                None => [
                    tlv(STATE, &[ACCEPT]),
                    tlv(COMMISSIONER_SESSION_ID, &[0x24, 0xe0]),
                ]
                .concat(),
            });
        }
        if request.uri_path_is("c/ca") {
            assert_eq!(value(STATE), [REJECT]);
            let session = value(COMMISSIONER_SESSION_ID).to_vec();
            seen.resigned.push(session);
            return from_leader(&tlv(STATE, &[REJECT]));
        }

        assert!(request.uri_path_is("c/ut"));
        let address = value(IPV6_ADDRESS);
        assert_eq!(address[..8], commissioner().credentials.mesh_local_prefix);
        assert_eq!(address[8..14], [0, 0, 0, 0xff, 0xfe, 0]);
        let rloc16 = u16::from_be_bytes([address[14], address[15]]);
        seen.asked.push(rloc16);
        if mesh.lost > 0 {
            mesh.lost -= 1;
            return Vec::new();
        }
        let node = match rloc16 {
            LEADER => mesh.nodes.first(),
            _ => mesh.nodes.iter().find(|node| node.0 == rloc16),
        };
        let Some((_, answer)) = node else {
            return Vec::new();
        };
        let (_ports, question) = value(UDP_ENCAPSULATION).split_first_chunk::<4>().unwrap();
        let question = Message::parse(question).unwrap();
        assert!(question.uri_path_is("d/dg"));
        let answer = message(Type::Ack, Code::CHANGED, question.token(), "", answer);
        let ports = [TMF_PORT.to_be_bytes(), TMF_PORT.to_be_bytes()].concat();
        let length = (ports.len() + answer.len()) as u16;
        let mut forwarded = vec![UDP_ENCAPSULATION, 0xff];
        forwarded.extend(length.to_be_bytes());
        forwarded.extend([ports, answer].concat());
        forwarded.extend(tlv(IPV6_ADDRESS, address));
        let forward = message(Type::Non, Code::POST, &[0, 1], "c/ur", &forwarded);
        vec![forward]
    }

    /// A node's answer: what identifies it, the routers it knows and the
    /// children it has.
    pub fn node(rloc16: u16, routers: &[u8], children: &[u16]) -> (u16, Vec<u8>) {
        let mut answer = tlv(0, &[&[0; 6][..], &rloc16.to_be_bytes()].concat());
        answer.extend(tlv(1, &rloc16.to_be_bytes()));
        if !routers.is_empty() {
            let mask = routers.iter().fold(0u64, |mask, id| mask | 1 << (63 - id));
            let mut route64 = vec![1];
            route64.extend(mask.to_be_bytes());
            route64.extend(routers.iter().map(|_| 0xf1));
            answer.extend(tlv(5, &route64));
        }
        let children = children.iter().flat_map(|child| {
            let [high, low] = (12 << 11 | 3 << 9 | child).to_be_bytes();
            [high, low, 0]
        });
        answer.extend(tlv(16, &children.collect::<Vec<u8>>()));
        (rloc16, answer)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::mock::{commissioner, node, Mesh, MockBorderAgent};
    use super::*;

    /// The nodes that a collection found, in the order of their RLOC16s.
    fn collected(agents: &[&MockBorderAgent], commissioner: &Commissioner) -> Result<Vec<u16>> {
        let found = RefCell::new(Vec::new());
        let addresses: Vec<SocketAddr> = agents.iter().map(|agent| agent.address).collect();
        collect(&addresses, commissioner, &|node| {
            found.borrow_mut().push(node.rloc16.unwrap());
        })?;
        let mut found = found.into_inner();
        found.sort();
        Ok(found)
    }

    /// Router 35 leads router 26; both have a child.
    fn mesh() -> Mesh {
        Mesh {
            nodes: vec![
                node(0x8c00, &[26, 35], &[3]),
                node(0x6800, &[26, 35], &[1]),
                node(0x8c03, &[], &[]),
                node(0x6801, &[], &[]),
            ],
            ..Mesh::default()
        }
    }

    #[test]
    fn the_whole_mesh_is_found_from_its_leader() {
        let agent = MockBorderAgent::start(mesh());
        let found = collected(&[&agent], &commissioner()).unwrap();
        assert_eq!(found, [0x6800, 0x6801, 0x8c00, 0x8c03]);

        let mut seen = agent.seen.lock().unwrap();
        assert_eq!(seen.commissioners, ["the tests"]);
        assert_eq!(seen.resigned, [[0x24, 0xe0]]);
        // The leader is not asked again by its own address.
        seen.asked.sort();
        assert_eq!(seen.asked, [0x6800, 0x6801, 0x8c03, LEADER]);
    }

    #[test]
    fn a_lost_request_is_repeated_and_a_silent_node_given_up() {
        let mut mesh = mesh();
        mesh.lost = 2;
        mesh.nodes.retain(|node| node.0 != 0x6801);
        let agent = MockBorderAgent::start(mesh);
        let found = collected(&[&agent], &commissioner()).unwrap();
        assert_eq!(found, [0x6800, 0x8c00, 0x8c03]);

        let seen = agent.seen.lock().unwrap();
        let asked = |rloc16| seen.asked.iter().filter(|asked| **asked == rloc16).count();
        assert_eq!(asked(LEADER), 3);
        assert_eq!(asked(0x6801), usize::from(NODE_ATTEMPTS));
    }

    #[test]
    fn a_mesh_that_says_nothing_is_an_error_and_the_role_is_given_back() {
        let agent = MockBorderAgent::start(Mesh::default());
        let error = collected(&[&agent], &commissioner()).unwrap_err();
        assert_eq!(error, MeshcopError::Silent);
        assert_eq!(agent.seen.lock().unwrap().resigned.len(), 1);
    }

    #[test]
    fn a_wrong_pskc_is_told_from_a_border_router_that_is_gone() {
        let agent = MockBorderAgent::start(mesh());
        let mut wrong = commissioner();
        wrong.credentials.pskc[0] ^= 1;
        let error = collected(&[&agent], &wrong).unwrap_err();
        assert!(matches!(error, MeshcopError::Dtls(_)), "{error}");

        let gone = MockBorderAgent::start(mesh());
        let address = gone.address;
        drop(gone);
        let error = collect(&[address], &commissioner(), &|_| {}).unwrap_err();
        assert!(matches!(error, MeshcopError::Unreachable(_)), "{error}");
        // The next border router is tried.
        let addresses = [address, agent.address];
        collect(&addresses, &commissioner(), &|_| {}).unwrap();
    }

    #[test]
    fn another_commissioner_is_left_alone() {
        let busy = Mesh {
            active: Some("someone else"),
            ..mesh()
        };
        let agents = [busy.clone(), busy].map(MockBorderAgent::start);
        let error = collected(&[&agents[0], &agents[1]], &commissioner()).unwrap_err();
        assert!(error.to_string().contains("\"someone else\""), "{error}");
        assert_eq!(
            error.partial_reason(),
            ThreadDiagnosticsPartial::PetitionRejected
        );
        assert!(agents[1].seen.lock().unwrap().commissioners.is_empty());
    }

    #[test]
    fn forged_datagrams_do_not_end_a_collection() {
        const CLOSE_NOTIFY: [u8; 2] = [1, 0];
        const HANDSHAKE_FAILURE: [u8; 2] = [2, 40];
        for alert in [CLOSE_NOTIFY, HANDSHAKE_FAILURE] {
            let agent = MockBorderAgent::start(Mesh {
                forged: true,
                forged_alert: Some(alert),
                ..mesh()
            });
            let found = collected(&[&agent], &commissioner()).unwrap();
            assert_eq!(found.len(), 4);
        }
    }
}
