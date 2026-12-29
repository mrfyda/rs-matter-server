//! The controller actor.
//!
//! `Matter` is `!Send`: it carries a `dyn DeviceAttestation` and its transport
//! state, so it must stay on the executor thread that polls it. Every WebSocket
//! connection therefore reaches Matter through this one channel, which also
//! means no lock is needed around it. Operations on different nodes run side by
//! side; those on one node take [turns](super::turns).
//!
//! The op set is deliberately small — read, write, invoke, and the lifecycle
//! operations that need the commissioner. Everything else the protocol exposes
//! (fabric lists, ACLs, bindings, ICD registration, decommissioning) is a
//! cluster operation composed from these three in the `api` layer, so the
//! actor never grows a case per protocol command.

use std::net::{SocketAddr, SocketAddrV6};
use std::num::NonZeroU8;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_channel::{Receiver, Sender};
use serde_json::Value;

use rs_matter::crypto::{CanonPkcSecretKey, Crypto};
use rs_matter::im::AttrPath;
use rs_matter::transport::network::mdns::{CommissionableFilter, MdnsBrowseMatch, MdnsBrowseQuery};
use rs_matter::transport::network::Address;
use rs_matter::Matter;

use crate::protocol::error::{ApiError, CommissionFailure, DeviceStatus, ErrorCode};
use crate::protocol::model::{AttributesData, CommissionableNodeData};

use futures_util::stream::{FuturesUnordered, StreamExt};

use super::clusters::FieldKind;
use super::commissioning::{commission_at_address, Completion, NetworkCredentials, Peer};
use super::controller::persist_fabric;
use super::interaction::{self, BatchedAnswer, BatchedCommand, WriteRequest};
use super::read::{self, ReadRequest, Report, Subscription, Terms};
use super::tlv_json::TlvNode;
use super::turns::{Lane, Turns};

/// How long a caller waits for the actor before giving up. Matter's own
/// retransmit budget for an unreachable node is around 30 s, so this sits just
/// above it: long enough that a slow-but-alive device still answers, short
/// enough that a wedged operation cannot pin a WebSocket request forever.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(45);
/// Commissioning runs PASE, AddNOC, CASE and CommissioningComplete end to end.
const COMMISSIONING_TIMEOUT: Duration = Duration::from_secs(180);
/// An interview reads every attribute of every endpoint.
const INTERVIEW_TIMEOUT: Duration = Duration::from_secs(120);

/// Identity of the controller's own fabric.
#[derive(Clone, Debug)]
pub struct FabricInfo {
    pub fabric_id: u64,
    pub compressed_fabric_id: u64,
    pub fabric_index: u8,
    pub node_id: u64,
    pub vendor_id: u16,
    pub label: String,
}

/// How to reach the device being commissioned.
#[derive(Clone, Debug)]
pub enum CommissionTarget {
    /// An address supplied by the caller; no discovery is performed.
    Address { address: String },
    /// Discover the device over mDNS using a commissionable filter.
    Discovered {
        filter: CommissionableFilter,
        timeout_ms: u32,
        /// See [`Peer::reach_by`].
        reach_by: Option<Instant>,
    },
    /// Scan for the device over Bluetooth using the same filter mDNS would.
    ///
    /// The variant exists in every build so the protocol layer needs no
    /// `cfg`; a build without Bluetooth answers with a specific error rather
    /// than pretending the command is unknown.
    Bluetooth {
        filter: CommissionableFilter,
        timeout_secs: u16,
        /// See [`Peer::reach_by`].
        reach_by: Option<Instant>,
        /// The network the device is to be told to join. A device reached over
        /// Bluetooth has none yet, so without these it can never be reached
        /// over IP to finish. Resolved by the protocol layer, which owns
        /// credential storage.
        credentials: Option<NetworkCredentials>,
    },
}

impl CommissionTarget {
    /// How long finding the device may take, before it is commissioned.
    fn search_time(&self) -> Duration {
        match self {
            Self::Address { .. } => Duration::ZERO,
            Self::Discovered { timeout_ms, .. } => Duration::from_millis((*timeout_ms).into()),
            Self::Bluetooth { timeout_secs, .. } => Duration::from_secs((*timeout_secs).into()),
        }
    }
}

/// A unit of Matter work.
#[derive(Debug)]
pub enum MatterOp {
    FabricInfo,
    SetFabricLabel {
        label: String,
    },
    Commission {
        target: CommissionTarget,
        passcode: u32,
        node_id: u64,
    },
    DiscoverCommissionable {
        filter: CommissionableFilter,
        timeout_ms: u32,
        limit: usize,
    },
    ReadAttributes {
        node_id: u64,
        paths: Vec<AttrPath>,
        fabric_filtered: bool,
    },
    /// Ask a node to report changes as they happen, instead of being polled.
    Subscribe {
        node_id: u64,
        request: ReadRequest,
        terms: Terms,
    },
    /// Read what a client asks for, with the statuses and versions that the
    /// server's own reads leave out.
    Read {
        node_id: u64,
        request: ReadRequest,
    },
    WriteAttribute {
        node_id: u64,
        request: WriteRequest,
    },
    InvokeBatch {
        node_id: u64,
        commands: Vec<BatchedCommand>,
        timed_timeout_ms: Option<u16>,
    },
    Invoke {
        node_id: u64,
        endpoint: u16,
        cluster: u32,
        command: u32,
        payload: TlvNode,
        timed_timeout_ms: Option<u16>,
        response_kind: FieldKind,
    },
    Interview {
        node_id: u64,
    },
    Ping {
        node_id: u64,
    },
    /// Derive a PAKE verifier for an enhanced commissioning window. It needs
    /// the actor's crypto backend, but touches no radio.
    PakeVerifier {
        passcode: u32,
        salt: Vec<u8>,
        iterations: u32,
    },
}

impl MatterOp {
    fn timeout(&self) -> Duration {
        match self {
            Self::Commission { target, .. } => target.search_time() + COMMISSIONING_TIMEOUT,
            // A subscription starts with a report of everything, and a client may
            // ask for as much.
            Self::Interview { .. } | Self::Subscribe { .. } | Self::Read { .. } => {
                INTERVIEW_TIMEOUT
            }
            Self::DiscoverCommissionable { timeout_ms, .. } => {
                // Discovery is bounded by its own browse window; allow a little
                // slack for the responder to hand results over.
                Duration::from_millis(*timeout_ms as u64) + Duration::from_secs(5)
            }
            _ => DEFAULT_TIMEOUT,
        }
    }

    /// Which other operations this one waits for.
    fn turn(&self) -> Option<(u64, Lane)> {
        match self {
            Self::ReadAttributes { node_id, .. }
            | Self::Read { node_id, .. }
            | Self::WriteAttribute { node_id, .. }
            | Self::InvokeBatch { node_id, .. }
            | Self::Invoke { node_id, .. }
            | Self::Ping { node_id } => Some((*node_id, Lane::Client)),
            Self::Subscribe { node_id, .. } | Self::Interview { node_id } => {
                Some((*node_id, Lane::Full))
            }
            _ => None,
        }
    }

    /// What a timeout means: for an op on a node, that the node is not there.
    fn timeout_code(&self) -> ErrorCode {
        match self {
            Self::ReadAttributes { .. }
            | Self::Read { .. }
            | Self::Subscribe { .. }
            | Self::WriteAttribute { .. }
            | Self::InvokeBatch { .. }
            | Self::Invoke { .. }
            | Self::Interview { .. }
            | Self::Ping { .. } => ErrorCode::NodeNotResolving,
            Self::Commission { .. } => ErrorCode::NodeCommissionFailed,
            _ => ErrorCode::SdkStackError,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::FabricInfo => "fabric_info",
            Self::SetFabricLabel { .. } => "set_fabric_label",
            Self::Commission { .. } => "commission",
            Self::DiscoverCommissionable { .. } => "discover",
            Self::ReadAttributes { .. } | Self::Read { .. } => "read",
            Self::Subscribe { .. } => "subscribe",
            Self::WriteAttribute { .. } => "write",
            Self::Invoke { .. } | Self::InvokeBatch { .. } => "invoke",
            Self::Interview { .. } => "interview",
            Self::Ping { .. } => "ping",
            Self::PakeVerifier { .. } => "pake_verifier",
        }
    }
}

/// What an op produced.
#[derive(Debug)]
pub enum MatterOutcome {
    Empty,
    Invoked {
        response: Value,
        /// When the command went to the device.
        sent: Instant,
    },
    Bytes(Vec<u8>),
    Attributes(AttributesData),
    Fabric(FabricInfo),
    /// By endpoint.
    WriteStatus(Vec<(u16, DeviceStatus)>),
    Report(Report),
    Batch(Vec<Option<BatchedAnswer>>),
    Commissioned {
        node_id: u64,
        address: String,
        /// The fabric slot the *device* assigned to us, needed later to
        /// remove ourselves from it.
        device_fabric_index: u8,
    },
    Discovered(Vec<CommissionableNodeData>),
    Subscribed(Subscription),
}

/// One queued op and where its answer goes. Opaque to callers: it exists so
/// the actor's channel type can be named, not to be constructed elsewhere.
pub struct Request {
    op: MatterOp,
    reply: Sender<Result<MatterOutcome, ApiError>>,
}

#[cfg(test)]
impl Request {
    pub(crate) fn op(&self) -> &MatterOp {
        &self.op
    }

    pub(crate) fn answer(self, outcome: Result<MatterOutcome, ApiError>) {
        let _ = self.reply.try_send(outcome);
    }
}

/// The client half of the actor. Cheap to clone; safe to hold on any thread.
#[derive(Clone)]
pub struct MatterHandle {
    tx: Sender<Request>,
    turns: Arc<Turns<(u64, Lane)>>,
}

impl MatterHandle {
    /// Submit an op once the ones before it on the same node are done, and wait
    /// for its reply.
    ///
    /// A timeout here means the actor is stuck on Matter I/O, not that the
    /// caller's request was invalid, so it never maps to an argument error; see
    /// [`MatterOp::timeout_code`].
    pub async fn call(&self, op: MatterOp) -> Result<MatterOutcome, ApiError> {
        let turn = op.turn();
        self.call_in_turn(op, turn).await
    }

    async fn call_in_turn(
        &self,
        op: MatterOp,
        turn: Option<(u64, Lane)>,
    ) -> Result<MatterOutcome, ApiError> {
        let _turn = match turn {
            Some(turn) => Some(self.turns.take(turn).await),
            None => None,
        };
        let timeout = op.timeout();
        let name = op.name();
        let timeout_code = op.timeout_code();
        let (reply_tx, reply_rx) = async_channel::bounded(1);
        self.tx
            .send(Request {
                op,
                reply: reply_tx,
            })
            .await
            .map_err(|_| ApiError::sdk("Matter controller is not running"))?;

        let receive = async { reply_rx.recv().await.ok() };
        let expire = async {
            async_io::Timer::after(timeout).await;
            None
        };
        match futures_lite::future::or(receive, expire).await {
            Some(result) => result,
            None => {
                let details = format!(
                    "Matter operation '{}' timed out after {}s",
                    name,
                    timeout.as_secs()
                );
                Err(match timeout_code {
                    ErrorCode::NodeCommissionFailed => {
                        ApiError::commission_failed(CommissionFailure::Timeout, details)
                    }
                    code => ApiError::new(code, details),
                })
            }
        }
    }

    pub async fn fabric_info(&self) -> Result<FabricInfo, ApiError> {
        match self.call(MatterOp::FabricInfo).await? {
            MatterOutcome::Fabric(info) => Ok(info),
            other => Err(unexpected(other)),
        }
    }

    pub async fn set_fabric_label(&self, label: &str) -> Result<(), ApiError> {
        self.call(MatterOp::SetFabricLabel {
            label: label.to_string(),
        })
        .await
        .map(|_| ())
    }

    pub async fn read_attributes(
        &self,
        node_id: u64,
        paths: Vec<AttrPath>,
        fabric_filtered: bool,
    ) -> Result<AttributesData, ApiError> {
        match self
            .call(MatterOp::ReadAttributes {
                node_id,
                paths,
                fabric_filtered,
            })
            .await?
        {
            MatterOutcome::Attributes(attributes) => Ok(attributes),
            other => Err(unexpected(other)),
        }
    }

    /// Read for the server's own sake, without holding up what clients ask of
    /// the node.
    pub async fn read_in_background(
        &self,
        node_id: u64,
        paths: Vec<AttrPath>,
    ) -> Result<AttributesData, ApiError> {
        let op = MatterOp::ReadAttributes {
            node_id,
            paths,
            fabric_filtered: false,
        };
        match self
            .call_in_turn(op, Some((node_id, Lane::Background)))
            .await?
        {
            MatterOutcome::Attributes(attributes) => Ok(attributes),
            other => Err(unexpected(other)),
        }
    }

    /// Subscribe to everything on a node.
    ///
    /// The answer carries the priming report, so a caller that would otherwise
    /// have read the node can use this instead of doing both.
    pub async fn subscribe(
        &self,
        node_id: u64,
        min_interval_secs: u16,
        max_interval_secs: u16,
    ) -> Result<Subscription, ApiError> {
        let terms = Terms {
            min_interval_secs,
            max_interval_secs,
            keep_subscriptions: false,
        };
        self.subscribe_to(node_id, interaction::everything(), terms)
            .await
    }

    pub async fn subscribe_to(
        &self,
        node_id: u64,
        request: ReadRequest,
        terms: Terms,
    ) -> Result<Subscription, ApiError> {
        match self
            .call(MatterOp::Subscribe {
                node_id,
                request,
                terms,
            })
            .await?
        {
            MatterOutcome::Subscribed(subscription) => Ok(subscription),
            other => Err(unexpected(other)),
        }
    }

    pub async fn read(&self, node_id: u64, request: ReadRequest) -> Result<Report, ApiError> {
        match self.call(MatterOp::Read { node_id, request }).await? {
            MatterOutcome::Report(report) => Ok(report),
            other => Err(unexpected(other)),
        }
    }

    pub async fn write_attribute(
        &self,
        node_id: u64,
        request: WriteRequest,
    ) -> Result<Vec<(u16, DeviceStatus)>, ApiError> {
        match self
            .call(MatterOp::WriteAttribute { node_id, request })
            .await?
        {
            MatterOutcome::WriteStatus(statuses) => Ok(statuses),
            other => Err(unexpected(other)),
        }
    }

    pub async fn invoke_batch(
        &self,
        node_id: u64,
        commands: Vec<BatchedCommand>,
        timed_timeout_ms: Option<u16>,
    ) -> Result<Vec<Option<BatchedAnswer>>, ApiError> {
        match self
            .call(MatterOp::InvokeBatch {
                node_id,
                commands,
                timed_timeout_ms,
            })
            .await?
        {
            MatterOutcome::Batch(answers) => Ok(answers),
            other => Err(unexpected(other)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn invoke(
        &self,
        node_id: u64,
        endpoint: u16,
        cluster: u32,
        command: u32,
        payload: TlvNode,
        timed_timeout_ms: Option<u16>,
        response_kind: FieldKind,
    ) -> Result<Value, ApiError> {
        self.invoke_and_time(
            node_id,
            endpoint,
            cluster,
            command,
            payload,
            timed_timeout_ms,
            response_kind,
        )
        .await
        .map(|(response, _)| response)
    }

    /// [`Self::invoke`], and when the command went to the device: it may have
    /// waited for others first.
    #[allow(clippy::too_many_arguments)]
    pub async fn invoke_and_time(
        &self,
        node_id: u64,
        endpoint: u16,
        cluster: u32,
        command: u32,
        payload: TlvNode,
        timed_timeout_ms: Option<u16>,
        response_kind: FieldKind,
    ) -> Result<(Value, Instant), ApiError> {
        match self
            .call(MatterOp::Invoke {
                node_id,
                endpoint,
                cluster,
                command,
                payload,
                timed_timeout_ms,
                response_kind,
            })
            .await?
        {
            MatterOutcome::Invoked { response, sent } => Ok((response, sent)),
            other => Err(unexpected(other)),
        }
    }

    pub async fn interview(&self, node_id: u64) -> Result<AttributesData, ApiError> {
        match self.call(MatterOp::Interview { node_id }).await? {
            MatterOutcome::Attributes(attributes) => Ok(attributes),
            other => Err(unexpected(other)),
        }
    }

    pub async fn ping(&self, node_id: u64) -> Result<(), ApiError> {
        self.call(MatterOp::Ping { node_id }).await.map(|_| ())
    }

    pub async fn commission(
        &self,
        target: CommissionTarget,
        passcode: u32,
        node_id: u64,
    ) -> Result<(u64, String, u8), ApiError> {
        match self
            .call(MatterOp::Commission {
                target,
                passcode,
                node_id,
            })
            .await?
        {
            MatterOutcome::Commissioned {
                node_id,
                address,
                device_fabric_index,
            } => Ok((node_id, address, device_fabric_index)),
            other => Err(unexpected(other)),
        }
    }

    pub async fn discover(
        &self,
        filter: CommissionableFilter,
        timeout_ms: u32,
        limit: usize,
    ) -> Result<Vec<CommissionableNodeData>, ApiError> {
        match self
            .call(MatterOp::DiscoverCommissionable {
                filter,
                timeout_ms,
                limit,
            })
            .await?
        {
            MatterOutcome::Discovered(nodes) => Ok(nodes),
            other => Err(unexpected(other)),
        }
    }

    pub async fn pake_verifier(
        &self,
        passcode: u32,
        salt: Vec<u8>,
        iterations: u32,
    ) -> Result<Vec<u8>, ApiError> {
        match self
            .call(MatterOp::PakeVerifier {
                passcode,
                salt,
                iterations,
            })
            .await?
        {
            MatterOutcome::Bytes(verifier) => Ok(verifier),
            other => Err(unexpected(other)),
        }
    }
}

/// The actor answered with a shape its op never produces, which can only be a
/// bug in this module.
fn unexpected(outcome: MatterOutcome) -> ApiError {
    ApiError::new(
        ErrorCode::SdkStackError,
        format!(
            "Matter controller returned an unexpected result: {:?}",
            outcome
        ),
    )
}

/// Create the channel pair. The receiver is driven by [`run`].
pub fn channel() -> (MatterHandle, Receiver<Request>) {
    let (tx, rx) = async_channel::bounded(8);
    let turns = Arc::default();
    (MatterHandle { tx, turns }, rx)
}

/// Everything the actor loop needs that is not `Matter` itself.
pub struct ActorContext<'a, C: Crypto> {
    pub matter: &'a Matter<'a>,
    pub crypto: C,
    pub issuer_private_key: &'a CanonPkcSecretKey,
    pub storage_path: PathBuf,
    /// The BTP state machine the transport is already chained to. Commissioning
    /// needs it to pump the GATT connection while the flow runs.
    #[cfg(all(feature = "bluetooth", target_os = "linux"))]
    pub btp: &'a rs_matter::transport::network::btp::Btp,
}

/// Serve one request to completion.
async fn serve<C: Crypto + Clone>(context: &ActorContext<'_, C>, request: Request) {
    let name = request.op.name();
    let outcome = execute(context, request.op).await;
    if let Err(error) = &outcome {
        log::debug!("Matter op '{}' failed: {}", name, error);
    }
    // A caller that timed out or disconnected has dropped its receiver; that
    // is normal and must not stop the actor.
    let _ = request.reply.send(outcome).await;
}

/// Run the actor until the channel closes.
///
/// This future must be polled on the same executor thread as the Matter
/// transport; it is never spawned onto a thread pool.
///
/// Requests are interleaved rather than run one after another. They used to be
/// strictly sequential, which was fine while every operation took
/// milliseconds, but Bluetooth commissioning holds the actor for the better
/// part of a minute — long enough that a routine `set_default_fabric_label`
/// queued behind it hit its own timeout and the server looked dead to its
/// client. Interleaving is on one thread, so `Matter` is still only ever
/// touched from here; rs-matter drives concurrent exchanges as a matter of
/// course, and each operation's scratch state lives on its own stack frame.
pub async fn run<C: Crypto + Clone>(context: ActorContext<'_, C>, rx: Receiver<Request>) {
    let mut in_flight = FuturesUnordered::new();

    loop {
        if in_flight.is_empty() {
            // Nothing to make progress on, so block for work rather than
            // spinning on an empty set.
            let Ok(request) = rx.recv().await else { break };
            in_flight.push(serve(&context, request));
            continue;
        }

        // Whichever comes first: another request, or an in-flight one
        // finishing. `or` polls the receive side first, so an arriving request
        // is picked up promptly even while long operations run.
        let accepted = futures_lite::future::or(async { Some(rx.recv().await) }, async {
            in_flight.next().await;
            None
        })
        .await;

        match accepted {
            Some(Ok(request)) => in_flight.push(serve(&context, request)),
            // The channel closed; finish what is already running first.
            Some(Err(_)) => break,
            None => {}
        }
    }

    while in_flight.next().await.is_some() {}

    log::info!("Matter controller stopped");
}

async fn execute<C: Crypto + Clone>(
    context: &ActorContext<'_, C>,
    op: MatterOp,
) -> Result<MatterOutcome, ApiError> {
    let matter = context.matter;
    let fabric_index = fabric_index(matter)?;

    match op {
        MatterOp::FabricInfo => Ok(MatterOutcome::Fabric(read_fabric_info(matter)?)),

        MatterOp::SetFabricLabel { label } => {
            matter
                .with_state(|state| state.fabrics.update_label(fabric_index, &label).map(|_| ()))
                .map_err(|e| {
                    ApiError::invalid_args(format!("Invalid fabric label: {:?}", e.code()))
                })?;
            persist_fabric(matter, &context.storage_path).map_err(|e| {
                ApiError::sdk(format!("Failed to persist the fabric label: {:?}", e))
            })?;
            Ok(MatterOutcome::Empty)
        }

        MatterOp::ReadAttributes {
            node_id,
            paths,
            fabric_filtered,
        } => interaction::read_attributes(
            matter,
            context.crypto.clone(),
            fabric_index,
            node_id,
            paths,
            fabric_filtered,
        )
        .await
        .map(MatterOutcome::Attributes),

        MatterOp::Subscribe {
            node_id,
            request,
            terms,
        } => {
            let crypto = context.crypto.clone();
            read::subscribe(matter, crypto, fabric_index, node_id, &request, terms)
                .await
                .map(MatterOutcome::Subscribed)
        }

        MatterOp::Read { node_id, request } => {
            let crypto = context.crypto.clone();
            read::read(matter, crypto, fabric_index, node_id, &request)
                .await
                .map(MatterOutcome::Report)
        }

        MatterOp::WriteAttribute { node_id, request } => {
            let crypto = context.crypto.clone();
            interaction::write_attribute(matter, crypto, fabric_index, node_id, &request)
                .await
                .map(MatterOutcome::WriteStatus)
        }

        MatterOp::InvokeBatch {
            node_id,
            commands,
            timed_timeout_ms,
        } => interaction::invoke_batch(
            matter,
            context.crypto.clone(),
            fabric_index,
            node_id,
            &commands,
            timed_timeout_ms,
        )
        .await
        .map(MatterOutcome::Batch),

        MatterOp::Invoke {
            node_id,
            endpoint,
            cluster,
            command,
            payload,
            timed_timeout_ms,
            response_kind,
        } => {
            let sent = Instant::now();
            interaction::invoke(
                matter,
                context.crypto.clone(),
                fabric_index,
                node_id,
                endpoint,
                cluster,
                command,
                payload,
                timed_timeout_ms,
                &response_kind,
            )
            .await
            .map(|response| MatterOutcome::Invoked { response, sent })
        }

        MatterOp::Interview { node_id } => interaction::read_attributes(
            matter,
            context.crypto.clone(),
            fabric_index,
            node_id,
            interaction::interview_paths(),
            false,
        )
        .await
        .map_err(|error| {
            // A failed interview has its own protocol error code, but a node
            // we could not reach at all keeps the more specific reason.
            if matches!(
                error.code,
                ErrorCode::NodeNotResolving | ErrorCode::NodeNotReady
            ) {
                error
            } else {
                ApiError::interview_failed(error.details)
            }
        })
        .map(MatterOutcome::Attributes),

        MatterOp::Ping { node_id } => {
            interaction::ping(matter, context.crypto.clone(), fabric_index, node_id)
                .await
                .map(|_| MatterOutcome::Empty)
        }

        MatterOp::PakeVerifier {
            passcode,
            salt,
            iterations,
        } => {
            super::spake2p_verifier::compute_verifier(&context.crypto, passcode, &salt, iterations)
                .map(MatterOutcome::Bytes)
        }

        MatterOp::DiscoverCommissionable {
            filter,
            timeout_ms,
            limit,
        } => discover(matter, filter, timeout_ms, limit).await,

        MatterOp::Commission {
            target,
            passcode,
            node_id,
        } => commission(context, fabric_index, target, passcode, node_id).await,
    }
}

fn fabric_index(matter: &Matter<'_>) -> Result<NonZeroU8, ApiError> {
    matter
        .with_state(|state| state.fabrics.iter().next().map(|fabric| fabric.fab_idx()))
        .ok_or_else(|| ApiError::sdk("No fabric is installed on the controller"))
}

pub(crate) fn read_fabric_info(matter: &Matter<'_>) -> Result<FabricInfo, ApiError> {
    matter
        .with_state(|state| {
            state.fabrics.iter().next().map(|fabric| FabricInfo {
                fabric_id: fabric.fabric_id(),
                compressed_fabric_id: fabric.compressed_fabric_id(),
                fabric_index: fabric.fab_idx().get(),
                node_id: fabric.node_id(),
                vendor_id: fabric.vendor_id(),
                label: fabric.label().to_string(),
            })
        })
        .ok_or_else(|| ApiError::sdk("No fabric is installed on the controller"))
}

/// Browse for commissionable devices.
///
/// The TXT record details the protocol can carry (vendor, product, device name)
/// are not surfaced by that API, so entries report what discovery does give:
/// the instance id and the address it answered on.
async fn discover(
    matter: &Matter<'_>,
    filter: CommissionableFilter,
    timeout_ms: u32,
    limit: usize,
) -> Result<MatterOutcome, ApiError> {
    let mut found = Vec::new();
    for instance_id in browse(matter, &filter, timeout_ms).await {
        if found.len() == limit {
            break;
        }
        let Some(address) = resolve(matter, instance_id).await else {
            continue;
        };
        let (ip, port) = match address {
            Address::Udp(socket) => (socket.ip().to_string(), socket.port()),
            other => (format!("{:?}", other), 0),
        };
        found.push(CommissionableNodeData {
            instance_name: Some(format!("{:016X}", instance_id)),
            port: Some(port),
            addresses: Some(vec![ip]),
            long_discriminator: filter.discriminator,
            vendor_id: filter.vendor_id,
            product_id: filter.product_id,
            device_type: filter.device_type,
            ..CommissionableNodeData::default()
        });
    }

    Ok(MatterOutcome::Discovered(found))
}

/// The instance ids of the commissionable devices that answer within `window_ms`.
async fn browse(matter: &Matter<'_>, filter: &CommissionableFilter, window_ms: u32) -> Vec<u64> {
    let query = MdnsBrowseQuery::Commissionable(filter.clone());
    let mut ids = Vec::new();
    let browsed = matter
        .transport()
        .browse(&query, window_ms, |found| {
            if let MdnsBrowseMatch::Commissionable { id } = found {
                ids.push(id);
            }
        })
        .await;
    if let Err(error) = browsed {
        log::warn!("Could not browse for devices: {:?}", error.code());
    }
    ids
}

/// The best address of a device [`browse`] found.
async fn resolve(matter: &Matter<'_>, instance_id: u64) -> Option<Address> {
    let addresses = matter
        .transport()
        .resolve_commissionable_addrs(instance_id)
        .await;
    addresses.ok()?.first().copied()
}

/// Find one device matching a filter.
async fn find_commissionable(
    matter: &Matter<'_>,
    filter: &CommissionableFilter,
    timeout_ms: u32,
) -> Result<Address, ApiError> {
    // A browse reports nothing until its window ends, so each one is short.
    const WINDOW_MS: u32 = 1_000;

    let deadline = Instant::now() + Duration::from_millis(timeout_ms.into());
    let mut announced = false;
    loop {
        for instance_id in browse(matter, filter, WINDOW_MS).await {
            announced = true;
            if let Some(address) = resolve(matter, instance_id).await {
                return Ok(address);
            }
        }
        if Instant::now() >= deadline {
            break;
        }
    }
    Err(if announced {
        ApiError::commission_failed(
            CommissionFailure::Timeout,
            "A device matching the pairing code was found on the network, but not its address",
        )
    } else {
        ApiError::commission_failed(
            CommissionFailure::NotDiscovered,
            "No commissionable device matching the pairing code was found on the network",
        )
    })
}

async fn commission<C: Crypto + Clone>(
    context: &ActorContext<'_, C>,
    fabric_index: NonZeroU8,
    target: CommissionTarget,
    passcode: u32,
    node_id: u64,
) -> Result<MatterOutcome, ApiError> {
    let (address, reach_by) = match target {
        CommissionTarget::Bluetooth {
            filter,
            timeout_secs,
            reach_by,
            credentials,
        } => {
            return commission_over_ble(
                context,
                filter,
                timeout_secs,
                reach_by,
                credentials,
                passcode,
                node_id,
            )
            .await
        }
        CommissionTarget::Address { address } => (parse_address(&address)?, None),
        CommissionTarget::Discovered {
            filter,
            timeout_ms,
            reach_by,
        } => (
            find_commissionable(context.matter, &filter, timeout_ms).await?,
            reach_by,
        ),
    };

    let result = commission_at_address(
        context.matter,
        &context.crypto,
        context.issuer_private_key,
        Peer {
            address,
            passcode,
            reach_by,
        },
        node_id,
        Completion {
            // The device answered at this address over IP and still will.
            // It is already on a network; nothing to provision.
            credentials: None,
        },
    )
    .await?;

    let _ = fabric_index;
    Ok(MatterOutcome::Commissioned {
        node_id: result.node_id,
        address: format_address(&address),
        device_fabric_index: result.device_fabric_index,
    })
}

/// Commission a device found over Bluetooth.
///
/// Two futures have to run together. The commissioning flow's exchanges travel
/// over `Btp`, and `Btp` only moves bytes while the pump holds the device's
/// GATT connection open — so neither makes progress without the other. The
/// first to finish decides the outcome: the pump returning means the link
/// dropped before commissioning was done, which is a failure however it
/// happened.
///
/// Phase 2 resolves the device over mDNS rather than reusing the Bluetooth
/// address, because by then the device has joined its operational network and
/// that is where it answers.
#[cfg(all(feature = "bluetooth", target_os = "linux"))]
async fn commission_over_ble<C: Crypto + Clone>(
    context: &ActorContext<'_, C>,
    filter: CommissionableFilter,
    timeout_secs: u16,
    reach_by: Option<Instant>,
    credentials: Option<NetworkCredentials>,
    passcode: u32,
    node_id: u64,
) -> Result<MatterOutcome, ApiError> {
    use super::ble::BleAdapter;
    use rs_matter::transport::network::BtAddr;

    /// Which half of the race finished. The two futures have different output
    /// types, so they are unified here rather than reached for with a select
    /// combinator from another crate.
    enum Finished {
        Pump(Result<(), ApiError>),
        Flow(Result<super::commissioning::CommissionOutcome, ApiError>),
    }

    let adapter = BleAdapter::open(None).await?;
    let addr: BtAddr = adapter.scan(&filter, timeout_secs).await?;
    log::info!("Commissioning the device at {} over Bluetooth", addr);

    let pump = async { Finished::Pump(adapter.pump(addr, context.btp).await) };
    let flow = async {
        Finished::Flow(
            commission_at_address(
                context.matter,
                &context.crypto,
                context.issuer_private_key,
                Peer {
                    address: Address::Btp(addr),
                    passcode,
                    reach_by,
                },
                node_id,
                Completion {
                    credentials: credentials.as_ref(),
                },
            )
            .await,
        )
    };

    let result = match futures_lite::future::or(pump, flow).await {
        Finished::Flow(result) => result?,
        Finished::Pump(pump) => {
            return Err(pump.err().unwrap_or_else(|| {
                ApiError::commission_failed(
                    CommissionFailure::Other,
                    "The Bluetooth connection closed before commissioning finished",
                )
            }))
        }
    };

    // No address is reported. The Bluetooth MAC is not an operational address,
    // and the caller stores what it gets here as the node's `ip_addresses` —
    // where `get_node_ip_addresses` and `ping_node` would then use it. The
    // device's operational address is resolved inside rs-matter during
    // `complete_via_case` and not exposed, so an empty answer is
    // the honest one until an operational mDNS lookup exists.
    Ok(MatterOutcome::Commissioned {
        node_id: result.node_id,
        address: String::new(),
        device_fabric_index: result.device_fabric_index,
    })
}

/// Bluetooth compiled out: say so specifically rather than failing obscurely.
#[cfg(not(all(feature = "bluetooth", target_os = "linux")))]
async fn commission_over_ble<C: Crypto + Clone>(
    _context: &ActorContext<'_, C>,
    _filter: CommissionableFilter,
    _timeout_secs: u16,
    _reach_by: Option<Instant>,
    _credentials: Option<NetworkCredentials>,
    _passcode: u32,
    _node_id: u64,
) -> Result<MatterOutcome, ApiError> {
    Err(ApiError::commission_failed(
        CommissionFailure::Other,
        "This build has no Bluetooth support. It needs the `bluetooth` cargo \
         feature, and rs-matter only backs BLE on Linux.",
    ))
}

fn parse_address(address: &str) -> Result<Address, ApiError> {
    // Callers may give a bare IP or an ip:port pair; Matter's commissioning
    // port is the default when none is supplied.
    const DEFAULT_MATTER_PORT: u16 = 5540;
    let socket: SocketAddr = address
        .parse()
        .or_else(|_| format!("{}:{}", address, DEFAULT_MATTER_PORT).parse())
        .or_else(|_| format!("[{}]:{}", address, DEFAULT_MATTER_PORT).parse())
        .map_err(|_| ApiError::invalid_args(format!("Invalid IP address '{}'", address)))?;
    let v6 = match socket {
        SocketAddr::V6(v6) => v6,
        SocketAddr::V4(v4) => SocketAddrV6::new(v4.ip().to_ipv6_mapped(), v4.port(), 0, 0),
    };
    Ok(Address::Udp(v6.into()))
}

fn format_address(address: &Address) -> String {
    match address {
        Address::Udp(socket) => socket.ip().to_string(),
        other => format!("{:?}", other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_accept_bare_ips_and_ip_port_pairs() {
        assert!(parse_address("192.168.1.10").is_ok());
        assert!(parse_address("192.168.1.10:5540").is_ok());
        assert!(parse_address("fd00::1").is_ok());
        assert!(parse_address("[fd00::1]:5540").is_ok());
        assert!(parse_address("not-an-address").is_err());
    }

    #[test]
    fn op_timeouts_reflect_how_long_the_work_takes() {
        assert_eq!(MatterOp::FabricInfo.timeout(), DEFAULT_TIMEOUT);
        assert_eq!(
            MatterOp::Interview { node_id: 1 }.timeout(),
            INTERVIEW_TIMEOUT
        );
        assert_eq!(
            MatterOp::Commission {
                target: CommissionTarget::Address {
                    address: "fd00::1".into()
                },
                passcode: 1,
                node_id: 1,
            }
            .timeout(),
            COMMISSIONING_TIMEOUT
        );
        // A client may ask for a search of up to two days.
        let search = MatterOp::Commission {
            target: CommissionTarget::Discovered {
                filter: CommissionableFilter::default(),
                timeout_ms: 172_800_000,
                reach_by: None,
            },
            passcode: 1,
            node_id: 1,
        };
        assert_eq!(
            search.timeout(),
            Duration::from_secs(172_800) + COMMISSIONING_TIMEOUT
        );
    }

    /// The monitor looks at a node again when a request to it was not answered.
    /// An operation that is about no node says nothing of any.
    #[test]
    fn a_node_that_lets_an_operation_time_out_is_not_resolving() {
        let write = MatterOp::WriteAttribute {
            node_id: 1,
            request: WriteRequest {
                endpoint: Some(1),
                cluster: 6,
                attribute: 0,
                value: TlvNode::Struct(Vec::new()),
                data_version: None,
                timed_timeout_ms: None,
            },
        };
        let invoke = MatterOp::Invoke {
            node_id: 1,
            endpoint: 1,
            cluster: 6,
            command: 1,
            payload: TlvNode::Struct(Vec::new()),
            timed_timeout_ms: None,
            response_kind: FieldKind::Other,
        };
        for op in [write, invoke, MatterOp::Ping { node_id: 1 }] {
            assert_eq!(op.timeout_code(), ErrorCode::NodeNotResolving, "{op:?}");
        }
        let commission = MatterOp::Commission {
            target: CommissionTarget::Address { address: "".into() },
            passcode: 1,
            node_id: 1,
        };
        assert_eq!(commission.timeout_code(), ErrorCode::NodeCommissionFailed);
        let label = MatterOp::SetFabricLabel { label: "".into() };
        for op in [MatterOp::FabricInfo, label] {
            assert_eq!(op.timeout_code(), ErrorCode::SdkStackError, "{op:?}");
        }
    }

    #[test]
    fn a_stopped_controller_reports_an_sdk_error() {
        let (handle, rx) = channel();
        drop(rx);
        let error = futures_lite::future::block_on(handle.call(MatterOp::FabricInfo)).unwrap_err();
        assert_eq!(error.code.as_i64(), 7);
        assert!(error.details.contains("not running"));
    }
}
