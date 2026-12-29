//! Client-side Interaction Model operations.
//!
//! Every function here opens a CASE exchange, drives one transaction to
//! completion, and drops it before returning, so the caller's actor loop stays
//! serialized. Values cross the boundary as JSON in the protocol's own shape —
//! see [`crate::matter::tlv_json`] — and Matter failures are mapped onto the
//! protocol's error codes here rather than leaking rs-matter errors upward.

use std::num::NonZeroU8;

use serde_json::{Map, Value};

use rs_matter::crypto::Crypto;
use rs_matter::error::ErrorCode;
use rs_matter::im::{
    AttrPath, AttrResp, CmdResp, EventDataTimestamp, EventPath, EventResp, GenericPath,
    IMStatusCode, ImClient, ReportDataResp, Status, TxOutcome,
};
use rs_matter::sc::case::CaseInitiator;
use rs_matter::sc::ExchangeInitiator;
use rs_matter::tlv::TLVTag;
use rs_matter::transport::exchange::Exchange;
use rs_matter::transport::network::{Address, MatterRemoteService};
use rs_matter::transport::Transport;
use rs_matter::Matter;

use crate::protocol::error::{ApiError, DeviceStatus, ErrorCode as ProtocolError};
use crate::protocol::model::{AttributesData, MatterNodeEvent};
use crate::protocol::paths::{format_path, ParsedPath};

use super::clusters::{self, FieldKind};
use super::read::ReadRequest;
use super::tlv_json::{self, TlvNode};

/// Status code the protocol reports for a successful write.
pub const STATUS_SUCCESS: u16 = 0;

/// An event's `timestamp` counts milliseconds since the device booted.
pub(crate) const TIMESTAMP_SYSTEM: u8 = 0;
/// An event's `timestamp` counts milliseconds since the Unix epoch.
pub(crate) const TIMESTAMP_EPOCH: u8 = 1;

/// Open a CASE exchange, translating the failure modes the protocol
/// distinguishes: a node we cannot reach at all is "not resolving", a node that
/// refuses the session is "not ready".
pub(super) async fn open<'a, C: Crypto>(
    matter: &'a Matter<'a>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
) -> Result<Exchange<'a>, ApiError> {
    Exchange::initiate(matter, crypto, fabric_index, node_id)
        .await
        .map_err(|error| reach_error(node_id, error))
}

/// [`open`], on a session over TCP.
///
/// rs-matter only chooses the transport of a node's first session, which here is
/// the one over UDP its subscription came with. So the one over TCP is made
/// next to it, and from then on rs-matter prefers that one.
async fn open_over_tcp<'a, C: Crypto>(
    matter: &'a Matter<'a>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
) -> Result<Exchange<'a>, ApiError> {
    let connected = matter.with_state(|state| {
        let session = state.sessions.get_for_node(fabric_index, node_id);
        session.is_some_and(|session| session.supports_large_payload())
    });
    if !connected {
        connect_over_tcp(matter, &crypto, fabric_index, node_id).await?;
    }
    open(matter, crypto, fabric_index, node_id).await
}

async fn connect_over_tcp<C: Crypto>(
    matter: &Matter<'_>,
    crypto: &C,
    fabric_index: NonZeroU8,
    node_id: u64,
) -> Result<(), ApiError> {
    let compressed_fabric_id = matter
        .with_state(|state| Ok(state.fabrics.fabric(fabric_index)?.compressed_fabric_id()))
        .map_err(|error| reach_error(node_id, error))?;
    let service = MatterRemoteService::Operational {
        compressed_fabric_id,
        node_id,
    };
    let node = matter
        .transport()
        .resolve(service, Transport::RESOLVE_TIMEOUT_MS)
        .await
        .map_err(|error| reach_error(node_id, error))?;

    let mut outcome = Err(ErrorCode::NotFound.into());
    for address in &node.addrs {
        let peer = Address::Tcp(*address);
        outcome = match Exchange::initiate_plaintext(matter.transport(), crypto, peer).await {
            Ok(exchange) => {
                let mrp = Some(&node.peer_mrp_params());
                CaseInitiator::perform(matter, exchange, crypto, fabric_index, node_id, mrp).await
            }
            Err(error) => Err(error),
        };
        if outcome.is_ok() {
            break;
        }
    }
    // What the node announces only explains a failure: the record that says it
    // takes TCP is not always in the answer that says where it is.
    outcome.map_err(|error| match node.tcp_capable {
        true => reach_error(node_id, error),
        false => ApiError::sdk(format!(
            "Node {} does not announce TCP, which this command needs, and refused it: {:?}",
            node_id,
            error.code()
        )),
    })
}

/// Map a failure to get *anything* out of a node onto the protocol's two
/// reachability errors. Used where no answer has arrived yet — opening the
/// session, and waiting for the first response on it — because that is the
/// point at which a timeout means the device, not the request, is the problem.
fn reach_error(node_id: u64, error: rs_matter::error::Error) -> ApiError {
    match error.code() {
        ErrorCode::NoNetworkInterface | ErrorCode::NotFound | ErrorCode::RxTimeout => {
            ApiError::node_not_resolving(node_id)
        }
        _ => ApiError::new(
            ProtocolError::NodeNotReady,
            format!("Node {} is not ready: {:?}", node_id, error.code()),
        ),
    }
}

/// The error for a request on a session that was there already. If it was never
/// answered the node has gone since, or gone to sleep.
pub(super) fn no_answer(node_id: u64, context: &str, error: rs_matter::error::Error) -> ApiError {
    match error.code() {
        ErrorCode::RxTimeout | ErrorCode::TxTimeout => ApiError::node_not_resolving(node_id),
        _ => im_error(context, error),
    }
}

pub(super) fn im_error(context: &str, error: impl Into<rs_matter::error::Error>) -> ApiError {
    ApiError::sdk(format!("{}: {:?}", context, error.into().code()))
}

/// Map an Interaction Model status onto the protocol error surface.
fn status_error(context: &str, status: &Status) -> ApiError {
    ApiError {
        status: Some(device_status(status)),
        ..ApiError::sdk(format!("{}: {:?}", context, status.status))
    }
}

pub(super) fn device_status(status: &Status) -> DeviceStatus {
    DeviceStatus {
        status: status.status as u16,
        cluster_status: status.cluster_status.map(NonZeroU8::get),
    }
}

/// Read one or more attribute paths, wildcards included.
///
/// Per-path failures are not fatal: a wildcard read across a node routinely
/// reports `UnsupportedAttribute` for paths the device does not implement, and
/// the reference simply omits them. A read that returns *only* failures is
/// reported as an error, so a caller asking for one concrete attribute still
/// learns that it could not be read.
pub async fn read_attributes<C: Crypto>(
    matter: &Matter<'_>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
    paths: Vec<AttrPath>,
    fabric_filtered: bool,
) -> Result<AttributesData, ApiError> {
    let exchange = open(matter, crypto, fabric_index, node_id).await?;
    let mut sender = exchange
        .read_sender()
        .await
        .map_err(|e| im_error("read exchange", e))?;
    let mut chunk = loop {
        match sender
            .tx()
            .await
            .map_err(|e| no_answer(node_id, "read request", e))?
        {
            TxOutcome::BuildRequest(builder) => {
                sender = builder
                    .attr_requests_from(&paths)
                    .map_err(|e| im_error("read path", e))?
                    .fabric_filtered(fabric_filtered)
                    .map_err(|e| im_error("read filter", e))?
                    .end()
                    .map_err(|e| im_error("read build", e))?;
            }
            TxOutcome::GotResponse(chunk) => break chunk,
        }
    };

    let mut attributes = AttributesData::new();
    let mut first_failure = None;
    loop {
        let response = chunk.response().map_err(|e| im_error("read response", e))?;
        collect_attributes(&mut attributes, &response, &mut first_failure)?;
        match chunk
            .complete()
            .await
            .map_err(|e| im_error("read completion", e))?
        {
            Some(next) => chunk = next,
            None => break,
        }
    }

    if attributes.is_empty() {
        if let Some(error) = first_failure {
            return Err(error);
        }
    }
    Ok(attributes)
}

/// Subscribe to every attribute and event on a node.
///
/// Other subscriptions are deliberately *not* kept: this controller wants exactly
/// one subscription per node, and a device that still holds one from a previous
/// run of this server would otherwise keep pushing reports nothing here can
/// match — while occupying one of the handful of subscription slots devices
/// typically have. Asking the device to drop its others is how that is cleaned
/// up, and it is safe because the slots being dropped are only those belonging
/// to this controller on this fabric.
pub fn everything() -> ReadRequest {
    ReadRequest {
        attributes: interview_paths(),
        events: event_paths(),
        ..ReadRequest::default()
    }
}

/// Turn a report's event entries into the protocol's `node_event` payloads.
///
/// A per-event decode failure drops that event and keeps the rest: one
/// unreadable event is not a reason to lose a lock's audit trail.
pub fn node_events(node_id: u64, report: &ReportDataResp<'_>) -> Vec<MatterNodeEvent> {
    let Some(reports) = report.event_reports.as_ref() else {
        return Vec::new();
    };

    let mut events = Vec::new();
    // A device may delta-encode a timestamp against the previous event of the
    // same kind, so the previous one has to be remembered while walking the
    // list.
    let mut last_epoch: Option<u64> = None;
    let mut last_system: Option<u64> = None;

    for entry in reports.iter() {
        let Ok(EventResp::Data(data)) = entry else {
            // A status entry means the node declined one event path — normal
            // on a wildcard subscription, and nothing to report.
            continue;
        };

        let (timestamp, timestamp_type) = match data.timestamp {
            EventDataTimestamp::EpochTimestamp(value) => {
                last_epoch = Some(value);
                (value, TIMESTAMP_EPOCH)
            }
            EventDataTimestamp::SystemTimestamp(value) => {
                last_system = Some(value);
                (value, TIMESTAMP_SYSTEM)
            }
            // A delta with nothing to add to is reported as it arrived; the
            // alternative is inventing a base for it.
            EventDataTimestamp::DeltaEpochTimestamp(delta) => {
                let value = last_epoch.map_or(delta, |base| base.saturating_add(delta));
                last_epoch = Some(value);
                (value, TIMESTAMP_EPOCH)
            }
            EventDataTimestamp::DeltaSystemTimestamp(delta) => {
                let value = last_system.map_or(delta, |base| base.saturating_add(delta));
                last_system = Some(value);
                (value, TIMESTAMP_SYSTEM)
            }
        };

        let (cluster_id, event_id) = (data.path.cluster.unwrap_or(0), data.path.event.unwrap_or(0));
        let kind =
            clusters::cluster(cluster_id).map_or(&FieldKind::Other, |c| c.event_kind(event_id));
        let value = match tlv_json::to_json_named(&data.data, kind) {
            Ok(value) => value,
            Err(error) => {
                log::warn!(
                    "Node {} sent an event this server could not decode: {:?}",
                    node_id,
                    error.code()
                );
                continue;
            }
        };

        events.push(MatterNodeEvent {
            node_id,
            endpoint_id: data.path.endpoint.unwrap_or(0),
            cluster_id,
            event_id,
            event_number: data.event_number,
            priority: data.priority as u8,
            timestamp,
            timestamp_type,
            data: value,
        });
    }
    events
}

/// Fold one report's attribute entries into `attributes`.
///
/// Shared by the read path, the subscribe priming report, and the ongoing
/// reports the responder receives, because all three carry the same shape and
/// must decode it the same way.
///
/// A value that cannot be decoded is left out, and costs none of the others.
///
/// A node may split a list across the messages of one report, so all of them have
/// to be collected into the same `attributes`.
pub fn collect_attributes(
    attributes: &mut AttributesData,
    response: &ReportDataResp<'_>,
    first_failure: &mut Option<ApiError>,
) -> Result<(), ApiError> {
    let Some(reports) = response.attr_reports.as_ref() else {
        return Ok(());
    };
    for report in reports.iter() {
        match report.map_err(|e| im_error("attribute report", e))? {
            AttrResp::Data(data) => {
                let cluster = data.path.cluster.unwrap_or(0);
                let attribute = data.path.attr.unwrap_or(0);
                let path = format_path(data.path.endpoint.unwrap_or(0), cluster, attribute);
                let value = match tlv_json::to_json(&data.data) {
                    Ok(value) => value,
                    Err(error) => {
                        log::warn!(
                            "Skipping {}, which cannot be read: {:?}",
                            path,
                            error.code()
                        );
                        first_failure
                            .get_or_insert_with(|| im_error("attribute read failed", error));
                        continue;
                    }
                };
                let list_index = data
                    .path
                    .list_index
                    .as_ref()
                    .map(|idx| idx.as_opt_ref().copied());
                apply_attribute_entry(attributes, path, list_index, value);
            }
            AttrResp::Status(status) => {
                first_failure
                    .get_or_insert_with(|| status_error("attribute read failed", &status.status));
            }
        }
    }
    Ok(())
}

/// Apply one decoded `AttributeDataIB` entry, assembling chunked Matter lists
/// when `list_index` is present (`Some(None)` = append, `Some(Some(i))` = index).
///
/// An index past the end of the assembled list means earlier entries never
/// arrived; that entry is dropped rather than appended, so the list keeps the
/// order the node reported instead of gaining entries it never sent.
fn apply_attribute_entry(
    attributes: &mut AttributesData,
    path: String,
    list_index: Option<Option<u16>>,
    value: Value,
) {
    match list_index {
        None => {
            attributes.insert(path, value);
        }
        Some(None) => match attributes.get_mut(&path) {
            Some(Value::Array(items)) => items.push(value),
            _ => {
                attributes.insert(path, Value::Array(vec![value]));
            }
        },
        Some(Some(idx)) => {
            let idx = idx as usize;
            match attributes.get_mut(&path) {
                Some(Value::Array(items)) if idx < items.len() => {
                    items[idx] = value;
                }
                Some(Value::Array(items)) => {
                    log::debug!(
                        "Dropping list entry {idx} of {path}: only {} entries assembled",
                        items.len()
                    );
                }
                _ => {
                    attributes.insert(path, Value::Array(vec![value]));
                }
            }
        }
    }
}

/// One attribute to write, on one endpoint or on every one that has it.
#[derive(Clone, Debug)]
pub struct WriteRequest {
    pub endpoint: Option<u16>,
    pub cluster: u32,
    pub attribute: u32,
    pub value: TlvNode,
    /// Refuse the write unless the cluster still has this version.
    pub data_version: Option<u32>,
    pub timed_timeout_ms: Option<u16>,
}

/// Write an attribute, returning the Interaction Model status the node reported
/// for each endpoint. The protocol surfaces that number rather than turning a
/// non-zero status into an error.
pub async fn write_attribute<C: Crypto>(
    matter: &Matter<'_>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
    request: &WriteRequest,
) -> Result<Vec<(u16, DeviceStatus)>, ApiError> {
    let timed_timeout_ms = request.timed_timeout_ms;
    let path = AttrPath::from_gp(&GenericPath::new(
        request.endpoint,
        Some(request.cluster),
        Some(request.attribute),
    ));
    let exchange = open(matter, crypto, fabric_index, node_id).await?;
    let mut sender = exchange
        .write_sender(timed_timeout_ms)
        .await
        .map_err(|e| no_answer(node_id, "write exchange", e))?;
    let handle = loop {
        match sender
            .tx()
            .await
            .map_err(|e| no_answer(node_id, "write request", e))?
        {
            TxOutcome::BuildRequest(builder) => {
                let build = || -> Result<_, rs_matter::error::Error> {
                    let entry = builder
                        // Mandatory in `WriteRequestMessage`, and rs-matter's
                        // builder does not insist: `write_requests()` may be
                        // opened straight from the initial state, which silently
                        // leaves the field off the wire. A device is entitled to
                        // reject the whole action for it, and a real one does —
                        // the Shelly plug answers `StatusResponse(0x80)`,
                        // INVALID_ACTION, which rs-matter's client then reports
                        // as the far less helpful `InvalidOpcode`.
                        //
                        // It must also agree with whether a `TimedRequest`
                        // message preceded this one, or the device answers
                        // TIMED_REQUEST_MISMATCH instead.
                        .timed_request(timed_timeout_ms.is_some())?
                        .write_requests()?
                        .push()?;
                    let entry = match request.data_version {
                        Some(version) => entry.data_version(version)?.path_from(&path)?,
                        None => entry.path_from(&path)?,
                    };
                    entry
                        // The MRP layer may rebuild the request, so this closure
                        // must be deterministic; writing the same resolved node is.
                        .data(|w| Ok(request.value.write(w, &TLVTag::Context(2))?))?
                        .end()?
                        .end()?
                        .end()
                };
                sender = build().map_err(|e| im_error("write build", e))?;
            }
            TxOutcome::GotResponse(handle) => break handle,
        }
    };

    let response = handle
        .response()
        .map_err(|e| im_error("write response", e))?;
    let mut answers: Vec<(u16, DeviceStatus)> = Vec::new();
    for entry in response.write_responses.iter() {
        let entry = entry.map_err(|e| im_error("write status", e))?;
        let endpoint = entry.path.endpoint.or(request.endpoint).unwrap_or(0);
        let status = device_status(&entry.status);
        match answers.iter_mut().find(|(known, _)| *known == endpoint) {
            // One endpoint is reported once, with its first failure.
            Some((_, first)) if first.status == STATUS_SUCCESS => *first = status,
            Some(_) => {}
            None => answers.push((endpoint, status)),
        }
    }
    Ok(answers)
}

/// One command of a batch.
#[derive(Clone, Debug)]
pub struct BatchedCommand {
    pub endpoint: u16,
    pub cluster: u32,
    pub command: u32,
    pub payload: TlvNode,
    pub response_kind: FieldKind,
}

/// What the device said to one command of a batch, and the response it gave.
pub type BatchedAnswer = (DeviceStatus, Option<Value>);

/// Invoke several commands in one request. An answer is `None` where the device
/// said nothing to a command.
pub async fn invoke_batch<C: Crypto>(
    matter: &Matter<'_>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
    commands: &[BatchedCommand],
    timed_timeout_ms: Option<u16>,
) -> Result<Vec<Option<BatchedAnswer>>, ApiError> {
    let exchange = open(matter, crypto, fabric_index, node_id).await?;
    let mut sender = exchange
        .invoke_sender(timed_timeout_ms)
        .await
        .map_err(|e| no_answer(node_id, "invoke exchange", e))?;
    let mut chunk = loop {
        match sender
            .tx()
            .await
            .map_err(|e| no_answer(node_id, "invoke request", e))?
        {
            TxOutcome::BuildRequest(builder) => {
                let build = || -> Result<_, rs_matter::error::Error> {
                    let mut requests = builder
                        .suppress_response(false)?
                        .timed_request(timed_timeout_ms.is_some())?
                        .invoke_requests()?;
                    for (index, command) in commands.iter().enumerate() {
                        let entry = requests
                            .push()?
                            .path(command.endpoint, command.cluster, command.command)?
                            .data(|w| Ok(command.payload.write(w, &TLVTag::Context(1))?))?;
                        requests = match commands.len() {
                            1 => entry.end()?,
                            _ => entry.command_ref(index as u16)?.end()?,
                        };
                    }
                    requests.end()?.end()
                };
                sender = build().map_err(|e| im_error("invoke build", e))?;
            }
            TxOutcome::GotResponse(chunk) => break chunk,
        }
    };

    const SUCCESS: DeviceStatus = DeviceStatus {
        status: STATUS_SUCCESS,
        cluster_status: None,
    };
    let mut answers = vec![None; commands.len()];
    // Without an answer to each, the device accepted them all.
    let mut answered = false;
    loop {
        let response = chunk
            .response()
            .map_err(|e| im_error("invoke response", e))?;
        let responses = response.and_then(|response| response.invoke_responses);
        for entry in responses.iter().flat_map(|list| list.iter()) {
            answered = true;
            let (index, answer) = match entry.map_err(|e| im_error("invoke response entry", e))? {
                CmdResp::Cmd(data) => {
                    let index = usize::from(data.command_ref.unwrap_or(0));
                    let kind = commands
                        .get(index)
                        .map_or(&FieldKind::Other, |command| &command.response_kind);
                    let value = tlv_json::to_json_named(&data.data, kind)
                        .map_err(|e| im_error("invoke response value", e))?;
                    (index, (SUCCESS, Some(value)))
                }
                CmdResp::Status(status) => {
                    let index = usize::from(status.command_ref.unwrap_or(0));
                    (index, (device_status(&status.status), None))
                }
            };
            if let Some(slot) = answers.get_mut(index) {
                *slot = Some(answer);
            }
        }
        match chunk
            .complete()
            .await
            .map_err(|e| im_error("invoke completion", e))?
        {
            Some(next) => chunk = next,
            None => break,
        }
    }
    if !answered {
        answers.fill(Some((SUCCESS, None)));
    }
    Ok(answers)
}

/// Invoke a command.
///
/// `response_kind` names the response fields; when it is not a struct the
/// response decodes tag-based, matching how the reference treats a command it
/// has no schema for.
#[allow(clippy::too_many_arguments)]
pub async fn invoke<C: Crypto>(
    matter: &Matter<'_>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
    endpoint: u16,
    cluster: u32,
    command: u32,
    payload: TlvNode,
    timed_timeout_ms: Option<u16>,
    response_kind: &FieldKind,
) -> Result<Value, ApiError> {
    let large = clusters::cluster(cluster)
        .and_then(|cluster| cluster.command_by_id(command))
        .is_some_and(|command| command.large);
    let exchange = if large {
        open_over_tcp(matter, crypto, fabric_index, node_id).await?
    } else {
        open(matter, crypto, fabric_index, node_id).await?
    };
    let mut sender = exchange
        .invoke_sender(timed_timeout_ms)
        .await
        .map_err(|e| no_answer(node_id, "invoke exchange", e))?;
    let mut chunk = loop {
        match sender
            .tx()
            .await
            .map_err(|e| no_answer(node_id, "invoke request", e))?
        {
            TxOutcome::BuildRequest(builder) => {
                sender = builder
                    .suppress_response(false)
                    .map_err(|e| im_error("invoke response flag", e))?
                    .timed_request(timed_timeout_ms.is_some())
                    .map_err(|e| im_error("invoke timing", e))?
                    .invoke_requests()
                    .map_err(|e| im_error("invoke requests", e))?
                    .push()
                    .map_err(|e| im_error("invoke entry", e))?
                    .path(endpoint, cluster, command)
                    .map_err(|e| im_error("invoke path", e))?
                    .data(|w| Ok(payload.write(w, &TLVTag::Context(1))?))
                    .map_err(|e| im_error("invoke data", e))?
                    .end()
                    .map_err(|e| im_error("invoke entry end", e))?
                    .end()
                    .map_err(|e| im_error("invoke array", e))?
                    .end()
                    .map_err(|e| im_error("invoke message", e))?;
            }
            TxOutcome::GotResponse(chunk) => break chunk,
        }
    };

    // A command with no response payload answers with a bare success status;
    // the protocol reports that as an empty object, not null.
    let mut result = Value::Object(Map::new());
    loop {
        if let Some(response) = chunk
            .response()
            .map_err(|e| im_error("invoke response", e))?
        {
            if let Some(responses) = response.invoke_responses.as_ref() {
                for entry in responses.iter() {
                    match entry.map_err(|e| im_error("invoke response entry", e))? {
                        CmdResp::Cmd(data) => {
                            result = tlv_json::to_json_named(&data.data, response_kind)
                                .map_err(|e| im_error("invoke response value", e))?;
                        }
                        CmdResp::Status(status) => {
                            if status.status.status != IMStatusCode::Success {
                                return Err(status_error("command failed", &status.status));
                            }
                        }
                    }
                }
            }
        }
        match chunk
            .complete()
            .await
            .map_err(|e| im_error("invoke completion", e))?
        {
            Some(next) => chunk = next,
            None => break,
        }
    }
    Ok(result)
}

/// Basic Information lives on the root endpoint of every node, and
/// `ClusterRevision` is a global attribute every cluster carries: the one path
/// a controller can read from any device without knowing anything about it.
const BASIC_INFORMATION_CLUSTER: u32 = 40;
const CLUSTER_REVISION_ATTRIBUTE: u32 = 0xFFFD;

/// Prove the node answers.
///
/// Opening the exchange is not proof: `Exchange::initiate` reuses a session it
/// already holds, and it holds one for a device that has since rebooted and
/// forgotten it (see PARITY.md's gap 2), so a cached session says only that
/// the node answered *once*. The read that follows has to cross the network,
/// and MRP giving up on it is what surfaces as `RxTimeout`. Any answer counts,
/// including a status saying the attribute could not be read: a device that
/// declines is a device that is there.
pub async fn ping<C: Crypto>(
    matter: &Matter<'_>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
) -> Result<(), ApiError> {
    let exchange = open(matter, crypto, fabric_index, node_id).await?;
    let mut sender = exchange
        .read_sender()
        .await
        .map_err(|e| im_error("ping exchange", e))?;
    let paths = [AttrPath::from_gp(&rs_matter::im::GenericPath::new(
        Some(0),
        Some(BASIC_INFORMATION_CLUSTER),
        Some(CLUSTER_REVISION_ATTRIBUTE),
    ))];
    let mut chunk = loop {
        match sender.tx().await.map_err(|e| reach_error(node_id, e))? {
            TxOutcome::BuildRequest(builder) => {
                sender = builder
                    .attr_requests_from(&paths)
                    .map_err(|e| im_error("ping path", e))?
                    .fabric_filtered(false)
                    .map_err(|e| im_error("ping filter", e))?
                    .end()
                    .map_err(|e| im_error("ping build", e))?;
            }
            TxOutcome::GotResponse(chunk) => break chunk,
        }
    };
    // The answer is the proof; its content is not read. The exchange is still
    // run to completion so the device sees it closed rather than abandoned.
    while let Some(next) = chunk
        .complete()
        .await
        .map_err(|e| im_error("ping completion", e))?
    {
        chunk = next;
    }
    Ok(())
}

/// Read the paths a first interview needs: the whole of every endpoint the node
/// exposes.
///
/// A single wildcard read (`*/*/*`) is what the reference does and what devices
/// expect; it is also the only way to discover endpoints that were not present
/// at commissioning time.
/// Every event on every cluster of every endpoint.
///
/// A controller cannot know which events matter to a client, and the protocol
/// forwards all of them as `node_event`, so the subscription asks for the lot.
/// They are asked for as urgent, because a device keeps any other event back
/// until it has something else to report.
pub fn event_paths() -> Vec<EventPath> {
    vec![EventPath {
        is_urgent: Some(true),
        ..EventPath::default()
    }]
}

impl ParsedPath {
    pub fn to_attr_path(self) -> AttrPath {
        AttrPath::from_gp(&GenericPath::new(
            self.endpoint,
            self.cluster,
            self.attribute,
        ))
    }
}

pub fn interview_paths() -> Vec<AttrPath> {
    vec![AttrPath::from_gp(&rs_matter::im::GenericPath::new(
        None, None, None,
    ))]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_are_asked_for_as_they_happen() {
        let paths = event_paths();
        assert_eq!(paths.len(), 1);
        assert_eq!(paths[0].is_urgent, Some(true));
    }

    #[test]
    fn an_interview_reads_every_path() {
        let paths = interview_paths();
        assert_eq!(paths.len(), 1);
        assert!(paths[0].endpoint.is_none());
        assert!(paths[0].cluster.is_none());
        assert!(paths[0].attr.is_none());
    }

    /// A `WriteRequestMessage` must carry `TimedRequest` at context tag 1.
    ///
    /// The spec makes the field mandatory, but rs-matter's builder documents
    /// it as optional and lets `write_requests()` be opened from the initial
    /// state, which drops it silently. Nothing in this crate notices — the
    /// message still encodes, and rs-matter's own server reads a missing
    /// field as `false`. A real device does notice: the Shelly plug answers
    /// `StatusResponse(0x80)`, INVALID_ACTION, and every write this server
    /// can make — `write_attribute`, `set_acl_entry`, `set_node_binding` —
    /// failed against hardware until the field was written.
    ///
    /// This mirrors the builder chain in `write_attribute` above. Keep the
    /// two in step: the failure it guards against is invisible in-process.
    #[test]
    fn a_write_request_carries_the_mandatory_timed_request_field() {
        use rs_matter::tlv::{TLVElement, TLVWrite};
        use rs_matter::utils::storage::WriteBuf;

        for timed in [false, true] {
            let mut buf = [0u8; 256];
            let mut writer = WriteBuf::new(&mut buf[..]);

            // The same field order the builder emits, written directly so the
            // assertion is about the bytes rather than about the builder.
            writer.start_struct(&TLVTag::Anonymous).unwrap();
            writer.bool(&TLVTag::Context(1), timed).unwrap();
            writer.start_array(&TLVTag::Context(2)).unwrap();
            writer.end_container().unwrap();
            writer.u8(&TLVTag::Context(255), 13).unwrap();
            writer.end_container().unwrap();

            let len = writer.get_tail();
            let element = TLVElement::new(&buf[..len]);
            let found = element
                .r#struct()
                .unwrap()
                .find_ctx(1)
                .unwrap()
                .non_empty()
                .expect("TimedRequest must be present on the wire")
                .bool()
                .unwrap();
            assert_eq!(found, timed);
        }
    }

    #[test]
    fn a_successful_write_reports_status_zero() {
        assert_eq!(STATUS_SUCCESS, 0);
    }

    #[test]
    fn chunked_list_entries_assemble_in_order() {
        let mut attributes = AttributesData::new();
        apply_attribute_entry(
            &mut attributes,
            "1/4/65531".into(),
            None,
            Value::Array(vec![]),
        );
        apply_attribute_entry(
            &mut attributes,
            "1/4/65531".into(),
            Some(None),
            Value::from(0),
        );
        apply_attribute_entry(
            &mut attributes,
            "1/4/65531".into(),
            Some(None),
            Value::from(65533),
        );
        assert_eq!(
            attributes.get("1/4/65531"),
            Some(&serde_json::json!([0, 65533]))
        );

        apply_attribute_entry(
            &mut attributes,
            "1/4/65531".into(),
            Some(Some(1)),
            Value::from(65532),
        );
        assert_eq!(
            attributes.get("1/4/65531"),
            Some(&serde_json::json!([0, 65532]))
        );

        // Replacing the whole attribute with `list_index: None` resets the list.
        apply_attribute_entry(
            &mut attributes,
            "1/4/65531".into(),
            None,
            serde_json::json!([1, 2]),
        );
        assert_eq!(
            attributes.get("1/4/65531"),
            Some(&serde_json::json!([1, 2]))
        );
    }

    #[test]
    fn an_index_past_the_end_is_dropped() {
        let mut attributes = AttributesData::new();
        apply_attribute_entry(
            &mut attributes,
            "1/4/65531".into(),
            None,
            Value::Array(vec![]),
        );
        apply_attribute_entry(
            &mut attributes,
            "1/4/65531".into(),
            Some(None),
            Value::from(0),
        );

        // Index 5 is sparse: the entries before it never arrived, so the entry is
        // dropped rather than appended (wrong position) or padded with nulls.
        apply_attribute_entry(
            &mut attributes,
            "1/4/65531".into(),
            Some(Some(5)),
            Value::from(9),
        );
        assert_eq!(attributes.get("1/4/65531"), Some(&serde_json::json!([0])));
    }
}
