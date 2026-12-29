//! Writes to the attributes that a device takes in an atomic write only (Matter
//! Core § 7.15): begin, write, and commit or roll back.

use std::time::{Duration, Instant};

use serde_json::Value;

use crate::matter::clusters::{self, FieldKind};
use crate::matter::interaction::WriteRequest;
use crate::matter::tlv_json::{self, TlvNode};
use crate::protocol::error::{ApiError, ApiResult, DeviceStatus, ErrorCode};
use crate::protocol::message::Args;
use crate::protocol::model::TEST_NODE_START;
use crate::protocol::paths::parse_write_path;
use crate::state::atomic_writes::AtomicWrite;

use super::interaction::{timed_timeout, write_results, BUSY};
use super::{require_node, CallContext};

const THERMOSTAT: u32 = 513;
const ATOMIC_REQUEST: u32 = 0xFE;

const SUCCESS: u16 = 0;
const DATA_VERSION_MISMATCH: u16 = 0x92;
const INVALID_IN_STATE: u16 = 0xCB;

/// How long a device keeps a write that is not committed, when the client does
/// not say.
const DEFAULT_ATOMIC_TIMEOUT_MS: u64 = 30_000;

#[derive(Clone, Copy)]
enum RequestType {
    Begin = 0,
    Commit = 1,
    Rollback = 2,
}

/// Whether an attribute has the Atomic quality. Only the Thermostat has any:
/// Presets and Schedules.
pub fn is_atomic(cluster: u32, attribute: u32) -> bool {
    cluster == THERMOSTAT && matches!(attribute, 80 | 81)
}

pub async fn write_atomic_attribute(args: &Args, context: CallContext<'_>) -> ApiResult {
    let node_id = require_node(args, context)?;
    let (Some(endpoint), cluster, attribute) = parse_write_path(args)? else {
        return Err(ApiError::invalid_args(
            "An atomic write covers one attribute on one endpoint",
        ));
    };
    if !is_atomic(cluster, attribute) {
        return Err(ApiError::invalid_args(format!(
            "Attribute {attribute} of cluster {cluster} needs no atomic write; use write_attribute"
        )));
    }
    let value = args
        .value("value")
        .ok_or_else(|| ApiError::invalid_args("Missing value"))?;
    let ignore_mismatch = args.bool_or("ignore_data_version_mismatch", false)?;
    let data_version = match (
        args.u32("data_version")?,
        args.bool_or("skip_data_version_check", false)?,
    ) {
        (Some(_), true) => {
            return Err(ApiError::invalid_args(
                "Give either data_version or skip_data_version_check, not both",
            ))
        }
        (None, false) => {
            return Err(ApiError::invalid_args(
                "Give data_version, as `read` reports it, or skip_data_version_check",
            ))
        }
        (version, _) => version,
    };
    let timeout_ms = match args.u64("atomic_timeout_ms")? {
        None => DEFAULT_ATOMIC_TIMEOUT_MS,
        Some(timeout @ 1..=0xFFFF) => timeout,
        Some(_) => {
            return Err(ApiError::invalid_args(
                "atomic_timeout_ms must be from 1 to 65535",
            ))
        }
    };
    let must_be_timed =
        clusters::cluster(cluster).is_some_and(|cluster| cluster.writes_timed(attribute));
    let timed_timeout_ms = timed_timeout(args, must_be_timed)?;
    // Matter Core § 8.7.2.3: a timed write has no versions.
    if timed_timeout_ms.is_some() && data_version.is_some() {
        return Err(ApiError::invalid_args(
            "A timed write takes no data_version; it needs skip_data_version_check",
        ));
    }
    let write = WriteRequest {
        endpoint: Some(endpoint),
        cluster,
        attribute,
        value: tlv_json::attribute_value_from_json(cluster, attribute, &value)?,
        data_version,
        timed_timeout_ms,
    };
    let answer = |status| write_results(&[(endpoint, status)], cluster, attribute);
    if node_id >= TEST_NODE_START {
        return Ok(answer(plain(SUCCESS)));
    }
    let Some(lock) = context
        .server
        .atomic_writes
        .begin(node_id, endpoint, cluster)
    else {
        return Ok(answer(plain(BUSY)));
    };
    let handshake = Handshake {
        context,
        node_id,
        write,
        ignore_mismatch,
        lock,
    };
    handshake.run(timeout_ms).await.map(answer)
}

fn plain(status: u16) -> DeviceStatus {
    DeviceStatus {
        status,
        cluster_status: None,
    }
}

struct Handshake<'a> {
    context: CallContext<'a>,
    node_id: u64,
    write: WriteRequest,
    ignore_mismatch: bool,
    lock: AtomicWrite,
}

/// The device's `AtomicResponse`.
struct Answer {
    /// The first failure it names, or that of the whole.
    status: DeviceStatus,
    attributes: Vec<u64>,
    timeout_ms: Option<u64>,
}

impl Handshake<'_> {
    async fn run(mut self, timeout_ms: u64) -> Result<DeviceStatus, ApiError> {
        let after = |timeout_ms| Instant::now() + Duration::from_millis(timeout_ms);
        let attribute = u64::from(self.write.attribute);
        let begun = match self
            .request(RequestType::Begin, &[attribute], Some(timeout_ms))
            .await
        {
            Ok(begun) => begun,
            Err(error) => {
                // It may have begun. It is not rolled back: that could end a write
                // which another client began with `device_command`.
                if error.code != ErrorCode::NodeNotReady {
                    self.lock.hold_until(after(timeout_ms));
                }
                return Err(error);
            }
        };
        if !begun.status.is_success() {
            return Ok(begun.status);
        }
        let open_until = after(begun.timeout_ms.unwrap_or(timeout_ms));
        let attributes = if begun.attributes.is_empty() {
            vec![attribute]
        } else {
            begun.attributes
        };

        match self.write_value().await {
            Ok(status) if status.is_success() => {}
            failed => {
                self.roll_back(&attributes, open_until).await;
                return failed;
            }
        }

        let committed = self.request(RequestType::Commit, &attributes, None).await;
        match committed {
            Ok(answer) => Ok(answer.status),
            Err(error) => {
                self.lock.hold_until(open_until);
                Err(error)
            }
        }
    }

    async fn write_value(&mut self) -> Result<DeviceStatus, ApiError> {
        let matter = &self.context.server.matter;
        let status = |answers: Vec<(u16, DeviceStatus)>| {
            answers.first().map_or(plain(SUCCESS), |answer| answer.1)
        };
        let written = status(
            matter
                .write_attribute(self.node_id, self.write.clone())
                .await?,
        );
        if written.status != DATA_VERSION_MISMATCH || !self.ignore_mismatch {
            return Ok(written);
        }
        self.write.data_version = None;
        Ok(status(
            matter
                .write_attribute(self.node_id, self.write.clone())
                .await?,
        ))
    }

    async fn roll_back(&self, attributes: &[u64], open_until: Instant) {
        match self.request(RequestType::Rollback, attributes, None).await {
            // Invalid in state: there is none to roll back.
            Ok(answer) if matches!(answer.status.status, SUCCESS | INVALID_IN_STATE) => {}
            _ => self.lock.hold_until(open_until),
        }
    }

    /// Send an `AtomicRequest`. A refusal by the device is an answer, and not an
    /// error.
    async fn request(
        &self,
        request: RequestType,
        attributes: &[u64],
        timeout_ms: Option<u64>,
    ) -> Result<Answer, ApiError> {
        let attributes = attributes.iter().map(|id| TlvNode::U64(*id)).collect();
        let mut fields = vec![
            (0, TlvNode::U64(request as u64)),
            (1, TlvNode::Array(attributes)),
        ];
        fields.extend(timeout_ms.map(|timeout| (2, TlvNode::U64(timeout))));
        let response = self
            .context
            .server
            .matter
            .invoke(
                self.node_id,
                self.write.endpoint.unwrap_or_default(),
                self.write.cluster,
                ATOMIC_REQUEST,
                TlvNode::Struct(fields),
                None,
                FieldKind::Other,
            )
            .await;
        match response {
            Ok(response) => Ok(read_answer(&response)),
            Err(error) => match error.status {
                Some(status) => Ok(Answer {
                    status,
                    attributes: Vec::new(),
                    timeout_ms: None,
                }),
                None => Err(error),
            },
        }
    }
}

/// `AtomicResponse`: StatusCode 0, AttributeStatus 1, Timeout 2. An entry of the
/// second is AttributeID 0, StatusCode 1.
fn read_answer(response: &Value) -> Answer {
    let number = |value: &Value, tag: &str| value.get(tag).and_then(Value::as_u64);
    let entries = response.get("1").and_then(Value::as_array);
    let entries: Vec<(u64, u64)> = entries
        .into_iter()
        .flatten()
        .filter_map(|entry| Some((number(entry, "0")?, number(entry, "1")?)))
        .collect();
    let whole = number(response, "0").unwrap_or(1);
    let named = entries.iter().map(|(_, status)| *status);
    let status = match whole {
        0 => 0,
        whole => named.clone().find(|status| *status != 0).unwrap_or(whole),
    };
    Answer {
        status: plain(status as u16),
        attributes: entries.iter().map(|(id, _)| *id).collect(),
        timeout_ms: number(response, "2"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context_with_device};
    use crate::matter::actor::{MatterOp, MatterOutcome};
    use futures_lite::future::block_on;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    /// Write presets to a device that answers the steps with `answers`, and return
    /// the answer to the client with the steps that were sent.
    fn written(
        args: Value,
        answers: Vec<Result<MatterOutcome, ApiError>>,
    ) -> (ApiResult, Vec<String>, bool) {
        let steps = Arc::new(Mutex::new(Vec::new()));
        let answers = Mutex::new(answers.into_iter());
        let sent = steps.clone();
        let context = test_context_with_device(move |op| {
            let step = match op {
                MatterOp::Invoke { payload, .. } => {
                    let TlvNode::Struct(fields) = payload else {
                        panic!("not a struct");
                    };
                    match fields[0].1 {
                        TlvNode::U64(0) => "begin".to_string(),
                        TlvNode::U64(1) => "commit".to_string(),
                        _ => "roll back".to_string(),
                    }
                }
                MatterOp::WriteAttribute { request, .. } => {
                    format!("write {:?}", request.data_version)
                }
                _ => panic!("neither a command nor a write"),
            };
            sent.lock().unwrap().push(step);
            answers.lock().unwrap().next().expect("one step too many")
        });
        let mut whole = json!({ "node_id": 1, "attribute_path": "1/513/80", "value": [] });
        whole
            .as_object_mut()
            .unwrap()
            .extend(args.as_object().unwrap().clone());
        let answer = block_on(write_atomic_attribute(&Args::new(whole), call(&context)));
        let open = context.atomic_writes.is_open(1, Some(1), THERMOSTAT);
        let steps = steps.lock().unwrap().clone();
        (answer, steps, open)
    }

    fn atomic(status: u64) -> Result<MatterOutcome, ApiError> {
        Ok(MatterOutcome::Invoked {
            response: json!({ "0": status, "1": [{ "0": 80, "1": 0 }], "2": 5000 }),
            sent: Instant::now(),
        })
    }

    fn wrote(status: u16) -> Result<MatterOutcome, ApiError> {
        Ok(MatterOutcome::WriteStatus(vec![(1, plain(status))]))
    }

    fn status(answer: &ApiResult) -> u64 {
        answer.as_ref().unwrap()[0]["Status"].as_u64().unwrap()
    }

    #[test]
    fn a_value_is_written_between_begin_and_commit() {
        let args = json!({ "data_version": 7 });
        let (answer, steps, open) = written(args, vec![atomic(0), wrote(0), atomic(0)]);
        assert_eq!(
            answer.unwrap(),
            json!([{ "Path": { "EndpointId": 1, "ClusterId": 513, "AttributeId": 80 }, "Status": 0 }])
        );
        assert_eq!(steps, ["begin", "write Some(7)", "commit"]);
        assert!(!open);
    }

    #[test]
    fn a_refused_step_is_the_answer_and_ends_the_write() {
        let args = || json!({ "data_version": 7 });
        let (answer, steps, _) = written(args(), vec![atomic(0xCB)]);
        assert_eq!((status(&answer), steps.len()), (0xCB, 1));

        let (answer, steps, open) = written(args(), vec![atomic(0), wrote(0x92), atomic(0)]);
        assert_eq!(status(&answer), 0x92);
        assert_eq!(steps, ["begin", "write Some(7)", "roll back"]);
        assert!(!open);

        let ignore = json!({ "data_version": 7, "ignore_data_version_mismatch": true });
        let answers = vec![atomic(0), wrote(0x92), wrote(0), atomic(0)];
        let (answer, steps, _) = written(ignore, answers);
        assert_eq!(status(&answer), 0);
        assert_eq!(steps, ["begin", "write Some(7)", "write None", "commit"]);
    }

    /// Until its timeout, the device would take another write into this one.
    #[test]
    fn a_write_the_device_may_still_have_open_keeps_others_out() {
        let lost = || Err(ApiError::node_not_resolving(1));
        let args = || json!({ "skip_data_version_check": true });
        let (answer, _, open) = written(args(), vec![lost()]);
        assert!(answer.is_err() && open);
        let (answer, _, open) = written(args(), vec![atomic(0), wrote(1), lost()]);
        assert_eq!(status(&answer), 1);
        assert!(open);
        let (answer, _, open) = written(args(), vec![atomic(0), wrote(0), lost()]);
        assert!(answer.is_err() && open);
    }

    #[test]
    fn what_an_atomic_write_needs_is_checked_first() {
        for refused in [
            json!({}),
            json!({ "data_version": 7, "skip_data_version_check": true }),
            json!({ "data_version": 7, "attribute_path": "1/513/18" }),
            json!({ "data_version": 7, "attribute_path": "*/513/80" }),
            json!({ "data_version": 7, "timed_request_timeout_ms": 500 }),
            json!({ "data_version": 7, "atomic_timeout_ms": 0 }),
        ] {
            let (answer, steps, _) = written(refused.clone(), Vec::new());
            assert_eq!(answer.unwrap_err().code.as_i64(), 8, "{refused}");
            assert!(steps.is_empty());
        }
    }
}
