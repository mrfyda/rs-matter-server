//! One client connection: the WebSocket lifecycle and the OTA upload endpoint.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{pending, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_tungstenite::tungstenite::Message;
use futures_lite::future::{or, poll_once};
use futures_lite::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use futures_lite::StreamExt;
use futures_util::stream::FuturesUnordered;
use serde_json::{json, Value};

use crate::api::{self, CallContext};
use crate::protocol::events::{Event, EventSubscriptions, Stream};
use crate::protocol::message::{response_envelope, Request};
use crate::state::firmware::{parse_ota_header, StoredImage, MAX_UPLOAD_SIZE};
use crate::state::ServerContext;

use super::http::{self, Prefixed, RequestHead};

/// Connection ids only have to be unique within a run; they scope fabric-label
/// ownership and appear in logs.
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

/// How long a client has to send its request head.
const HEAD_TIMEOUT: Duration = Duration::from_secs(5);

/// How long to go on reading a request that has been answered.
const LINGER: Duration = Duration::from_secs(2);

/// How many of one client's requests may wait for a device at once. Past that
/// its next request is not read until one finishes.
const MAX_RUNNING_REQUESTS: usize = 32;

pub fn next_connection_id() -> u64 {
    NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed)
}

/// Serve one accepted connection, whichever endpoint it turns out to be for.
pub async fn serve<S>(stream: S, peer: String, context: Arc<ServerContext>)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut stream = stream;
    let timeout = async {
        async_io::Timer::after(HEAD_TIMEOUT).await;
        Err(std::io::ErrorKind::TimedOut.into())
    };
    let head = or(http::read_head(&mut stream), timeout).await;
    let (head, raw) = match head {
        Ok(parsed) => parsed,
        Err(error) => {
            log::debug!("{}: could not read the request head: {}", peer, error);
            return;
        }
    };

    if head.is_websocket_upgrade() {
        serve_websocket(Prefixed::new(raw, stream), peer, context).await;
        return;
    }

    serve_http(stream, head, peer, context).await;
}

/// The WebSocket lifecycle: greet, then interleave client requests with the
/// event stream until either side goes away.
async fn serve_websocket<S>(stream: S, peer: String, context: Arc<ServerContext>)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut websocket = match async_tungstenite::accept_async(stream).await {
        Ok(websocket) => websocket,
        Err(error) => {
            log::warn!("{}: WebSocket handshake failed: {}", peer, error);
            return;
        }
    };

    let connection_id = next_connection_id();
    let mut subscriptions = EventSubscriptions {
        connection_id,
        ..EventSubscriptions::default()
    };
    // Subscribe before the greeting so no event is missed between the two.
    let events = context.events.subscribe();

    log::info!("{}: connection {} established", peer, connection_id);

    // The protocol opens with an unsolicited `server_info`; clients wait for
    // it before sending anything.
    match api::server_info::build_server_info(&context).await {
        Ok(info) => {
            let greeting = serde_json::to_string(&info).unwrap_or_default();
            if websocket.send(Message::text(greeting)).await.is_err() {
                return;
            }
        }
        Err(error) => {
            log::error!("{}: could not build server_info: {}", peer, error);
            return;
        }
    }

    // Requests run beside the event stream and each other: one may wait minutes
    // for a device.
    let mut running = FuturesUnordered::new();
    let mut unannounced = Unannounced::default();

    loop {
        let has_room = running.len() < MAX_RUNNING_REQUESTS;
        let finished = async {
            match running.next().await {
                Some((starts_on, response)) => Next::Response(starts_on, response),
                None => pending().await,
            }
        };
        let incoming = async {
            if has_room {
                Next::Client(websocket.next().await)
            } else {
                pending().await
            }
        };
        let outgoing = async { Next::Event(events.recv().await.ok()) };

        let texts = match or(finished, or(incoming, outgoing)).await {
            Next::Client(Some(Ok(message))) => {
                if message.is_close() {
                    break;
                }
                // The WebSocket layer answers a ping itself.
                if message.is_ping() || message.is_pong() {
                    continue;
                }
                let Ok(text) = message.into_text() else {
                    continue;
                };
                if text.trim().is_empty() {
                    continue;
                }
                let mut request =
                    handle_request(&text, &context, connection_id, &peer, &mut subscriptions);
                let starts_on = request.starts_on;
                unannounced.starting(starts_on);
                // Most requests need no device and finish here, which answers
                // them in the order they arrived.
                match poll_once(&mut request.answer).await {
                    Some(response) => unannounced.answered(starts_on, &response),
                    None => {
                        let answer = request.answer;
                        running.push(async move { (starts_on, answer.await) });
                        continue;
                    }
                }
            }
            Next::Client(Some(Err(error))) => {
                log::debug!("{}: connection closed: {}", peer, error);
                break;
            }
            Next::Client(None) => break,
            Next::Response(starts_on, response) => unannounced.answered(starts_on, &response),
            Next::Event(Some(event)) => {
                if !subscriptions.accepts(&event) {
                    continue;
                }
                match unannounced.pass(event) {
                    Some(event) => vec![event.text().to_string()],
                    None => continue,
                }
            }
            // The event bus dropped this connection, which happens when it
            // could not keep up. Its view is stale, so end the connection and
            // let the client reconnect and re-sync.
            Next::Event(None) => {
                log::warn!(
                    "{}: dropped from the event stream; closing so the client can re-sync",
                    peer
                );
                break;
            }
        };
        let mut lost = false;
        for text in texts {
            lost = lost || websocket.send(Message::text(text)).await.is_err();
        }
        if lost {
            break;
        }
    }

    context.release_fabric_label(connection_id);
    log::info!("{}: connection {} closed", peer, connection_id);

    // What a client started is finished without it: a device that has joined
    // still has to be recorded.
    drop(websocket);
    drop(events);
    while running.next().await.is_some() {}
    // Only now: one may have been opened by what was still running.
    context.client_subscriptions.close_connection(connection_id);
}

/// Events of something that this client is still being told the id of.
///
/// A device may report on a subscription, or signal in a session, before the
/// response with the id has gone out. The client could make nothing of that.
#[derive(Default)]
struct Unannounced {
    /// How many requests that open something are running, by node.
    starting: BTreeMap<u64, usize>,
    /// What this client has been told the id of.
    known: BTreeSet<Stream>,
    held: Vec<Arc<Event>>,
}

impl Unannounced {
    fn starting(&mut self, node_id: Option<u64>) {
        if let Some(node_id) = node_id {
            *self.starting.entry(node_id).or_default() += 1;
        }
    }

    /// An event to send now, or `None` if it has to wait.
    fn pass(&mut self, event: Arc<Event>) -> Option<Arc<Event>> {
        let waits = event.stream.is_some_and(|stream| {
            self.starting.contains_key(&stream.node_id) && !self.known.contains(&stream)
        });
        if waits {
            self.held.push(event);
            return None;
        }
        Some(event)
    }

    /// What to send for a response: itself, and the events that had to wait for it.
    fn answered(&mut self, started_on: Option<u64>, response: &Value) -> Vec<String> {
        let mut texts = vec![response.to_string()];
        let Some(node_id) = started_on else {
            return texts;
        };
        let opened = opened_stream(node_id, &response["result"]);
        self.known.extend(opened);
        let left = self.starting.remove(&node_id).unwrap_or(1) - 1;
        if left > 0 {
            self.starting.insert(node_id, left);
        }
        let failed = response.get("error_code").is_some();
        self.held.retain(|event| {
            let of_this_node = event.stream.is_some_and(|stream| stream.node_id == node_id);
            if !of_this_node || (left > 0 && event.stream != opened) {
                return true;
            }
            // Of something that has failed to open, and that nobody else knows.
            if !(failed && event.only.is_some()) {
                texts.push(event.text().to_string());
            }
            false
        });
        texts
    }
}

/// What a response says was opened.
fn opened_stream(node_id: u64, result: &Value) -> Option<Stream> {
    let id = result.get("subscription_id")?.as_u64()?;
    Some(Stream {
        node_id,
        endpoint_id: None,
        id: id as u32,
    })
}

/// A request that is being answered.
struct Handling<'a> {
    answer: Pin<Box<dyn Future<Output = Value> + 'a>>,
    /// The node, if the request opens something there whose events are to follow
    /// the response.
    starts_on: Option<u64>,
}

enum Next {
    Client(Option<Result<Message, async_tungstenite::tungstenite::Error>>),
    Event(Option<Arc<Event>>),
    Response(Option<u64>, Value),
}

/// Parse and envelope one request. What it opts the connection into takes
/// effect at once; the command runs as the returned future is polled.
fn handle_request<'a>(
    text: &str,
    context: &'a ServerContext,
    connection_id: u64,
    peer: &'a str,
    subscriptions: &mut EventSubscriptions,
) -> Handling<'a> {
    let request = serde_json::from_str::<Value>(text)
        .ok()
        .map(|raw| Request::from_value(&raw));
    // Opt-ins latch on the attempt, not on success: issuing the command is
    // what proves the client understands the event family.
    if let Some(command) = request.as_ref().and_then(|r| r.command.as_ref()) {
        subscriptions.observe_command(command);
    }

    let starts_on = request.as_ref().and_then(|request| {
        let opens = matches!(request.command.as_deref(), Some("subscribe"));
        request.args.u64("node_id").ok()?.filter(|_| opens)
    });

    let answer = async move {
        let Some(request) = request else {
            // There is no message id to correlate a malformed frame with, so the
            // error is reported against the empty id the protocol uses.
            return json!({
                "message_id": "",
                "error_code": crate::protocol::ErrorCode::InvalidArguments.as_i64(),
                "details": "Invalid JSON",
            });
        };
        let Some(command) = request.command else {
            return response_envelope(
                &request.message_id,
                Err(crate::protocol::ApiError::new(
                    crate::protocol::ErrorCode::InvalidCommand,
                    "Missing command",
                )),
            );
        };

        log::debug!("{}: request {} ({})", peer, command, request.message_id);

        let call = CallContext {
            server: context,
            connection_id,
            peer,
        };
        let result = api::dispatch(&command, &request.args, call).await;
        if let Err(error) = &result {
            log::info!("{}: {} failed: {}", peer, command, error);
        }
        response_envelope(&request.message_id, result)
    };
    Handling {
        answer: Box::pin(answer),
        starts_on,
    }
}

/// The OTA upload endpoint, plus the errors for everything else.
async fn serve_http<S>(mut stream: S, head: RequestHead, peer: String, context: Arc<ServerContext>)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if head.path == "/health" || head.path.starts_with("/health?") {
        let response = if head.method.eq_ignore_ascii_case("GET") {
            // Reporting the node count makes the check useful beyond
            // liveness: an operator can see the controller came back with its
            // fabric intact rather than empty.
            http::json_response(
                200,
                "OK",
                &json!({
                    "status": "ok",
                    "schema_version": crate::protocol::SCHEMA_VERSION,
                    "nodes": context.nodes.len(),
                })
                .to_string(),
            )
        } else {
            http::method_not_allowed("GET")
        };
        let _ = stream.write_all(&response).await;
        let _ = stream.flush().await;
        return;
    }

    let response = match upload_id(&head.path) {
        Some(upload_id) => {
            if !head.method.eq_ignore_ascii_case("POST") {
                http::method_not_allowed("POST")
            } else if !context.runtime.ota_enabled {
                http::json_response(
                    400,
                    "Bad Request",
                    &json!({
                        "error_code": crate::protocol::ErrorCode::OtaUploadError.as_i64(),
                        "message": "OTA support is disabled on this server",
                    })
                    .to_string(),
                )
            } else {
                handle_ota_upload(&mut stream, &head, upload_id, &peer, &context).await
            }
        }
        None => http::json_response(
            404,
            "Not Found",
            &json!({ "error": "Not found" }).to_string(),
        ),
    };

    let _ = stream.write_all(&response).await;
    let _ = stream.close().await;

    // Leaving a refused upload unread resets the connection, and the client may
    // never see why.
    let rest = async {
        let mut chunk = vec![0u8; 64 * 1024];
        while matches!(stream.read(&mut chunk).await, Ok(read) if read > 0) {}
    };
    let enough = async {
        async_io::Timer::after(LINGER).await;
    };
    or(rest, enough).await;
}

/// `/ota-upload/<id>` where the id is the 32 hex characters `initiate_ota_upload`
/// handed out.
fn upload_id(path: &str) -> Option<&str> {
    let id = path.strip_prefix("/ota-upload/")?;
    let id = id.split(['?', '#']).next().unwrap_or(id);
    if id.len() == 32 && id.chars().all(|c| c.is_ascii_hexdigit()) {
        Some(id)
    } else {
        None
    }
}

async fn handle_ota_upload<S>(
    stream: &mut S,
    head: &RequestHead,
    upload_id: &str,
    peer: &str,
    context: &Arc<ServerContext>,
) -> Vec<u8>
where
    S: AsyncRead + Unpin,
{
    let refuse = |message: String| {
        let error_code = crate::protocol::ErrorCode::OtaUploadError.as_i64();
        let body = json!({ "error_code": error_code, "message": message });
        http::json_response(400, "Bad Request", &body.to_string())
    };

    // Refuse an oversized upload before reading it: the point of the limit is
    // not to buffer the body at all.
    let expected = match head.content_length() {
        Some(length) if length > MAX_UPLOAD_SIZE => {
            return http::json_response(
                413,
                "Payload Too Large",
                &json!({ "error": "The image exceeds the server's upload size limit" }).to_string(),
            );
        }
        Some(length) => length as usize,
        None => return refuse("The upload needs a Content-Length".into()),
    };

    if let Err(error) = context.ota.redeem(upload_id, peer) {
        return refuse(error.details);
    }

    let mut body = head.body_prefix.clone();
    let mut chunk = vec![0u8; 64 * 1024];
    while body.len() < expected {
        match stream.read(&mut chunk).await {
            Ok(0) => {
                return refuse(format!(
                    "The upload ended after {} of {} bytes",
                    body.len(),
                    expected
                ))
            }
            Ok(read) => body.extend_from_slice(&chunk[..read]),
            Err(error) => return refuse(format!("The upload could not be read: {}", error)),
        }
    }
    body.truncate(expected);

    match parse_ota_header(&body) {
        Ok(version) => {
            log::info!(
                "Stored OTA image for vendor 0x{:04x} product 0x{:04x} version {}",
                version.vid,
                version.pid,
                version.software_version
            );
            context.ota.store(StoredImage {
                version: version.clone(),
                bytes: body,
            });
            http::json_response(
                200,
                "OK",
                &serde_json::to_string(&version).unwrap_or_default(),
            )
        }
        Err(error) => refuse(error.details),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_ids_must_look_like_the_ones_we_issue() {
        assert_eq!(
            upload_id("/ota-upload/3f9a1c2e8b7d4a10f6c9e0b2d4a17853"),
            Some("3f9a1c2e8b7d4a10f6c9e0b2d4a17853")
        );
        assert_eq!(upload_id("/ota-upload/short"), None);
        assert_eq!(upload_id("/ota-upload/"), None);
        assert_eq!(upload_id("/ws"), None);
        // A query string is not part of the id.
        assert_eq!(
            upload_id("/ota-upload/3f9a1c2e8b7d4a10f6c9e0b2d4a17853?x=1"),
            Some("3f9a1c2e8b7d4a10f6c9e0b2d4a17853")
        );
    }

    #[test]
    fn the_health_path_is_recognised_with_and_without_a_query() {
        // The health endpoint is matched before the OTA route, so it must not
        // be mistaken for an upload id.
        assert_eq!(upload_id("/health"), None);
        assert_eq!(upload_id("/health?probe=1"), None);
    }

    #[test]
    fn connection_ids_are_unique() {
        let first = next_connection_id();
        let second = next_connection_id();
        assert_ne!(first, second);
    }

    #[test]
    fn a_malformed_frame_is_answered_with_an_argument_error() {
        let context = Arc::new(crate::api::tests_support::test_context());
        let mut subscriptions = EventSubscriptions::default();
        let response = futures_lite::future::block_on(
            handle_request("not json", &context, 1, "peer", &mut subscriptions).answer,
        );
        assert_eq!(response["error_code"], json!(8));
        assert_eq!(response["message_id"], json!(""));
    }

    fn report(connection: u64, id: u32) -> Arc<Event> {
        let stream = Stream {
            node_id: 1,
            endpoint_id: None,
            id,
        };
        Arc::new(Event::subscription_report(stream, connection, json!({})))
    }

    /// The response has the id that the reports go by, so it comes first.
    #[test]
    fn a_report_waits_for_the_response_that_names_its_subscription() {
        let mut unannounced = Unannounced::default();
        unannounced.starting(Some(1));
        assert!(unannounced.pass(report(5, 7)).is_none());
        assert!(unannounced.pass(Arc::new(Event::node_removed(1))).is_some());
        let response = json!({ "message_id": "1", "result": { "subscription_id": 7 } });
        let sent = unannounced.answered(Some(1), &response);
        assert_eq!(sent.len(), 2);
        assert!(sent[1].contains("subscription_report"));

        // While another one is being opened, the first goes on.
        unannounced.starting(Some(1));
        assert!(unannounced.pass(report(5, 7)).is_some());
        assert!(unannounced.pass(report(5, 8)).is_none());
        let failed = json!({ "message_id": "2", "error_code": 4 });
        assert_eq!(unannounced.answered(Some(1), &failed).len(), 1);
        assert!(unannounced.held.is_empty());
        // Any other request changes nothing.
        assert_eq!(unannounced.answered(None, &response).len(), 1);
    }

    #[test]
    fn a_frame_without_a_command_is_an_invalid_command() {
        let context = Arc::new(crate::api::tests_support::test_context());
        let mut subscriptions = EventSubscriptions::default();
        let response = futures_lite::future::block_on(
            handle_request(
                "{\"message_id\":\"7\"}",
                &context,
                1,
                "peer",
                &mut subscriptions,
            )
            .answer,
        );
        assert_eq!(response["message_id"], json!("7"));
        assert_eq!(response["error_code"], json!(9));
    }

    #[test]
    fn an_unknown_command_reports_its_name() {
        let context = Arc::new(crate::api::tests_support::test_context());
        let mut subscriptions = EventSubscriptions::default();
        let response = futures_lite::future::block_on(
            handle_request(
                "{\"message_id\":\"1\",\"command\":\"fly\"}",
                &context,
                1,
                "peer",
                &mut subscriptions,
            )
            .answer,
        );
        assert_eq!(response["error_code"], json!(9));
        assert_eq!(response["details"], json!("Unknown command: fly"));
    }

    #[test]
    fn start_listening_latches_the_event_subscription() {
        let context = Arc::new(crate::api::tests_support::test_context());
        let mut subscriptions = EventSubscriptions::default();
        assert!(!subscriptions.listening);
        futures_lite::future::block_on(
            handle_request(
                "{\"message_id\":\"1\",\"command\":\"start_listening\"}",
                &context,
                1,
                "peer",
                &mut subscriptions,
            )
            .answer,
        );
        assert!(subscriptions.listening);
        assert!(!subscriptions.network_topology);
    }

    #[test]
    fn an_opt_in_command_latches_even_when_it_errors() {
        let context = Arc::new(crate::api::tests_support::test_context());
        let mut subscriptions = EventSubscriptions::default();
        futures_lite::future::block_on(handle_request(
            "{\"message_id\":\"1\",\"command\":\"get_thread_diagnostics\",\"args\":{\"ext_pan_id\":\"bad\"}}",
            &context,
            1,
            "peer",
            &mut subscriptions,
        ).answer);
        assert!(subscriptions.thread_diagnostics);
    }
}
