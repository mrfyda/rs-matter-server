//! The commands against a camera that is made up, but keeps its streams and sessions
//! as a real one does.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_lite::future::{block_on, or, poll_once, zip};
use serde_json::{json, Map, Value};

use crate::api::tests_support::test_context_with_device;
use crate::api::{dispatch, CallContext};
use crate::matter::actor::{MatterOp, MatterOutcome};
use crate::matter::tlv_json::TlvNode;
use crate::protocol::error::{ApiError, ApiResult, DeviceStatus};
use crate::protocol::message::Args;
use crate::protocol::model::{AttributesData, MatterNodeEvent};
use crate::state::events::EventReceiver;
use crate::state::ServerContext;
use crate::storage::nodes::Coverage;
use crate::updates;

use super::errors::{DYNAMIC_CONSTRAINT_ERROR, INVALID_IN_STATE, NOT_FOUND, RESOURCE_EXHAUSTED};
use super::sessions::Signal;
use super::state::tests::camera;
use super::state::{AV_STREAMS, WEBRTC_PROVIDER};

const VIDEO_ALLOCATE: (u32, u32) = (AV_STREAMS, 3);
const VIDEO_DEALLOCATE: (u32, u32) = (AV_STREAMS, 6);
const SNAPSHOT_ALLOCATE: (u32, u32) = (AV_STREAMS, 7);
const CAPTURE: (u32, u32) = (AV_STREAMS, 12);
const SOLICIT_OFFER: (u32, u32) = (WEBRTC_PROVIDER, 0);
const PROVIDE_OFFER: (u32, u32) = (WEBRTC_PROVIDER, 2);
const PROVIDE_CANDIDATES: (u32, u32) = (WEBRTC_PROVIDER, 5);
const END_SESSION: (u32, u32) = (WEBRTC_PROVIDER, 6);
const SET_TIME: (u32, u32) = (0x38, 0);

/// An offer that receives both kinds, and also sends sound.
const OFFER: &str = "v=0\r\n\
    m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=sendrecv\r\na=rtpmap:111 opus/48000/2\r\n\
    m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=recvonly\r\na=rtpmap:96 H264/90000\r\n\
    a=fmtp:96 profile-level-id=42e01f\r\n";

type Rule = Box<dyn FnMut((u32, u32), &Value) -> Option<u16> + Send>;

/// What was asked of the camera: cluster and command, and the fields by tag.
type Asked = ((u32, u32), Value);

#[derive(Default)]
struct Inner {
    /// By attribute: 15 video, 16 audio, 17 snapshot.
    streams: Map<String, Value>,
    sessions: Vec<u64>,
    next_id: u64,
    asked: Vec<Asked>,
    /// The status to refuse a command with, if any.
    rule: Option<Rule>,
}

#[derive(Default)]
struct FakeCamera {
    inner: Mutex<Inner>,
    context: OnceLock<Arc<ServerContext>>,
}

fn by_tag(node: &TlvNode) -> Value {
    match node {
        TlvNode::Struct(fields) => {
            let fields = fields.iter();
            let fields = fields.map(|(tag, node)| (tag.to_string(), by_tag(node)));
            Value::Object(fields.collect())
        }
        TlvNode::Array(entries) => entries.iter().map(by_tag).collect(),
        TlvNode::U64(number) => json!(number),
        TlvNode::Bool(flag) => json!(flag),
        TlvNode::Utf8(text) => json!(text),
        TlvNode::Null => Value::Null,
        other => panic!("{other:?}"),
    }
}

fn refused(status: u16) -> ApiError {
    ApiError {
        status: Some(DeviceStatus {
            status,
            cluster_status: None,
        }),
        ..ApiError::unknown(format!("status {status}"))
    }
}

impl FakeCamera {
    fn answer(&self, op: &MatterOp) -> Result<MatterOutcome, ApiError> {
        match op {
            MatterOp::ReadAttributes { paths, .. } => {
                let inner = self.inner.lock().unwrap();
                let read = paths.iter().map(|path| {
                    let attribute = path.attr.unwrap().to_string();
                    let streams = inner.streams.get(&attribute).cloned();
                    (
                        format!("1/{AV_STREAMS}/{attribute}"),
                        streams.unwrap_or_else(|| json!([])),
                    )
                });
                Ok(MatterOutcome::Attributes(read.collect()))
            }
            MatterOp::Invoke {
                cluster,
                command,
                payload,
                ..
            } => {
                let command = (*cluster, *command);
                let fields = by_tag(payload);
                let response = self.invoke(command, fields).map_err(refused)?;
                Ok(MatterOutcome::Invoked {
                    response,
                    sent: Instant::now(),
                })
            }
            other => panic!("{other:?}"),
        }
    }

    fn invoke(&self, command: (u32, u32), fields: Value) -> Result<Value, u16> {
        let mut inner = self.inner.lock().unwrap();
        inner.asked.push((command, fields.clone()));
        if let Some(mut rule) = inner.rule.take() {
            // It may look at the camera itself.
            drop(inner);
            let status = rule(command, &fields);
            inner = self.inner.lock().unwrap();
            inner.rule.get_or_insert(rule);
            if let Some(status) = status {
                return Err(status);
            }
        }
        let allocated = |tag_shift: usize, references: &str| {
            let mut stream = Map::new();
            for (tag, value) in fields.as_object().unwrap() {
                let tag = tag.parse::<usize>().unwrap() + tag_shift;
                stream.insert(tag.to_string(), value.clone());
            }
            stream.insert(references.into(), json!(0));
            stream
        };
        let (attribute, stream) = match command {
            VIDEO_ALLOCATE => ("15", allocated(1, "12")),
            (AV_STREAMS, 0) => ("16", allocated(1, "7")),
            SNAPSHOT_ALLOCATE => {
                let mut stream = allocated(1, "6");
                // Watermark and OSD are behind two more fields here.
                stream.insert("7".into(), json!(true));
                stream.insert("8".into(), json!(true));
                ("17", stream)
            }
            (AV_STREAMS, deallocate @ (2 | 6 | 10)) => {
                let attribute = match deallocate {
                    2 => "16",
                    6 => "15",
                    _ => "17",
                };
                let streams = inner.streams.get_mut(attribute);
                let streams = streams.and_then(Value::as_array_mut);
                let streams = streams.ok_or(NOT_FOUND)?;
                let place = streams.iter().position(|s| s["0"] == fields["0"]);
                let place = place.ok_or(NOT_FOUND)?;
                if attribute == "15" && streams[place]["12"] != json!(0) {
                    return Err(INVALID_IN_STATE);
                }
                streams.remove(place);
                return Ok(json!({}));
            }
            CAPTURE => {
                let streams = inner.streams.get("17").and_then(Value::as_array);
                let mut streams = streams.into_iter().flatten();
                if !streams.any(|stream| stream["0"] == fields["0"]) {
                    return Err(NOT_FOUND);
                }
                return Ok(json!({ "0": "/9j/", "1": 0, "2": fields["1"] }));
            }
            SOLICIT_OFFER | PROVIDE_OFFER => {
                let id = inner.next_id;
                inner.next_id += 1;
                inner.sessions.push(id);
                return Ok(json!({ "webRtcSessionID": id }));
            }
            END_SESSION => {
                let id = fields["0"].as_u64().unwrap();
                let place = inner.sessions.iter().position(|known| *known == id);
                inner.sessions.remove(place.ok_or(NOT_FOUND)?);
                return Ok(json!({}));
            }
            _ => return Ok(json!({})),
        };
        let id = inner.next_id;
        inner.next_id += 1;
        let mut stream = stream;
        stream.insert("0".into(), json!(id));
        let streams = inner.streams.entry(attribute).or_insert(json!([]));
        streams.as_array_mut().unwrap().push(Value::Object(stream));
        Ok(json!({ "0": id }))
    }
}

struct Setup {
    camera: Arc<FakeCamera>,
    context: Arc<ServerContext>,
}

impl Setup {
    fn new() -> Self {
        Self::with(camera())
    }

    fn with(attributes: AttributesData) -> Self {
        let camera = Arc::new(FakeCamera::default());
        let device = camera.clone();
        let context = test_context_with_device(move |op| device.answer(op));
        let context = Arc::new(context);
        let _ = camera.context.set(context.clone());
        context
            .nodes
            .merge_attributes(1, attributes, Coverage::Complete);
        Self { camera, context }
    }

    /// Refuse what the rule gives a status for.
    fn rule(&self, rule: impl FnMut((u32, u32), &Value) -> Option<u16> + Send + 'static) {
        self.camera.inner.lock().unwrap().rule = Some(Box::new(rule));
    }

    async fn ask(&self, connection_id: u64, command: &str, args: Value) -> ApiResult {
        let mut all = json!({ "node_id": 1, "endpoint_id": 1 });
        let more = args.as_object().unwrap().clone();
        all.as_object_mut().unwrap().extend(more);
        let context = CallContext {
            server: &self.context,
            connection_id,
            peer: "test",
        };
        dispatch(command, &Args::new(all), context).await
    }

    async fn start(&self, connection_id: u64, more: Value) -> ApiResult {
        let mut args = json!({ "stream_usage": "LiveView", "sdp": OFFER });
        let more = more.as_object().unwrap().clone();
        args.as_object_mut().unwrap().extend(more);
        self.ask(connection_id, "camera_start_stream", args).await
    }

    /// The fields of every such command so far.
    fn asked(&self, command: (u32, u32)) -> Vec<Value> {
        let inner = self.camera.inner.lock().unwrap();
        let asked = inner.asked.iter().filter(|(asked, _)| *asked == command);
        asked.map(|(_, fields)| fields.clone()).collect()
    }

    fn streams(&self, attribute: &str) -> Vec<Value> {
        let inner = self.camera.inner.lock().unwrap();
        let streams = inner.streams.get(attribute).and_then(Value::as_array);
        streams.cloned().unwrap_or_default()
    }

    /// Have another controller allocate a video stream, which the camera reports.
    fn others_stream(&self, codec: u32, references: u32) -> u64 {
        let fields = json!({ "0": 3, "1": codec, "2": 30, "3": 30, "4": { "0": 640, "1": 360 },
            "5": { "0": 1280, "1": 720 }, "6": 500_000, "7": 8_000_000, "8": 4000 });
        let answer = self.camera.invoke(VIDEO_ALLOCATE, fields).unwrap();
        let mut inner = self.camera.inner.lock().unwrap();
        let videos = inner.streams["15"].as_array_mut().unwrap();
        videos.last_mut().unwrap()["12"] = json!(references);
        let videos = AttributesData::from([(format!("1/{AV_STREAMS}/15"), json!(videos))]);
        inner.asked.clear();
        drop(inner);
        updates::reported(&self.context, 1, videos, Coverage::Partial);
        answer["0"].as_u64().unwrap()
    }

    fn report_sessions(&self, sessions: Value) {
        let path = format!("1/{WEBRTC_PROVIDER}/0");
        let report = AttributesData::from([(path, sessions)]);
        updates::reported(&self.context, 1, report, Coverage::Partial);
    }
}

fn camera_events(events: &EventReceiver) -> Vec<(String, Value)> {
    let mut seen = Vec::new();
    while let Ok(event) = events.try_recv() {
        if event.name().starts_with("camera") || event.name() == "webrtc_callback" {
            seen.push((event.name().to_string(), event.payload["data"].clone()));
        }
    }
    seen
}

fn details(error: &ApiError) -> Value {
    serde_json::from_str(&error.details).unwrap()
}

fn signal(id: u16, event_type: &'static str) -> Signal {
    Signal {
        node_id: Some(1),
        endpoint_id: None,
        session_id: id,
        fabric_index: 1,
        event_type,
        data: json!({ "sdp": "v=0\r\n" }),
    }
}

#[test]
fn a_session_gets_streams_that_suit_the_offer_and_the_next_one_shares_them() {
    block_on(async {
        let setup = Setup::new();
        let first = setup.start(5, json!({})).await.unwrap();
        assert_eq!(first["mode"], json!("provide_offer"));
        assert_eq!(first["talkback"], json!(false));
        let video = &first["video"];
        // H.264 level 3.1 decodes no more.
        let largest = json!({ "width": 1280, "height": 720 });
        assert_eq!(video["resolution"]["max"], largest);
        assert_eq!(video["frame_rate"], json!({ "min": 30, "max": 30 }));
        assert_eq!(video["provenance"], json!("allocated"));
        assert_eq!(first["audio"]["codec"], json!("OPUS"));

        let offer = &setup.asked(PROVIDE_OFFER)[0];
        assert_eq!(offer["10"], json!([video["stream_id"]]));
        assert_eq!(offer["11"], json!([first["audio"]["stream_id"]]));
        let sdp = offer["1"].as_str().unwrap();
        assert!(!sdp.contains("a=sendrecv"), "the microphone stays off");

        let second = setup.start(6, json!({ "talkback": true })).await.unwrap();
        assert_eq!(second["video"]["provenance"], json!("reused"));
        assert_eq!(second["audio"]["provenance"], json!("reused"));
        assert_eq!(second["talkback"], json!(true));
        assert_eq!(setup.asked(VIDEO_ALLOCATE).len(), 1);
        let sdp = setup.asked(PROVIDE_OFFER)[1]["1"].clone();
        assert_eq!(sdp, json!(OFFER));

        let shown = setup.ask(5, "camera_get_capabilities", json!({})).await;
        let shown = shown.unwrap();
        assert_eq!(shown["features"], json!(["Audio", "Video", "Snapshot"]));
        let listed = &shown["allocated"]["video"][0];
        assert_eq!(listed["allocated_by_server"], json!(true));
        assert_eq!(shown["audio"]["two_way_talk_support"], json!("HalfDuplex"));
        assert!(shown["video"].get("max_hdr_fps").is_none());
    });
}

#[test]
fn a_session_that_another_client_ends_is_announced_to_its_own() {
    block_on(async {
        let setup = Setup::new();
        let session = setup
            .start(5, json!({ "client_session_key": "door" }))
            .await;
        let id = session.unwrap()["webrtc_session_id"].clone();
        let events = setup.context.events.subscribe();
        let stop = json!({ "webrtc_session_id": id });
        let ended = setup.ask(6, "camera_stop_stream", stop.clone()).await;
        assert_eq!(ended.unwrap(), json!({ "ended": true }));
        assert_eq!(setup.asked(END_SESSION)[0], json!({ "0": id, "1": 2 }));
        let [(name, data)] = &camera_events(&events)[..] else {
            panic!("one event");
        };
        assert_eq!(name, "camera_session_ended");
        assert_eq!(data["cause"], json!("other_connection"));
        assert_eq!(data["client_session_key"], json!("door"));
        let again = setup.ask(6, "camera_stop_stream", stop).await;
        assert_eq!(again.unwrap(), json!({ "ended": false }));

        // `device_command` is another way to end one.
        let session = setup.start(5, json!({})).await.unwrap();
        let id = session["webrtc_session_id"].clone();
        let command = json!({ "cluster_id": WEBRTC_PROVIDER, "command_name": "EndSession",
            "payload": { "webRtcSessionId": id, "reason": 2 } });
        setup.ask(6, "device_command", command).await.unwrap();
        assert_eq!(camera_events(&events)[0].1["webrtc_session_id"], id);
    });
}

#[test]
fn a_camera_that_refuses_is_asked_for_less() {
    block_on(async {
        let setup = Setup::new();
        setup.rule(|command, fields| {
            let too_large = fields["5"]["0"].as_u64().unwrap_or(0) > 640;
            (command == VIDEO_ALLOCATE && too_large).then_some(DYNAMIC_CONSTRAINT_ERROR)
        });
        let session = setup.start(5, json!({})).await.unwrap();
        let size = json!({ "width": 640, "height": 360 });
        assert_eq!(session["video"]["resolution"]["max"], size);
        assert!(setup.asked(VIDEO_ALLOCATE).len() > 2);

        let bounds = json!({ "video": { "min_resolution": { "width": 1280, "height": 720 } } });
        let error = setup.start(5, bounds).await.unwrap_err();
        assert_eq!(error.code.as_i64(), 102);
        let facts = details(&error);
        assert_eq!(facts["reason"], json!("bounds"));
        assert_eq!(facts["device_status"], json!(DYNAMIC_CONSTRAINT_ERROR));
    });
}

/// Refuse a video stream while the camera has as many as this.
fn room_for(setup: &Setup, count: usize) {
    let camera = Arc::downgrade(&setup.camera);
    setup.rule(move |command, _| {
        let camera = camera.upgrade()?;
        let inner = camera.inner.lock().unwrap();
        let videos = inner.streams.get("15").and_then(Value::as_array);
        let full = videos.is_some_and(|videos| videos.len() >= count);
        (command == VIDEO_ALLOCATE && full).then_some(RESOURCE_EXHAUSTED)
    });
}

#[test]
fn an_idle_stream_makes_room_and_comes_back_if_the_room_is_not_used() {
    block_on(async {
        const H265: u32 = 1;
        let setup = Setup::new();
        let idle = setup.others_stream(H265, 0);
        room_for(&setup, 1);
        let events = setup.context.events.subscribe();

        let refused = setup.start(5, json!({ "allow_eviction": false })).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.code.as_i64(), 103);
        assert_eq!(details(&refused)["allocated"][0]["stream_id"], json!(idle));
        assert!(setup.asked(VIDEO_DEALLOCATE).is_empty());

        // The room is made, but the offer fails.
        let camera = Arc::downgrade(&setup.camera);
        setup.rule(move |command, _| {
            let camera = camera.upgrade()?;
            let inner = camera.inner.lock().unwrap();
            let videos = inner.streams["15"].as_array().unwrap().len();
            match command {
                VIDEO_ALLOCATE if videos >= 1 => Some(RESOURCE_EXHAUSTED),
                PROVIDE_OFFER => Some(1),
                _ => None,
            }
        });
        let failed = setup.start(5, json!({})).await.unwrap_err();
        assert_eq!(failed.status.unwrap().status, 1);
        assert_eq!(camera_events(&events)[0].0, "camera_stream_evicted");
        let [back] = &setup.streams("15")[..] else {
            panic!("{:?}", setup.streams("15"));
        };
        assert_eq!((&back["2"], &back["12"]), (&json!(H265), &json!(0)));
        assert!(setup.streams("16").is_empty(), "sound is given back");

        room_for(&setup, 1);
        let session = setup.start(5, json!({})).await.unwrap();
        let evicted = &session["video"]["evicted_stream_ids"];
        assert_eq!(*evicted, json!([back["0"]]));
        assert_eq!(setup.streams("15").len(), 1);
    });
}

#[test]
fn a_stream_in_use_is_shared_if_nothing_better_is_to_be_had() {
    block_on(async {
        let setup = Setup::new();
        let used = setup.others_stream(0, 1);
        room_for(&setup, 1);
        let small = json!({ "video": { "max_resolution": { "width": 1920, "height": 1080 } } });
        let session = setup.start(5, small).await.unwrap();
        assert_eq!(session["video"]["stream_id"], json!(used));
        assert_eq!(session["video"]["degraded"], json!(true));
        assert_eq!(session["video"]["provenance"], json!("adopted"));
        let release = json!({ "kind": "video", "stream_id": used });
        let refused = setup.ask(5, "camera_release_stream", release).await;
        let refused = refused.unwrap_err();
        assert_eq!(refused.code.as_i64(), 104);
        assert_eq!(details(&refused)["reference_count"], json!(1));
    });
}

#[test]
fn a_track_can_only_be_missing_if_nobody_asked_for_it() {
    block_on(async {
        let mut attributes = camera();
        attributes.remove("1/1361/7");
        let setup = Setup::with(attributes);
        let session = setup.start(5, json!({})).await.unwrap();
        assert_eq!(session["audio"], Value::Null);
        for (args, reason) in [
            (json!({ "audio": {} }), "capability"),
            (json!({ "video": false }), "no_media"),
            (json!({ "video": { "codecs": ["av1"] } }), "codec"),
        ] {
            let error = setup.start(5, args).await.unwrap_err();
            assert_eq!(details(&error)["reason"], json!(reason));
        }
        for wrong in [
            json!({ "stream_usage": "Internal" }),
            json!({ "max_frame_rate": 15 }),
            json!({ "video": { "max_frame_rate": 0 } }),
            json!({ "video": { "max_resolution": { "width": 1280 } } }),
            json!({ "audio": { "channel_count": 9 } }),
            json!({ "sdp": null, "talkback": true }),
            json!({ "ice_servers": [{ "url": "stun:x" }] }),
        ] {
            let error = setup.start(5, wrong.clone()).await.unwrap_err();
            assert_eq!(error.code.as_i64(), 8, "{wrong}");
        }
    });
}

#[test]
fn a_privacy_switch_is_named_as_the_reason() {
    block_on(async {
        let mut attributes = camera();
        attributes.insert("1/1361/20".into(), json!(true));
        let setup = Setup::with(attributes);
        setup.rule(|command, _| {
            matches!(command, PROVIDE_OFFER | CAPTURE).then_some(INVALID_IN_STATE)
        });
        let error = setup.start(5, json!({})).await.unwrap_err();
        assert_eq!(error.code.as_i64(), 106);
        let modes = json!(["soft_livestream_mode_enabled"]);
        assert_eq!(details(&error)["modes"], modes);
        let error = setup.ask(5, "camera_snapshot", json!({})).await;
        assert_eq!(details(&error.unwrap_err())["modes"], modes);
        assert!(setup.streams("15").is_empty() && setup.streams("17").is_empty());
        // A recording is not a live stream.
        let recording = json!({ "stream_usage": "Recording" });
        let error = setup.start(5, recording).await.unwrap_err();
        assert_eq!(error.status.unwrap().status, INVALID_IN_STATE);
        assert_ne!(error.code.as_i64(), 106);
    });
}

#[test]
fn a_camera_without_the_time_is_told_it_once() {
    block_on(async {
        let mut attributes = camera();
        attributes.insert("0/56/0".into(), Value::Null);
        let setup = Setup::with(attributes);
        let mut knows_the_time = false;
        setup.rule(move |command, _| {
            knows_the_time |= command == SET_TIME;
            (command == PROVIDE_OFFER && !knows_the_time).then_some(INVALID_IN_STATE)
        });
        assert!(setup.start(5, json!({})).await.is_err(), "no TLS, no clock");
        assert!(setup.asked(SET_TIME).is_empty());
        let relay = json!({ "ice_servers": [{ "urls": "turns:relay.example.org" }] });
        setup.start(5, relay).await.unwrap();
        assert_eq!(setup.asked(SET_TIME).len(), 1);
        assert_eq!(setup.asked(PROVIDE_OFFER).len(), 3);
    });
}

fn candidate(name: &str) -> Value {
    json!([{ "candidate": name, "sdpMid": "0", "sdpMLineIndex": 0 }])
}

/// Hold up the answer to a command until the returned sender is dropped, and say
/// when it was asked.
fn hold(
    setup: &Setup,
    held: (u32, u32),
) -> (async_channel::Sender<()>, async_channel::Receiver<()>) {
    let (release, released) = async_channel::bounded::<()>(1);
    let (arrive, arrived) = async_channel::bounded(1);
    setup.rule(move |command, _| {
        if command == held && !released.is_closed() {
            let _ = arrive.try_send(());
            let _ = released.recv_blocking();
        }
        None
    });
    (release, arrived)
}

#[test]
fn candidates_wait_for_the_session_and_go_out_in_order() {
    block_on(async {
        let setup = Setup::new();
        let (release, arrived) = hold(&setup, PROVIDE_OFFER);
        let send = |name: &str| {
            let args = json!({ "client_session_key": "k", "ice_candidates": candidate(name) });
            setup.ask(5, "camera_provide_ice_candidates", args)
        };
        let start = setup.start(5, json!({ "client_session_key": "k" }));
        let mut start = Box::pin(start);
        while poll_once(&mut start).await.is_none() && arrived.is_empty() {
            async_io::Timer::after(Duration::from_millis(1)).await;
        }
        let mut first = Box::pin(send("a"));
        let mut second = Box::pin(send("b"));
        assert!(poll_once(&mut first).await.is_none());
        assert!(poll_once(&mut second).await.is_none());
        let many = json!({ "client_session_key": "k",
            "ice_candidates": vec![candidate("x")[0].clone(); 63] });
        let refused = setup.ask(5, "camera_provide_ice_candidates", many).await;
        assert_eq!(refused.unwrap_err().code.as_i64(), 8);

        drop(release);
        let id = start.await.unwrap()["webrtc_session_id"].clone();
        let (first, second) = zip(first, second).await;
        assert!(first.is_ok() && second.is_ok());
        let sent = setup.asked(PROVIDE_CANDIDATES);
        assert_eq!(sent.len(), 1, "both go out together");
        assert_eq!(sent[0]["0"], id);
        let names: Vec<_> = sent[0]["1"].as_array().unwrap().iter().collect();
        assert_eq!((&names[0]["0"], &names[1]["0"]), (&json!("a"), &json!("b")));

        assert!(send("c").await.is_ok());
        let args = json!({ "client_session_key": "k", "ice_candidates": candidate("d") });
        let other = setup.ask(6, "camera_provide_ice_candidates", args).await;
        assert_eq!(other.unwrap_err().code.as_i64(), 8);
    });
}

#[test]
fn a_start_is_given_up_when_its_client_stops_it_or_leaves() {
    block_on(async {
        for leaves in [false, true] {
            let setup = Setup::new();
            let (release, arrived) = hold(&setup, PROVIDE_OFFER);
            let start = setup.start(5, json!({ "client_session_key": "k" }));
            let mut start = Box::pin(start);
            while poll_once(&mut start).await.is_none() && arrived.is_empty() {
                async_io::Timer::after(Duration::from_millis(1)).await;
            }
            let stop = async {
                if leaves {
                    super::start::release(&setup.context, Some(5)).await;
                    return true;
                }
                let stop = json!({ "client_session_key": "k" });
                let ended = setup.ask(5, "camera_stop_stream", stop).await.unwrap();
                ended["ended"].as_bool().unwrap()
            };
            let mut stop = Box::pin(stop);
            assert!(poll_once(&mut stop).await.is_none());
            drop(release);
            let (started, ended) = zip(start, stop).await;
            assert_eq!(started.unwrap_err().code.as_i64(), 7);
            assert!(ended);
            assert_eq!(setup.asked(END_SESSION).len(), 1);
            assert!(setup.streams("15").is_empty() && setup.streams("16").is_empty());
        }
    });
}

#[test]
fn a_client_that_leaves_takes_its_sessions_along() {
    block_on(async {
        let setup = Setup::new();
        setup.start(5, json!({})).await.unwrap();
        setup.start(6, json!({})).await.unwrap();
        super::start::release(&setup.context, Some(5)).await;
        assert_eq!(setup.asked(END_SESSION).len(), 1);
        super::start::release(&setup.context, None).await;
        assert_eq!(setup.asked(END_SESSION).len(), 2);
    });
}

#[test]
fn a_picture_uses_a_stream_that_is_there() {
    block_on(async {
        let setup = Setup::new();
        let take = |args| setup.ask(5, "camera_snapshot", args);
        let first = take(json!({ "resolution": { "width": 960 } }))
            .await
            .unwrap();
        assert_eq!(first["data"], json!("/9j/"));
        let size = json!({ "width": 960, "height": 540 });
        assert_eq!(first["resolution"], size);
        assert_eq!(first["provenance"], json!("allocated"));
        assert_eq!(first["degraded"], json!(false));
        let second = take(json!({})).await.unwrap();
        assert_eq!(second["stream_id"], first["stream_id"]);
        assert_eq!(second["provenance"], json!("reused"));

        // The camera has dropped it, and not reported that.
        setup.camera.inner.lock().unwrap().streams.clear();
        let third = take(json!({})).await.unwrap();
        assert_eq!(third["provenance"], json!("allocated"));
        assert_ne!(third["stream_id"], first["stream_id"]);

        let heic = take(json!({ "codec": "heic" })).await.unwrap_err();
        assert_eq!(details(&heic)["reason"], json!("codec"));
        let release = json!({ "kind": "snapshot", "stream_id": third["stream_id"] });
        let released = setup.ask(5, "camera_release_stream", release.clone()).await;
        assert_eq!(released.unwrap(), Value::Null);
        let again = setup.ask(5, "camera_release_stream", release).await;
        assert_eq!(again.unwrap_err().status.unwrap().status, NOT_FOUND);
    });
}

#[test]
fn sessions_of_an_earlier_run_are_ended_and_others_left_alone() {
    block_on(async {
        let setup = Setup::new();
        setup.camera.inner.lock().unwrap().sessions = vec![40, 41, 42];
        let own_id = setup.context.own_node_id().unwrap();
        let mut watch = Box::pin(super::watch::run(setup.context.clone()));
        let of = |id: u64, peer: u64| json!({ "0": id, "1": peer, "2": 0, "3": 3 });
        setup.report_sessions(json!([of(40, own_id), of(41, 9), of(42, own_id)]));
        while setup.asked(END_SESSION).len() < 2 {
            assert!(poll_once(&mut watch).await.is_none());
            async_io::Timer::after(Duration::from_millis(1)).await;
        }
        let reason = 12;
        let ended = setup.asked(END_SESSION);
        assert_eq!(ended[0], json!({ "0": 40, "1": reason }));
        assert_eq!(ended[1], json!({ "0": 42, "1": reason }));

        // Later reports only end what is open here.
        let endless = async {
            (&mut watch).await;
            unreachable!()
        };
        let session = or(setup.start(5, json!({})), endless).await.unwrap();
        let id = session["webrtc_session_id"].as_u64().unwrap();
        let events = setup.context.events.subscribe();
        setup.report_sessions(json!([of(41, 9), of(id, own_id)]));
        let started = MatterNodeEvent {
            node_id: 1,
            endpoint_id: 0,
            cluster_id: 40,
            event_id: 0,
            event_number: 1,
            priority: 2,
            timestamp: 0,
            timestamp_type: 0,
            data: Value::Null,
        };
        setup.context.cameras.watch.note_events(&[started]);
        setup.report_sessions(json!([]));
        let [(_, data)] = &camera_events(&events)[..] else {
            panic!("one event");
        };
        assert_eq!(data["cause"], json!("camera_restarted"));
        assert!(poll_once(&mut watch).await.is_none());
        assert_eq!(setup.asked(END_SESSION).len(), 2);
    });
}

#[test]
fn a_client_may_word_the_negotiation_itself() {
    block_on(async {
        let setup = Setup::new();
        let events = setup.context.events.subscribe();
        let send = |command: &str, payload: Value| {
            let args = json!({ "command_name": command, "payload": payload });
            setup.ask(5, "send_webrtc_provider_command", args)
        };
        let offer = json!({ "webRtcSessionId": null, "sdp": OFFER, "streamUsage": 3,
            "videoStreams": [1] });
        let answer = send("ProvideOffer", offer).await.unwrap();
        let id = answer["webRtcSessionID"].as_u64().unwrap();
        assert_eq!(setup.asked(PROVIDE_OFFER)[0]["3"], json!(0));
        setup
            .context
            .cameras
            .sessions
            .signal(signal(id as u16, "answer"));
        let candidates = json!({ "webRtcSessionId": id, "iceCandidates": candidate("a") });
        let sent = send("ProvideICECandidates", candidates).await;
        assert_eq!(sent.unwrap(), Value::Null);
        // It is nobody's, so a client that leaves does not end it.
        super::start::release(&setup.context, None).await;
        assert!(setup.asked(END_SESSION).is_empty());
        let seen = camera_events(&events);
        assert_eq!(seen[0].1["event_type"], json!("answer"));
        assert_eq!(seen[0].1["endpoint_id"], json!(1));
    });
}

/// Over a real connection: the client can only make sense of an event once it has the
/// id.
#[test]
fn the_response_comes_before_the_events_of_its_session() {
    use async_io::Async;
    use async_tungstenite::tungstenite::Message;
    use futures_util::StreamExt;
    use std::net::{TcpListener, TcpStream};

    let setup = Setup::new();
    let camera = Arc::downgrade(&setup.camera);
    setup.rule(move |command, _| {
        if command == PROVIDE_OFFER {
            // The answer overtakes the response.
            let camera = camera.upgrade()?;
            let id = camera.inner.lock().unwrap().next_id;
            let sessions = &camera.context.get()?.cameras.sessions;
            sessions.signal(signal(id as u16, "answer"));
        }
        None
    });
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (served, _) = listener.accept().unwrap();
    let context = setup.context.clone();
    let server = std::thread::spawn(move || {
        let stream = Async::new(served).unwrap();
        block_on(crate::ws::connection::serve(stream, "test".into(), context));
    });
    block_on(async {
        let stream = Async::new(client).unwrap();
        let connected = async_tungstenite::client_async("ws://localhost/ws", stream).await;
        let (mut socket, _) = connected.unwrap();
        let request = json!({ "message_id": "1", "command": "camera_start_stream",
            "args": { "node_id": 1, "endpoint_id": 1, "stream_usage": "LiveView", "sdp": OFFER } });
        socket
            .send(Message::text(request.to_string()))
            .await
            .unwrap();
        let mut frames = Vec::new();
        for _ in 0..3 {
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            frames.push(serde_json::from_str::<Value>(&frame).unwrap());
        }
        // The first one is the greeting.
        let id = &frames[1]["result"]["webrtc_session_id"];
        assert!(id.is_u64(), "{}", frames[1]);
        assert_eq!(frames[2]["event"], json!("webrtc_callback"));
        assert_eq!(frames[2]["data"]["webrtc_session_id"], *id);
        socket.close(None).await.unwrap();
    });
    server.join().unwrap();
    assert_eq!(setup.asked(END_SESSION).len(), 1, "the client has left");
}
