// What a client gets from a camera, and what the camera is asked for it.
import { toBigIntAwareJson } from "@matter-server/ws-client";
import { setTimeout as sleep } from "node:timers/promises";
import { Status } from "@matter/main/types";

const QUIET_MS = 400;
const AV_STREAMS = "cameraAvStreamManagement";
const WEBRTC_PROVIDER = 1363;
const SDP = [
    "v=0", "m=audio 9 UDP/TLS/RTP/SAVPF 111", "a=sendrecv", "a=rtpmap:111 opus/48000/2",
    "m=video 9 UDP/TLS/RTP/SAVPF 96", "a=recvonly", "a=rtpmap:96 H264/90000", "a=fmtp:96 profile-level-id=42e01f", "",
].join("\r\n");
const CANDIDATE = { candidate: "candidate:9", sdpMid: "0", sdpMLineIndex: 0 };

export async function commissionCamera(side, server) {
    const commissioned = await server.call("commission_on_network", { setup_pin_code: 20202021, ...side.findCamera });
    if (commissioned.error !== undefined) throw new Error(`${side.name} cannot commission the camera: ${toBigIntAwareJson(commissioned)}`);
    return commissioned.result.node_id;
}

export async function observeCamera(server, camera, node_id, seen) {
    const of = { node_id, endpoint_id: 1 };

    // A server chooses these itself. All other ids come from the camera.
    const own = ["node_id", "peer_node_id", "peer_endpoint_id", "originatingEndpointId"];
    const same = value => JSON.parse(toBigIntAwareJson(value ?? null), (key, v) => (own.includes(key) ? "own" : v));
    const parsed = text => { try { return JSON.parse(text); } catch { return undefined; } };
    let start = server.events.length;
    const quiet = async () => {
        for (let count = -1, idle = 0; idle < QUIET_MS; count = server.events.length) {
            await sleep(50);
            idle = server.events.length === count ? idle + 50 : 0;
        }
    };
    /** Run some commands and note their answers, what the camera was asked, and the events. */
    const step = async (name, ...commands) => {
        const results = [];
        for (const [command, args] of commands) {
            const { result, error, details, status } = await server.call(command, { ...of, ...args });
            results.push(error === undefined ? { result } : { error, status, facts: parsed(details) });
            seen.set(`camera ${name}, ${results.length} answer`, { value: same(results.at(-1)), details });
            if (error !== undefined) break;
        }
        await quiet();
        const events = server.events.slice(start).filter(e => e.event === "webrtc_callback" || e.event.startsWith("camera_"));
        start = server.events.length;
        seen.set(`camera ${name}, asked`, { value: same(await camera.call("take")) });
        seen.set(`camera ${name}, events`, { value: same(events) });
        return results.at(-1).result;
    };
    const play = args => ["camera_start_stream", { stream_usage: "LiveView", sdp: SDP, ...args }];
    const end = id => ["camera_stop_stream", { webrtc_session_id: id }];
    const show = ["camera_get_capabilities", {}];
    const free = (kind, stream_id) => ["camera_release_stream", { kind, stream_id }];
    await quiet();
    start = server.events.length;

    await step("at first", show);
    const first = await step("a session", play());
    const second = await step("a shared session", play({ talkback: true, client_session_key: "k" }));
    await step("while sessions are open", show);
    await step("a stream in use is released", free("video", first.video.stream_id));
    await step("candidates", ["camera_provide_ice_candidates", { client_session_key: "k", ice_candidates: [CANDIDATE, CANDIDATE] }]);
    await step("the first ends", end(first.webrtc_session_id), end(first.webrtc_session_id));
    await camera.call("end", second.webrtc_session_id, true);
    await step("the camera ends the second", show);
    await step("streams are released", free("video", first.video.stream_id), free("audio", first.audio.stream_id), free("audio", first.audio.stream_id));

    const lost = await step("a session of the camera's making", play({ sdp: undefined, video: { max_resolution: { width: 1920, height: 1080 } }, audio: false }));
    await step("an answer", ["camera_provide_answer", { webrtc_session_id: lost.webrtc_session_id, sdp: SDP }]);
    await camera.call("end", lost.webrtc_session_id, false);
    await step("the camera loses it", show);
    await step("its stream is released", free("video", lost.video.stream_id));

    await camera.call("refuse", { VideoStreamAllocate: { status: Status.DynamicConstraintError, width: 640 } });
    const small = await step("a camera that serves less", play());
    await step("it ends", end(small.webrtc_session_id));
    await step("its stream goes", free("video", small.video.stream_id));
    await step("more than it serves", play({ video: { min_resolution: { width: 1280, height: 720 } } }));
    await camera.call("refuse", { VideoStreamAllocate: { status: Status.ResourceExhausted } });
    await step("a camera that is full", play());
    await camera.call("refuse", {});

    // One stream that is of no use to the next client, and only room for one.
    const other = await step("a stream of H.265", play({ sdp: undefined, video: { codecs: ["H265"] }, audio: false }));
    await step("it is idle", end(other.webrtc_session_id));
    await camera.call("refuse", { VideoStreamAllocate: { status: Status.ResourceExhausted, streams: 1 } });
    await step("no room without eviction", play({ allow_eviction: false }));
    await camera.call("refuse", { VideoStreamAllocate: { status: Status.ResourceExhausted, streams: 1 }, ProvideOffer: { status: Status.Failure } });
    await step("the offer fails after an eviction", play());
    await camera.call("refuse", { VideoStreamAllocate: { status: Status.ResourceExhausted, streams: 1 } });
    const evicting = await step("an eviction", play());
    await camera.call("refuse", {});
    await step("it ends too", end(evicting.webrtc_session_id));
    await step("its stream goes too", free("video", evicting.video.stream_id), show);

    const refused = [
        ["no codec", { video: { codecs: ["AV1"] } }], ["nothing to carry", { video: false, audio: false }], ["a rate the microphone lacks", { audio: { sample_rate: 44100 } }],
        ["an overlay it lacks", { video: { osd_enabled: true } }], ["an unknown key", { quality: 1 }], ["a wrong usage", { stream_usage: "Internal" }], ["an unknown hint", { video: { fps: 1 } }],
        ["a frame rate of 0", { video: { max_frame_rate: 0 } }], ["talkback without an offer", { sdp: undefined, talkback: true }],
        ["an offer that sends video", { sdp: SDP.replace("recvonly", "sendonly"), video: {} }], ["an ICE server without a URL", { ice_servers: [{ username: "u" }] }],
    ];
    for (const [name, args] of refused) await step(`refused, ${name}`, play(args));
    await step("a watermark", play({ video: { watermark_enabled: true, max_frame_rate: 15, max_bit_rate: 3_000_000 }, audio: { channel_count: 1, sample_rate: 16000 } }));

    await camera.call("set", AV_STREAMS, { softLivestreamPrivacyModeEnabled: true });
    await camera.call("refuse", { ProvideOffer: { status: Status.InvalidInState }, CaptureSnapshot: { status: Status.InvalidInState } });
    await quiet();
    await step("privacy for a session", play());
    await step("privacy for a picture", ["camera_snapshot", {}]);
    await camera.call("set", AV_STREAMS, { softLivestreamPrivacyModeEnabled: false });
    await camera.call("refuse", {});
    await quiet();

    const picture = await step("a picture", ["camera_snapshot", { resolution: { width: 320 } }]);
    await step("the same again", ["camera_snapshot", { resolution: { width: 320 } }]);
    await step("a larger one", ["camera_snapshot", {}]);
    await camera.call("picture", 60_000);
    await step("one of 60 kB", ["camera_snapshot", {}]);
    await step("one that is too large to want", ["camera_snapshot", { max_resolution: { width: 100, height: 100 } }]);
    await step("one in HEIC", ["camera_snapshot", { codec: "HEIC" }]);
    await step("a snapshot stream is released", free("snapshot", picture?.stream_id ?? 0));

    const raw = (command_name, payload) => ["send_webrtc_provider_command", { command_name, payload }];
    const offered = await step("an offer of one's own", raw("ProvideOffer", { webRtcSessionId: null, sdp: SDP, streamUsage: 3, videoStreams: [1], ice_servers: [{ urls: "stun:stun.example.org" }] }));
    const [id] = Object.values(offered ?? {});
    await step("its candidates", raw("provide_ice_candidates", { webrtc_session_id: id, ice_candidates: [CANDIDATE] }));
    await step("its end", ["device_command", { cluster_id: WEBRTC_PROVIDER, command_name: "EndSession", payload: { webRtcSessionId: id, reason: 2 } }]);
    await step("no command", raw("EndSession", { webRtcSessionId: id }));
    await step("at last", show);
}
