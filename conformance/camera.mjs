// A camera that keeps its streams and sessions, answers offers, and can be told to refuse. It also keeps what it is sent.
// usage (forked by side.mjs): camera.mjs <port> <storage-dir> <interface>
import { Endpoint, Environment, Logger, ServerNode, VendorId } from "@matter/main";
import { CameraAvStreamManagementServer } from "@matter/main/behaviors/camera-av-stream-management";
import { WebRtcTransportProviderServer } from "@matter/main/behaviors/web-rtc-transport-provider";
import { WebRtcTransportRequestorClient } from "@matter/main/behaviors/web-rtc-transport-requestor";
import { CameraDevice } from "@matter/main/devices/camera";
import { PeerAddress } from "@matter/main/protocol";
import { Status, StatusResponseError } from "@matter/main/types";

const [port, storage, networkInterface] = process.argv.slice(2);
Environment.default.vars.set("storage.path", storage);
Environment.default.vars.set("mdns.networkInterface", networkInterface);
Logger.level = process.env.CONFORMANCE_LOG ?? "error";

let asked = [];
/** By command: `{ status, over, times }`. Refuses while there are `over` streams or more, or for a size over `over`. */
let rules = {};
let pictureBytes = 100;
let nextId = 1;
const plain = value => JSON.parse(JSON.stringify(value, (_, v) => (typeof v === "bigint" ? Number(v) : v)));
const copy = value => (Array.isArray(value) ? value.map(copy) : value && typeof value === "object" ? Object.fromEntries(Object.entries(value).map(([key, v]) => [key, copy(v)])) : value);
const receive = (command, request, state) => {
    asked.push([command, plain(request)]);
    const rule = rules[command];
    if (!rule || rule.times === 0) return;
    if (rule.streams !== undefined && state.allocatedVideoStreams.length < rule.streams) return;
    if (rule.width !== undefined && request.maxResolution.width <= rule.width) return;
    if (rule.times) rule.times--;
    throw new StatusResponseError("refused", rule.status);
};
const without = (list, matches) => {
    if (!list.some(matches)) throw new StatusResponseError("unknown", Status.NotFound);
    return list.filter(entry => !matches(entry));
};

class Streams extends CameraAvStreamManagementServer.with("Video", "Audio", "Snapshot", "Privacy", "Watermark") {
    videoStreamAllocate(request) {
        receive("VideoStreamAllocate", request, this.state);
        const videoStreamId = nextId++;
        this.state.allocatedVideoStreams = [...this.state.allocatedVideoStreams, { ...request, videoStreamId, referenceCount: 0 }];
        return { videoStreamId };
    }
    videoStreamDeallocate(request) {
        receive("VideoStreamDeallocate", request, this.state);
        if (this.state.allocatedVideoStreams.some(s => s.videoStreamId === request.videoStreamId && s.referenceCount)) throw new StatusResponseError("in use", Status.InvalidInState);
        this.state.allocatedVideoStreams = without([...this.state.allocatedVideoStreams], s => s.videoStreamId === request.videoStreamId);
    }
    videoStreamModify() {}
    audioStreamAllocate(request) {
        receive("AudioStreamAllocate", request, this.state);
        const audioStreamId = nextId++;
        this.state.allocatedAudioStreams = [...this.state.allocatedAudioStreams, { ...request, audioStreamId, referenceCount: 0 }];
        return { audioStreamId };
    }
    audioStreamDeallocate(request) {
        receive("AudioStreamDeallocate", request, this.state);
        this.state.allocatedAudioStreams = without([...this.state.allocatedAudioStreams], s => s.audioStreamId === request.audioStreamId);
    }
    snapshotStreamAllocate(request) {
        receive("SnapshotStreamAllocate", request, this.state);
        const { maxFrameRate: frameRate, ...rest } = request;
        const encoded = request.maxResolution.width > 640;
        const snapshotStreamId = nextId++;
        this.state.allocatedSnapshotStreams = [...this.state.allocatedSnapshotStreams, { ...rest, frameRate, snapshotStreamId, referenceCount: 0, encodedPixels: encoded, hardwareEncoder: encoded }];
        return { snapshotStreamId };
    }
    snapshotStreamDeallocate(request) {
        receive("SnapshotStreamDeallocate", request, this.state);
        this.state.allocatedSnapshotStreams = without([...this.state.allocatedSnapshotStreams], s => s.snapshotStreamId === request.snapshotStreamId);
    }
    snapshotStreamModify() {}
    setStreamPriorities() {}
    captureSnapshot(request) {
        receive("CaptureSnapshot", request, this.state);
        const stream = this.state.allocatedSnapshotStreams.find(s => s.snapshotStreamId === request.snapshotStreamId);
        if (!stream) throw new StatusResponseError("unknown", Status.NotFound);
        return { data: new Uint8Array(pictureBytes).fill(7), imageCodec: stream.imageCodec, resolution: request.requestedResolution };
    }
}

/** What the camera sends back, after its response. */
const signal = async ({ peerNodeId, peerEndpointId, fabricIndex }, command, fields) => {
    const peer = await node.peers.forAddress(PeerAddress({ fabricIndex, nodeId: peerNodeId }));
    const endpoint = peer.endpoints.require(peerEndpointId);
    endpoint.behaviors.require(WebRtcTransportRequestorClient);
    await endpoint.commandsOf(WebRtcTransportRequestorClient)[command](fields);
};
const later = work => setTimeout(async () => { try { await work(); } catch (error) { console.error(error); } }, 50);

class Provider extends WebRtcTransportProviderServer {
    #open(request) {
        const id = nextId++;
        const session = {
            id, peerNodeId: this.context.session.peerNodeId, peerEndpointId: request.originatingEndpointId, streamUsage: request.streamUsage,
            videoStreams: request.videoStreams, audioStreams: request.audioStreams, metadataEnabled: request.metadataEnabled ?? false, fabricIndex: this.context.session.associatedFabric.fabricIndex,
        };
        this.state.currentSessions = [...this.state.currentSessions, session];
        later(() => count(session, 1));
        return session;
    }
    solicitOffer(request) {
        receive("SolicitOffer", request, this.state);
        const session = this.#open(request);
        later(() => signal(session, "offer", { webRtcSessionId: session.id, sdp: "v=0\r\n", iceServers: [{ urls: ["stun:camera.example.org"], username: "u" }] }));
        return { webRtcSessionId: session.id, deferredOffer: false };
    }
    provideOffer(request) {
        receive("ProvideOffer", request, this.state);
        if (request.webRtcSessionId !== null) return { webRtcSessionId: request.webRtcSessionId };
        const session = this.#open(request);
        // Some cameras answer sendrecv to anything.
        const sdp = request.sdp.replaceAll(/a=(sendrecv|recvonly|sendonly|inactive)/g, "a=sendrecv");
        later(async () => {
            await signal(session, "answer", { webRtcSessionId: session.id, sdp });
            await signal(session, "iceCandidates", { webRtcSessionId: session.id, iceCandidates: [{ candidate: "candidate:1", sdpMid: null, sdpmLineIndex: 0 }] });
        });
        return { webRtcSessionId: session.id };
    }
    provideAnswer(request) { receive("ProvideAnswer", request, this.state); }
    provideIceCandidates(request) { receive("ProvideIceCandidates", request, this.state); }
    endSession(request) {
        receive("EndSession", request, this.state);
        const session = this.state.currentSessions.find(s => s.id === request.webRtcSessionId);
        const ended = session && copy(session);
        this.state.currentSessions = without([...this.state.currentSessions], s => s.id === request.webRtcSessionId);
        later(() => count(ended, -1));
    }
}

const size = (width, height) => ({ width, height });
const node = await ServerNode.create({
    id: "camera", network: { port: +port, tcp: true }, commissioning: { passcode: 20202021, discriminator: +port % 4096 },
    productDescription: { name: "Camera" },
    basicInformation: { vendorId: VendorId(0xfff1), productId: 0x8001, vendorName: "Conformance", productName: "Camera", serialNumber: "camera", uniqueId: "camera" },
});
const camera = new Endpoint(CameraDevice.with(Streams, Provider), {
    id: "camera", number: 1,
    cameraAvStreamManagement: {
        maxConcurrentEncoders: 2, maxEncodedPixelRate: 1920 * 1080 * 60, maxNetworkBandwidth: 128_000_000, maxContentBufferSize: 1_000_000,
        videoSensorParams: { sensorWidth: 1920, sensorHeight: 1080, maxFps: 60 }, minViewportResolution: size(640, 360),
        rateDistortionTradeOffPoints: [
            { codec: 0, resolution: size(640, 360), minBitRate: 500_000 }, { codec: 0, resolution: size(1920, 1080), minBitRate: 2_000_000 },
            { codec: 1, resolution: size(1920, 1080), minBitRate: 1_000_000 },
        ],
        microphoneCapabilities: { maxNumberOfChannels: 2, supportedCodecs: [0], supportedSampleRates: [16000, 48000], supportedBitDepths: [16, 24] },
        twoWayTalkSupport: 1,
        snapshotCapabilities: [
            { resolution: size(1920, 1080), maxFrameRate: 1, imageCodec: 0, requiresEncodedPixels: true, requiresHardwareEncoder: true },
            { resolution: size(640, 360), maxFrameRate: 1, imageCodec: 0, requiresEncodedPixels: false },
        ],
        currentFrameRate: 30, supportedStreamUsages: [3, 1], streamUsagePriorities: [3, 1],
        allocatedVideoStreams: [], allocatedAudioStreams: [], allocatedSnapshotStreams: [],
        softRecordingPrivacyModeEnabled: false, softLivestreamPrivacyModeEnabled: false,
        microphoneMuted: false, microphoneVolumeLevel: 100, microphoneMaxLevel: 254, microphoneMinLevel: 0,
        viewport: { x1: 0, y1: 0, x2: 1920, y2: 1080 },
    },
    webRtcTransportProvider: { currentSessions: [] },
});
await node.add(camera);
const count = (session, by) => camera.act(agent => {
    const { state } = agent.get(Streams);
    const uses = (ids, id) => (ids?.includes(id) ? by : 0);
    state.allocatedVideoStreams = state.allocatedVideoStreams.map(s => ({ ...copy(s), referenceCount: s.referenceCount + uses(session.videoStreams, s.videoStreamId) }));
    state.allocatedAudioStreams = state.allocatedAudioStreams.map(s => ({ ...copy(s), referenceCount: s.referenceCount + uses(session.audioStreams, s.audioStreamId) }));
});
await node.start();

const operations = {
    take() {
        const taken = asked;
        asked = [];
        return taken;
    },
    refuse(all) { rules = all; },
    picture(bytes) { pictureBytes = bytes; },
    set: (cluster, state) => camera.set({ [cluster]: state }),
    /** End a session as the camera would, or lose it. */
    async end(id, says) {
        const session = copy(camera.stateOf(Provider).currentSessions.find(s => s.id === id));
        if (says) await signal(session, "end", { webRtcSessionId: id, reason: 9 });
        await camera.act(agent => {
            const { state } = agent.get(Provider);
            state.currentSessions = state.currentSessions.filter(s => s.id !== id).map(copy);
        });
        await count(session, -1);
    },
};
process.on("message", async ({ id, operation, args = [] }) => process.send({ id, result: await operations[operation](...args) }));
process.on("disconnect", () => process.exit(0));
process.send({ ready: true });
