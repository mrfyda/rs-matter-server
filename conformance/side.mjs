// One server with a device of its own, and what the server and the device answer for every sample.
import { parseBigIntAwareJson, toBigIntAwareJson } from "@matter-server/ws-client";
import { fork, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdirSync, openSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import WebSocket from "ws";
import { commissionCamera, observeCamera } from "./cameras.mjs";
import { observeRequests } from "./requests.mjs";
import { byName, byTag, clusters, render, toJson, toTlv } from "./samples.mjs";
import { Status } from "@matter/main/types";

const TIMED_MS = 5000;
const ANSWER_MS = 60000;
const QUIET_MS = 2000;
const SWITCH = 59, INITIAL_PRESS = 1;
const ON_OFF = 6, ON_TIME = 0x4001;
const WEBRTC_PROVIDER = 1363;

export async function startDevice(name, port, { dir, networkInterface }) {
    const child = fork(new URL(`${name}.mjs`, import.meta.url), [port, `${dir}/${name}`, networkInterface], { stdio: ["ignore", openSync(`${dir}/${name}.log`, "w"), openSync(`${dir}/${name}.log`, "a"), "ipc"] });
    process.on("exit", () => child.kill("SIGKILL"));
    const waiting = new Map();
    let last = 0;
    const [ready] = await Promise.race([once(child, "message"), once(child, "exit")]);
    if (!ready?.ready) throw new Error(`the device did not start, see ${dir}/${name}.log`);
    child.on("message", ({ id, result }) => waiting.get(id)(result));
    const call = (operation, ...args) => new Promise(resolve => {
        waiting.set(++last, resolve);
        child.send({ id: last, operation, args });
    });
    return { call, stop: () => child.kill("SIGKILL") };
}

async function connect(url, attempts = 120) {
    for (; ; attempts--) {
        const socket = new WebSocket(url, { maxPayload: 1 << 28 });
        try {
            await once(socket, "open");
            return socket;
        } catch (error) {
            if (!attempts) throw error;
            await sleep(250);
        }
    }
}

export async function startServer({ command, args, wsPort, dir }) {
    const log = openSync(`${dir}/server.log`, "w");
    const child = spawn(command, args, { stdio: ["ignore", log, log] });
    process.on("exit", () => child.kill("SIGKILL"));
    child.on("error", error => { throw error; });
    return { connect: () => startClient(wsPort, dir), stop: () => child.kill("SIGKILL") };
}

const nodeOf = ({ data }) => (Array.isArray(data) ? data[0] : data?.node_id);

/** A client that sees the events of all nodes but `ignored`. */
async function startClient(wsPort, dir) {
    const socket = await connect(`ws://127.0.0.1:${wsPort}/ws`);
    const waiting = new Map(), events = [], client = { events, ignored: undefined };
    let last = 0;
    socket.on("message", data => {
        const message = parseBigIntAwareJson(data.toString());
        if (message.message_id !== undefined) waiting.get(message.message_id)?.(message);
        else if (message.event && (client.ignored === undefined || nodeOf(message) !== client.ignored)) events.push(message);
    });
    client.call = async (command, args = {}) => {
        const message_id = String(++last);
        const answer = await new Promise(resolve => {
            const timer = setTimeout(() => resolve({ error_code: "none", details: `no answer in ${ANSWER_MS} ms` }), ANSWER_MS);
            waiting.set(message_id, message => { clearTimeout(timer); resolve(message); });
            socket.send(toBigIntAwareJson({ message_id, command, args }));
        });
        const { error_code: error, details, status, cluster_status, reason } = answer;
        return error === undefined ? { result: answer.result } : { error, details, status, cluster_status, reason };
    };
    const lost = () => { throw new Error(`the server closed the connection, see ${dir}/server.log`); };
    socket.on("close", lost);
    client.close = () => {
        socket.off("close", lost);
        socket.terminate();
    };
    return client;
}

export async function observe(side) {
    mkdirSync(side.dir, { recursive: true });
    const started = Date.now();
    const progress = what => console.log(`${((Date.now() - started) / 1000).toFixed(1).padStart(6)} s  ${side.name}: ${what}`);
    const [device, camera] = await Promise.all([startDevice("device", side.port, side), startDevice("camera", side.cameraPort, side)]);
    let running, server, viewer;
    try {
        running = await startServer(side);
        server = await running.connect();
        await server.call("start_listening");
        const seen = new Map();
        const failed = async (what, command, args) => {
            const { error, reason, details } = await server.call(command, args);
            seen.set(`failure of ${what}`, { value: { error, reason }, details });
        };
        await failed("a code that cannot be decoded", "commission_with_code", { code: "nonsense" });
        // Without a limit the reference goes on looking for another device for three minutes.
        await failed("a wrong passcode", "commission_on_network", { setup_pin_code: 20202022, discovery_timeout_s: 5, ...side.find });
        await failed("a device that is not there", "commission_on_network", { setup_pin_code: 20202021, filter_type: 2, filter: 1, discovery_timeout_s: 3 });
        const commissioned = await server.call("commission_on_network", { setup_pin_code: 20202021, ...side.find });
        if (commissioned.error !== undefined) throw new Error(`${side.name} cannot commission the device: ${toBigIntAwareJson(commissioned)}`);
        const node_id = commissioned.result.node_id;
        viewer = await running.connect();
        await viewer.call("start_listening");
        const camera_id = await commissionCamera(side, viewer);
        [server.ignored, viewer.ignored] = [camera_id, node_id];
        progress("commissioned");
        const cameraUsed = observeCamera(viewer, camera, camera_id, seen).then(() => progress("camera used"));
        cameraUsed.catch(() => {});

        const { events } = server;
        const quiet = async () => {
            for (let count = -1, idle = 0; idle < QUIET_MS; count = events.length) {
                await sleep(100);
                idle = events.length === count ? idle + 100 : 0;
            }
        };

        const readAttributes = async variant => {
            const { attributes, endpoint_parents } = (await server.call("get_node", { node_id })).result;
            seen.set(`endpoint parents ${variant}`, { value: endpoint_parents, model: { 1: 0 } });
            for (const cluster of clusters) for (const { id, name, value } of cluster.attributes) {
                seen.set(`attribute ${cluster.name}.${name} ${variant}`, { value: attributes[`1/${cluster.id}/${id}`], model: toJson(value[variant], byTag, false) });
            }
        };
        await readAttributes("full");
        progress("attributes read");

        const start = events.length;
        await device.call("use", "sparse");
        await quiet();
        const updates = new Map(events.slice(start).filter(e => e.event === "attribute_updated").map(e => [e.data[1], e.data[2]]));
        for (const cluster of clusters) for (const { id, name, value } of cluster.attributes) {
            const model = toJson(value.sparse, byTag, false);
            if (!isDeepStrictEqual(model, toJson(value.full, byTag, false))) seen.set(`update ${cluster.name}.${name}`, { value: updates.get(`1/${cluster.id}/${id}`), model });
        }
        await readAttributes("sparse");
        progress("attributes updated");

        const exchange = async (key, command, args, sent, answered, { timed, large }) => {
            const { result, error, details } = await server.call(command, { node_id, ...args });
            const [received, ...more] = await device.call("take");
            if (more.length) throw new Error(`${side.name} sent ${key} ${more.length + 1} times`);
            seen.set(`${key} sent`, { value: received?.text, model: sent, details });
            seen.set(`${key} answer`, { value: error === undefined ? { result } : { error }, model: { result: answered }, details });
            if (received && timed) seen.set(`${key} timed`, { value: received.timed, model: true });
            if (received && large) seen.set(`${key} large`, { value: received.large, model: true });
        };
        const timedRequest = variant => variant === "sparse" && { timed_request_timeout_ms: TIMED_MS };
        for (const variant of ["full", "sparse"]) {
            await device.call("use", variant);
            for (const cluster of clusters) for (const command of cluster.commands) {
                const request = command.request[variant];
                const response = command.response ? toJson(command.response[variant], byName, false) : null;
                await exchange(`command ${cluster.name}.${command.name} ${variant}`, "device_command", {
                    endpoint_id: 1, cluster_id: cluster.id, command_name: command.wireName, payload: toJson(request, byName, true), ...timedRequest(variant),
                }, render(toTlv(request)), response, command);
            }
        }
        progress("commands sent");

        for (const cluster of clusters) for (const attribute of cluster.attributes) if (attribute.writable) {
            const { id, name, value } = attribute;
            const write = (kind, variant, json) => exchange(`write ${cluster.name}.${name} ${kind}`, "write_attribute", {
                attribute_path: `1/${cluster.id}/${id}`, value: json, ...timedRequest(variant),
            }, render(toTlv(value[variant])), [{ Path: { EndpointId: 1, ClusterId: cluster.id, AttributeId: id }, Status: 0 }], attribute);
            for (const variant of ["full", "sparse"]) await write(variant, variant, toJson(value[variant], byTag, false));
            const named = toJson(value.sparse, byName, true);
            if (!isDeepStrictEqual(named, toJson(value.sparse, byTag, false))) await write("named", "sparse", named);
        }
        progress("attributes written");

        await observeRequests(server, device, node_id, seen);
        progress("requests of schemas 14 and 15 sent");

        const refused = async (key, status, command, args) => {
            await device.call("refuse", ...status);
            const { result, error, details, status: answered, cluster_status } = await server.call(command, { node_id, ...args });
            seen.set(key, { value: error === undefined ? { result } : { error, status: answered, cluster_status }, details });
        };
        const failures = Object.entries(Status).filter(([, status]) => typeof status === "number" && status !== Status.Success);
        for (const [name, ...status] of [...failures, ["cluster status 2", Status.Failure, 2]]) {
            await refused(`refusal of a command, ${name}`, status, "device_command", { endpoint_id: 1, cluster_id: ON_OFF, command_name: "On", payload: {} });
            await refused(`refusal of a write, ${name}`, status, "write_attribute", { attribute_path: `1/${ON_OFF}/${ON_TIME}`, value: 1 });
        }
        const { details } = await server.call("device_command", {
            node_id, endpoint_id: 1, cluster_id: WEBRTC_PROVIDER, command_name: "ProvideOffer",
            payload: { webRTCSessionID: null, sdp: "x".repeat(4000), streamUsage: 3, originatingEndpointID: 1 },
        });
        seen.set("check a command too large for a datagram arrives", { value: (await device.call("take")).length === 1, model: true, details });
        progress("failures seen");

        const raised = async (...event) => {
            const start = events.length;
            await device.call("raise", ...event);
            await quiet();
            if (!event.length) {
                await device.call("report");
                await quiet();
            }
            return new Map(events.slice(start).filter(e => e.event === "node_event" && e.data.endpoint_id === 1).map(e => [`${e.data.cluster_id}/${e.data.event_id}`, e.data]));
        };
        await quiet();
        seen.set("check events are reported at once", { value: (await raised(SWITCH, INITIAL_PRESS)).size, model: 1 });
        for (const variant of ["full", "sparse"]) {
            await device.call("use", variant);
            const reported = await raised();
            for (const cluster of clusters) for (const { id, name, value } of cluster.events) {
                const event = reported.get(`${cluster.id}/${id}`);
                for (const part of ["data", "priority", "timestamp", "timestamp_type"]) {
                    seen.set(`event ${cluster.name}.${name} ${variant} ${part}`, { value: event?.[part], ...(part === "data" && { model: toJson(value[variant], byName, false), tagged: toJson(value[variant], byTag, false) }) });
                }
            }
        }
        progress("events raised");

        await cameraUsed;

        const { result: window, details: refusal } = await server.call("open_commissioning_window", { node_id, timeout: 180 });
        const { discriminator, vendor_id, product_id, commissioning_timeout } = window ?? {};
        seen.set("window opened", { value: { vendor_id, product_id, commissioning_timeout, discriminator: discriminator >= 0 && discriminator < 4096 }, details: refusal });
        return seen;
    } finally {
        server?.close();
        viewer?.close();
        running?.stop();
        device.stop();
        camera.stop();
    }
}
