// The commands of schemas 14 and 15 that are not about cameras: what the device receives, and what the client gets.
import { Status } from "@matter/main/types";

const ON_OFF = 6, ON_TIME = 0x4001, LEVEL = 8, THERMOSTAT = 513, PRESETS = 80, SWITCH = 59, WEBRTC_PROVIDER = 1363;
const GROUP = "18446744073709486081";
const PRESET = [{ 0: null, 1: 1, 3: 2600, 4: 2000, 5: false }];

export async function observeRequests(server, device, node_id, seen) {
    const request = async (name, command, args, ...refusal) => {
        if (refusal.length) await device.call("refuse", ...refusal);
        const { result, error, details, status } = await server.call(command, args);
        if (result?.data_versions) result.data_versions = Object.keys(result.data_versions);
        seen.set(`request ${name} answer`, { value: error === undefined ? { result } : { error, status }, details });
        seen.set(`request ${name} sent`, { value: (await device.call("take")).map(({ text, timed }) => ({ text, timed })) });
    };
    const codes = { "a QR code": "MT:Y.K9042C00KA0648G00", "a manual code": "34970112332", "a long manual code": "749701123365521327694", "a wrong checksum": "34970112333", "no code": "hello", "an empty QR code": "MT:" };
    for (const [name, code] of Object.entries(codes)) await request(`to decode ${name}`, "parse_onboarding_payload", { code });

    await device.call("use", "full");
    const read = (name, args) => request(`to read ${name}`, "read", { node_id, ...args });
    await read("an attribute", { attribute_paths: [`1/${ON_OFF}/${ON_TIME}`] });
    await read("a cluster", { attribute_paths: [`1/${LEVEL}/*`], fabric_filtered: false });
    await read("what is not there", { attribute_paths: [`1/${ON_OFF}/9999`, `9/${ON_OFF}/0`, `1/${ON_OFF}/${ON_TIME}`], event_paths: [{ path: `1/${SWITCH}/77` }] });
    await read("nothing", {});
    await read("a wrong path", { attribute_paths: ["1/6"] });
    await read("events from a number without a path", { attribute_paths: ["1/6/0"], event_min: 1 });

    const batch = (name, commands, more, ...refusal) => request(`for ${name}`, "batched_device_commands", { node_id, commands, ...more }, ...refusal);
    const on = { endpoint_id: 1, cluster_id: ON_OFF, command_name: "On", payload: {} };
    const level = { endpoint_id: 1, cluster_id: LEVEL, command_name: "MoveToLevel", payload: { level: 5, transitionTime: 1, optionsMask: 0, optionsOverride: 0 } };
    await batch("two commands", [on, level]);
    await batch("a timed batch", [on, level], { timed_request_timeout_ms: 5000 });
    await batch("a batch of one", [level]);
    await batch("a batch that is refused in part", [on, level], {}, Status.Failure, 3);
    await batch("an empty batch", []);
    await batch("a batch with a camera", [on, { endpoint_id: 1, cluster_id: WEBRTC_PROVIDER, command_name: "EndSession", payload: { webRtcSessionId: 1, reason: 2 } }]);
    await batch("a batch with an unknown command", [on, { ...on, command_name: "Fly" }]);

    const write = (name, args, ...refusal) => request(`to write ${name}`, "write_attribute", { node_id, ...args }, ...refusal);
    await write("on every endpoint", { attribute_path: `*/${ON_OFF}/${ON_TIME}`, value: 7 });
    await write("to a group", { node_id: GROUP, attribute_path: `*/${ON_OFF}/${ON_TIME}`, value: 7 });
    await write("to a group's endpoint", { node_id: GROUP, attribute_path: `1/${ON_OFF}/${ON_TIME}`, value: 7 });
    await request("for a command to a group", "device_command", { ...on, node_id: GROUP, endpoint_id: null });
    await request("for a command to a group's endpoint", "device_command", { ...on, node_id: GROUP });

    const atomic = (name, args) => request(`for an atomic write ${name}`, "write_atomic_attribute", { node_id, attribute_path: `1/${THERMOSTAT}/${PRESETS}`, value: PRESET, ...args });
    await atomic("without a version", {});
    await atomic("of another attribute", { attribute_path: `1/${ON_OFF}/${ON_TIME}`, value: 1, skip_data_version_check: true });
    await atomic("that is refused", { skip_data_version_check: true });

    await request("to subscribe", "subscribe", { node_id, attribute_paths: ["1/6/0"], min_interval: 0, max_interval: 60 });
    await request("to stop the server's subscription", "disable_auto_subscription", { node_id });
}
