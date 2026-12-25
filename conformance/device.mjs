// A device whose endpoint 1 has every cluster of the Matter model. It answers with samples and keeps what it is sent.
// usage (forked by run.mjs): device.mjs <port> <storage-dir> <interface>
import { clusters, render, toTlv } from "./samples.mjs";
import { Endpoint, Environment, Logger, ServerNode, VendorId } from "@matter/main";
import { DescriptorServer } from "@matter/main/behaviors/descriptor";
import { MutableEndpoint } from "@matter/main/node";
import { AccessControl } from "@matter/main/protocol";
import { ArraySchema, StatusResponseError, TlvAny, TlvType } from "@matter/main/types";

const [port, storage, networkInterface] = process.argv.slice(2);
Environment.default.vars.set("storage.path", storage);
Environment.default.vars.set("mdns.networkInterface", networkInterface);
Logger.level = process.env.CONFORMANCE_LOG ?? "error";

const node = await ServerNode.create({
    id: "conformance", network: { port: +port, tcp: true }, commissioning: { passcode: 20202021, discriminator: +port % 4096 },
    productDescription: { name: "Conformance" },
    basicInformation: { vendorId: VendorId(0xfff1), productId: 0x8000, vendorName: "Conformance", productName: "Conformance", serialNumber: "conformance", uniqueId: "conformance" },
});
const endpoint = new Endpoint(MutableEndpoint({ name: "Conformance", deviceType: 0xfff10001, deviceRevision: 1, behaviors: { descriptor: DescriptorServer } }), { id: "conformance", number: 1 });
await node.add(endpoint);

/** matter.js appends to a list only if its schema is an ArraySchema, which does not take null. */
class List extends ArraySchema {
    constructor() { super(TlvAny); }
    encodeTlvInternal(writer, value, tag, options) {
        return value === null ? writer.writeTag({ type: TlvType.Null }, tag) : super.encodeTlvInternal(writer, value, tag, options);
    }
    decodeTlvInternalValue(reader, typeLength) {
        return typeLength.type === TlvType.Null ? null : super.decodeTlvInternalValue(reader, typeLength);
    }
}
const TlvList = new List();
const isList = attribute => attribute.value.full.type === "array";
const renderAttribute = (attribute, value) =>
    isList(attribute) ? (value === null ? "null" : `[${value.map(render).join(", ")}]`) : render(value);
const attributeValue = (attribute, variant) => {
    const node = attribute.value[variant];
    if (!isList(attribute)) return toTlv(node);
    return node.type === "null" ? null : node.items.map(item => toTlv(item));
};

const transport = session => ({ timed: !!session.timed, large: !!session.largeMessage });
let received = [];
let refusal;
const refuse = () => {
    if (!refusal) return;
    const [status, clusterStatus] = refusal;
    refusal = undefined;
    throw new StatusResponseError("refused", status, clusterStatus);
};
let variant = "full";
let version = 1;

const collection = items => Object.assign(Object.fromEntries(items.map(item => [item.id, item])), { [Symbol.iterator]: () => items[Symbol.iterator]() });
const limitsOf = model => ({ ...AccessControl(model).limits, timed: false, fabricScoped: false, fabricSensitive: false, largeMessage: false });

function protocolOf(cluster) {
    const { id, name, attributes, commands, events } = cluster;
    const states = Object.fromEntries(["full", "sparse"].map(variant => [variant, Object.fromEntries(attributes.map(a => [a.id, attributeValue(a, variant)]))]));
    return {
        type: {
            id, name, wildcardPathFlags: 0,
            attributes: collection(attributes.map(a => ({ id: a.id, name: a.name, wildcardPathFlags: 0, limits: limitsOf(a.model), tlv: isList(a) ? TlvList : TlvAny }))),
            events: collection(events.map(e => ({ id: e.id, name: e.name, limits: limitsOf(e.model), tlv: TlvAny }))),
            commands: collection(commands.map(c => ({ id: c.id, name: c.name, limits: limitsOf(c.model), requestTlv: TlvAny, responseTlv: TlvAny, responseId: c.responseId ?? c.id }))),
        },
        get version() { return version; },
        location: { path: endpoint.path, endpoint: 1, cluster: id },
        readState: () => states[variant],
        openForWrite: async session => new Proxy(states[variant], {
            set(state, key, value) {
                refuse();
                const attribute = attributes.find(a => a.id === +key);
                received.push({ ...transport(session), text: () => renderAttribute(attribute, value) });
                state[key] = value;
                setImmediate(() => node.protocol.attrsChanged.emit(1, id, [+key], ++version));
                return true;
            },
        }),
        commands: Object.fromEntries(commands.map(c => [c.id, (request, session) => {
            refuse();
            received.push({ ...transport(session), text: () => (request === undefined ? "none" : render(request)) });
            return c.response ? toTlv(c.response[variant]) : [];
        }])),
    };
}

const protocol = node.protocol[1];
const own = [...protocol];
const synthetic = clusters.map(protocolOf);
for (const cluster of synthetic) protocol[cluster.type.id] = cluster;
protocol[Symbol.iterator] = () => [...own, ...synthetic][Symbol.iterator]();

const DESCRIPTOR = 29, SERVER_LIST = 1;
const descriptor = protocol[DESCRIPTOR];
const readDescriptor = descriptor.readState.bind(descriptor);
descriptor.readState = session => {
    const state = readDescriptor(session);
    return Object.fromEntries([...descriptor.type.attributes].map(({ id }) => [id, id === SERVER_LIST ? [DESCRIPTOR, ...clusters.map(c => c.id)] : state[id]]));
};

await node.start();

const EVENT_TIME = 1700000000000;
const operations = {
    take() {
        const taken = received.map(({ timed, large, text }) => ({ timed, large, text: text() }));
        received = [];
        return taken;
    },
    refuse(...status) { refusal = status; },
    use(name) {
        variant = name;
        operations.report();
    },
    report() {
        version++;
        for (const { type } of synthetic) node.protocol.attrsChanged.emit(1, type.id, [...type.attributes].map(a => a.id), version);
    },
    async raise(clusterId, eventId) {
        for (const { id, events } of clusters) for (const event of events) if (clusterId === undefined || (id === clusterId && event.id === eventId)) {
            await node.protocol.eventHandler.add({ endpointId: 1, clusterId: id, eventId: event.id, epochTimestamp: EVENT_TIME, priority: 1, payload: toTlv(event.value[variant]) });
        }
    },
};
process.on("message", async ({ id, operation, args = [] }) => process.send({ id, result: await operations[operation](...args) }));
process.on("disconnect", () => process.exit(0));
process.send({ ready: true });
