// Sample values for every element of the Matter model, as TLV and as the JSON a client sends.
// The reference adds vendor clusters to the model, which has to happen before anything uses it.
import "@matter-server/custom-clusters";
import { matterNameToWireField, toChipName } from "@matter-server/ws-client";
import { AttributeModel, CommandModel, EventModel, Matter, Metatype } from "@matter/main/model";
import { AccessControl } from "@matter/main/protocol";
import { ModelBounds, TlvType } from "@matter/main/types";

const FABRIC_INDEX = 1;
const EVENT_LIST = 0xfffa;
const BIG = 2n ** 60n + 1n;
const LARGE = { int8: -100, int16: -30000, int32: -2000000000, int64: -BIG, uint8: 200, uint16: 60000, uint24: 16000000, uint32: 4000000000, uint64: BIG };
const KNOWN_TYPES = {
    "epoch-s": 3000000000, "epoch-us": 2n ** 53n + 1n,
    "fabric-idx": FABRIC_INDEX, "vendor-id": 0xfff1, "cluster-id": 0xfff1fc01, "attrib-id": 0xfff10001,
    "command-id": 0xfff10002, "event-id": 0xfff10003, "devtype-id": 0xfff10004, "node-id": 0x0123456789abcdefn,
};
// With these a device may not have events that it has without them.
const FEATURES_OFF = { Switch: ["AS"], Thermostat: ["LTNE"] };
const BYTES = [0xff, 0x00, 0x80, 0x7f];
const TEXT = 'é"☃';

const clamp = (value, { min, max } = {}) => (min !== undefined && value < min ? min : max !== undefined && value > max ? max : value);

function integer(model, full) {
    const types = [];
    for (let type = model; type; type = type.base) types.push(type);
    const known = types.find(type => type.name in KNOWN_TYPES);
    if (known) return KNOWN_TYPES[known.name];
    return types.reduce((value, type) => clamp(value, ModelBounds.createNumberBounds(type) ?? ModelBounds.NumericRanges[type.name]), full ? LARGE[model.metabase.name] : 1);
}

const LENGTHS = Array.from({ length: 1025 }, (_, n) => n);
function length(model, preferred) {
    const { effectiveConstraint } = model;
    const fits = n => effectiveConstraint.test(n);
    return [preferred, ...LENGTHS].find(fits) ?? preferred;
}

function text(size) {
    const bytes = Buffer.byteLength(TEXT);
    return size < bytes ? "x".repeat(size) : TEXT + "x".repeat(size - bytes);
}

function bits(model, cluster, full) {
    let value = 0;
    for (const { name, constraint } of cluster.scope.membersOf(model)) {
        if (model.name === "FeatureMap" && FEATURES_OFF[cluster.name]?.includes(name)) continue;
        const [min, max] = constraint.value !== undefined ? [constraint.value, constraint.value] : [constraint.min, constraint.max];
        for (let bit = min; bit <= max; bit++) value += 2 ** bit;
        if (!full) break;
    }
    return value;
}

function choice(model, cluster, full) {
    const ids = cluster.scope.membersOf(model).map(member => member.id).filter(id => id !== undefined);
    return ids.length ? (full ? Math.max : Math.min)(...ids) : +full;
}

/** A value of `model`: `full` has every field and large values, the other is null or left out where the model allows it. */
function sample(model, cluster, full, depth = 0) {
    if (!full && model.nullable) return { type: "null" };
    switch (model.effectiveMetatype) {
        case Metatype.boolean: return { type: "bool", value: full };
        case Metatype.integer: return { type: model.metabase.name.startsWith("u") ? "uint" : "int", value: integer(model, full) };
        case Metatype.enum: return { type: "uint", value: choice(model, cluster, full) };
        case Metatype.bitmap: return { type: "uint", value: bits(model, cluster, full) };
        case Metatype.float: return { type: model.metabase.name, value: full ? -1.5 : 2 };
        case Metatype.string: return { type: "string", value: text(length(model, full ? 8 : 0)) };
        case Metatype.bytes: return { type: "bytes", value: Buffer.from(Array.from({ length: length(model, full ? 4 : 0) }, (_, n) => BYTES[n % 4])) };
        case Metatype.array: {
            const entry = model.conformant.fields("entry");
            const items = Array.from({ length: length(model, full && depth === 0 ? 2 : 1) }, (_, n) => sample(entry, cluster, full && n === 0, depth + 1));
            return { type: "array", items };
        }
        case Metatype.object: return struct(model, cluster, full, depth);
        default: return undefined;
    }
}

function struct(model, cluster, full, depth = 0) {
    const fields = [];
    for (const field of model.properties) {
        const omitted = !full && !field.mandatory && !field.nullable;
        const value = sample(field, cluster, full, depth + 1);
        if (value) fields.push({ id: field.id, name: matterNameToWireField(field.name, cluster.name), value, omitted });
    }
    return { type: "struct", fields };
}

const width = (value, signed) => {
    const size = BigInt(value) < 0n ? -BigInt(value) - 1n : BigInt(value);
    return [7n, 15n, 31n].findIndex(n => size < 2n ** (signed ? n : n + 1n)) + 1 || 4;
};

export function toTlv(node, tag) {
    const at = tag === undefined ? undefined : { id: tag };
    const { type, value } = node;
    switch (type) {
        case "null": return [{ tag: at, typeLength: { type: TlvType.Null }, value: null }];
        case "bool": return [{ tag: at, typeLength: { type: TlvType.Boolean, value }, value }];
        case "uint": return [{ tag: at, typeLength: { type: TlvType.UnsignedInt, length: width(value, false) - 1 }, value }];
        case "int": return [{ tag: at, typeLength: { type: TlvType.SignedInt, length: width(value, true) - 1 }, value }];
        case "single": return [{ tag: at, typeLength: { type: TlvType.Float, length: 2 }, value }];
        case "double": return [{ tag: at, typeLength: { type: TlvType.Float, length: 3 }, value }];
        case "string": return [{ tag: at, typeLength: { type: TlvType.Utf8String, length: width(Buffer.byteLength(value), false) - 1 }, value }];
        case "bytes": return [{ tag: at, typeLength: { type: TlvType.ByteString, length: width(value.length, false) - 1 }, value }];
        case "array": return container(TlvType.Array, at, node.items.map(item => toTlv(item)));
        case "struct": return container(TlvType.Structure, at, node.fields.filter(f => !f.omitted).map(f => toTlv(f.value, f.id)));
    }
}
const container = (type, tag, members) => [{ tag, typeLength: { type } }, ...members.flat(), { typeLength: { type: TlvType.EndOfContainer } }];

/** JSON with struct fields keyed as `keyOf` says; a field left out is null if `nulls`, absent otherwise. */
export function toJson(node, keyOf, nulls) {
    switch (node.type) {
        case "null": return null;
        case "bytes": return node.value.toString("base64");
        case "array": return node.items.map(item => toJson(item, keyOf, nulls));
        case "struct": return Object.fromEntries(node.fields.filter(f => nulls || !f.omitted).map(f => [keyOf(f), f.omitted ? null : toJson(f.value, keyOf, nulls)]));
        default: return node.value;
    }
}
export const byTag = field => String(field.id);
export const byName = field => field.name;

/** Readable TLV that keeps what a strict device looks at: signedness, float width, nulls and which fields are there. */
export function render(stream) {
    let at = 0;
    const read = () => {
        const { tag, typeLength, value } = stream[at++];
        const until = () => {
            const members = [];
            while (stream[at].typeLength.type !== TlvType.EndOfContainer) members.push(read());
            at++;
            return members;
        };
        const text = {
            [TlvType.Null]: () => "null",
            [TlvType.Boolean]: () => String(typeLength.value ?? value),
            [TlvType.UnsignedInt]: () => `${value}u`,
            [TlvType.SignedInt]: () => `${value}s`,
            [TlvType.Float]: () => `${value}f${typeLength.length === 2 ? 32 : 64}`,
            [TlvType.Utf8String]: () => JSON.stringify(value),
            [TlvType.ByteString]: () => `h'${Buffer.from(value).toString("hex")}'`,
            [TlvType.Array]: () => `[${until().map(m => m.text).join(", ")}]`,
            [TlvType.List]: () => `[[${until().map(m => m.text).join(", ")}]]`,
            [TlvType.Structure]: () => `{${until().sort((a, b) => a.id - b.id).map(m => `${m.id}: ${m.text}`).join(", ")}}`,
        }[typeLength.type]();
        return { id: tag?.id, text };
    };
    return read().text;
}

const VARIANTS = { full: true, sparse: false };
const variants = make => Object.fromEntries(Object.entries(VARIANTS).map(([name, full]) => [name, make(full)]));
const uints = values => ({ type: "array", items: values.map(value => ({ type: "uint", value })) });

const transport = model => {
    const { timed, largeMessage: large } = AccessControl(model).limits;
    return { timed, large };
};

function clusterSamples(model) {
    const aces = model.allAces.filter(ace => !ace.isDisallowed);
    const of = type => aces.filter(ace => ace instanceof type).sort((a, b) => a.id - b.id);
    const commands = of(CommandModel).filter(command => command.isRequest).map(command => ({
        id: command.id, name: command.name, wireName: toChipName(command.name), model: command,
        ...transport(command),
        request: variants(full => struct(command, model, full)),
        responseId: command.responseModel?.id,
        response: command.responseModel && variants(full => struct(command.responseModel, model, full)),
    }));
    const events = of(EventModel).map(event => ({
        id: event.id, name: event.name, model: event, value: variants(full => struct(event, model, full)),
    }));
    // matter.js cannot describe a deprecated element without a type to the reference.
    const attributes = of(AttributeModel).filter(attribute => attribute.id === EVENT_LIST || attribute.effectiveMetatype !== undefined);
    const globals = {
        0xfffd: { type: "uint", value: model.revision },
        0xfffc: { type: "uint", value: bits(model.attributes(0xfffc), model, true) },
        0xfffb: uints(attributes.map(a => a.id)),
        [EVENT_LIST]: uints(events.map(e => e.id)),
        0xfff9: uints(commands.map(c => c.id)),
        0xfff8: uints([...new Set(commands.map(c => c.responseId).filter(id => id !== undefined))]),
    };
    return {
        id: model.id, name: model.name, revision: model.revision, commands, events,
        attributes: attributes.map(attribute => ({
            id: attribute.id, name: attribute.name, model: attribute, writable: attribute.writable && attribute.id !== EVENT_LIST, ...transport(attribute),
            value: variants(full => globals[attribute.id] ?? sample(attribute, model, full)),
        })),
    };
}

const DESCRIPTOR = 29;
export const clusters = Matter.clusters.filter(c => c.id !== undefined && c.id !== DESCRIPTOR).sort((a, b) => a.id - b.id).map(clusterSamples);
