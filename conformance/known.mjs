// Every difference the suite accepts, and why. It fails if one is not here, or if `count` no longer holds.
import { isDeepStrictEqual as same } from "node:util";

const BUG = "this server is wrong or lacks something";
const CHOICE = "both are fine";
const REFERENCE = "the reference is wrong";
const MODEL = "the two data models disagree";

const reason = pattern => ({ details }) => pattern.test(details ?? "");
const oursIsRight = ({ ours, model, tagged }) => same(ours, model) || (tagged !== undefined && same(ours, tagged));
const nothingFromReference = ({ reference }) => reference === undefined || reference?.error !== undefined;
const withoutFabricIndex = text => text?.replaceAll(/, 254: 1u|254: 1u/g, "");

/** The reference repeats a field that it spells differently from matter.js under both names. */
const withoutAliases = (reference, ours) => {
    if (Array.isArray(reference) && Array.isArray(ours)) return reference.length === ours.length && reference.every((item, n) => withoutAliases(item, ours[n]));
    if (reference === null || ours === null || typeof reference !== "object" || typeof ours !== "object") return same(reference, ours);
    const spelled = new Map(Object.keys(ours).map(name => [name.toLowerCase(), name]));
    return Object.keys(ours).every(name => name in reference) && Object.keys(reference).every(name => withoutAliases(reference[name], ours[spelled.get(name.toLowerCase())]));
};

export const known = [
    // This server's bugs. Remove an entry with the change that fixes it.
    { cause: BUG, count: 1, at: /^check events are reported at once$/, reason: "It does not ask for urgent events, so a device holds them until an attribute changes or the longest interval passes." },
    { cause: BUG, count: 217, at: /^event .* data$/, when: ({ ours, tagged, reference }) => reference !== undefined && reference !== null && same(ours, tagged), reason: "The data of a node_event is keyed by TLV tag, not by field name." },
    { cause: BUG, count: 35, at: /^command .* timed$/, when: ({ ours }) => ours === false, reason: "A command that must be timed is sent untimed if the client gives no timeout." },
    { cause: BUG, count: 50, at: /^command .* large$/, when: ({ ours }) => ours === false, reason: "A command that the specification allows over TCP only is sent over UDP." },
    { cause: BUG, count: 1, at: /^check a command too large for a datagram arrives$/, reason: "A command that does not fit in a datagram, such as the offer of a camera stream, is not sent. The reference sends it over TCP." },
    { cause: BUG, count: 164, at: /^command \w+Cluster\./, when: reason(/Unknown command/), reason: "The commands of vendor clusters are unknown." },
    { cause: BUG, count: 1, at: /^refusal of a write, cluster status/, reason: "The answer to a refused write leaves out the cluster status." },
    { cause: BUG, count: 27, at: /^write (\w+Cluster|Thermostat)\..* (full|sparse) sent$/, when: ({ ours, reference, model }) => ours !== undefined && same(reference, model), reason: "The type of a vendor attribute is unknown, or a float is written with the wrong width: bytes go out as text, signed as unsigned, single as double or integer." },
    { cause: BUG, count: 11, at: /^write (\w+Cluster|Thermostat)\..* named /, reason: "A struct of a vendor attribute cannot be written with field names, or has a float of the wrong width." },
    { cause: BUG, count: 18, at: /^write .* sent$/, when: ({ ours, reference }) => ours !== reference && withoutFabricIndex(ours) === reference, reason: "The fabric index a list entry was read with is written back; a client is not to send it." },
    { cause: BUG, count: 4, at: /^command GroupKeyManagement\.KeySetWrite /, when: reason(/Unknown field 'fabricIndex'/), reason: "A struct with a fabric index is refused in a command." },
    { cause: BUG, count: 1, at: /^command GroupKeyManagement\.KeySetRead full answer$/, reason: "The fabric index in an answer is keyed 254, not fabricIndex." },
    { cause: BUG, count: 6, at: /^command .* sparse /, when: reason(/Unknown field '(playbackPreferences|groupKeyMulticastPolicy)'/), reason: "A null for a field that this server does not know refuses the whole command. Clients send one for every field without a value." },
    { cause: BUG, count: 87, at: /^command .* answer$/, when: ({ ours, reference, model }) => same(ours, model) && withoutAliases(reference, ours), reason: "The reference answers a field like groupID under its matter.js name, groupId, as well." },

    { cause: CHOICE, count: 450, at: /^command .* answer$/, when: ({ ours, reference }) => same(ours, { result: {} }) && same(reference, { result: null }), reason: "A command without a response answers {} here and null there." },
    { cause: CHOICE, count: 33, at: /^refusal of a command/, when: ({ ours, reference }) => same(ours, { error: 7 }) && same(reference, { error: 0 }), reason: "A command that the device refuses is error 7, the SDK, here and error 0, unknown, there." },
    { cause: CHOICE, count: 68, at: /^event .* data$/, when: ({ ours, reference }) => same(ours, {}) && reference === null, reason: "An event without fields has the data {} here and null there." },

    { cause: REFERENCE, count: 36, at: /^\w+ (RefrigeratorAlarm|DishwasherAlarm|TemperatureAlarm)\./, when: oursIsRight, reason: "It reads and writes every alarm bitmap as 0." },
    { cause: REFERENCE, count: 30, at: /^\w+ CommissionerControl\./, when: nothingFromReference, reason: "It cannot build a client for the Commissioner Control cluster, and leaves it out." },
    { cause: REFERENCE, count: 16, at: /^event (Actions|MediaPlayback)\.StateChanged /, when: nothingFromReference, reason: "It fails on an event named StateChanged and drops it." },

    { cause: MODEL, count: 25, at: /^model \w+Cluster$/, reason: "A vendor cluster is missing here." },
    { cause: MODEL, count: 18, at: /^model \w+$/, when: ({ ours }) => ours === "present", reason: "A cluster is missing in matter.js, so the suite does not cover it." },
    { cause: MODEL, count: 1, at: /^model TemperatureAlarm$/, reason: "Temperature Alarm is missing here." },
    { cause: MODEL, count: 16, at: /^command (TemperatureAlarm\.\w+|RefrigeratorAlarm\.Reset) /, when: reason(/Unknown command/), reason: "Temperature Alarm and RefrigeratorAlarm.Reset are missing here." },
    { cause: MODEL, count: 18, at: /^model /, when: ({ ours, reference }) => Array.isArray(ours) && ours.length > 0 && reference.length === 0, reason: "An element of a cluster is missing in matter.js, so the suite does not cover it." },
    { cause: MODEL, count: 10, at: /^model /, when: ({ ours, reference }) => Array.isArray(ours) && reference.length > 0, reason: "An element of a cluster is missing here, or has another id." },
    { cause: MODEL, count: 6, at: /^command .* full /, when: reason(/Unknown field '(playbackPreferences|groupKeyMulticastPolicy)'/), reason: "ContentLauncher.LaunchUrl and the key sets of JointFabricDatastore have a field that is missing here." },
    { cause: MODEL, count: 3, at: /^command Channel\.GetProgramGuide /, reason: "Three fields of Channel.GetProgramGuide have the tags 4 to 6 here, as in the Matter SDK, and 5 to 7 in matter.js." },
    { cause: MODEL, count: 5, at: /^(command (Channel\.(Cancel)?RecordProgram|ContentAppObserver\.ContentAppMessage|WebRtcTransportProvider\.ProvideOffer) sparse|write AmbientContextSensing\.ObjectCountConfig named) sent$/, reason: "A field is mandatory here, so a null for it is sent, and optional in matter.js, so it is left out." },
];
