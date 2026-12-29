import { toBigIntAwareJson } from "@matter-server/ws-client";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { networkInterfaces, tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { known } from "./known.mjs";
import { compareModels } from "./models.mjs";
import { clusters } from "./samples.mjs";
import { observe } from "./side.mjs";

const local = path => fileURLToPath(new URL(path, import.meta.url));
const addresses = Object.entries(networkInterfaces()).flatMap(([name, all]) => all.filter(a => a.family === "IPv4" && !a.internal).map(a => ({ name, address: a.address })));
const { name: networkInterface, address } = addresses.find(({ name }) => name === process.env.CONFORMANCE_INTERFACE) ?? addresses[0];
const port = +(process.env.CONFORMANCE_PORT ?? 5700);
const dir = mkdtempSync(join(process.env.CONFORMANCE_DIR ?? tmpdir(), "conformance-"));
console.log(`Interface ${networkInterface}, address ${address}, logs in ${dir}`);

const side = (name, offset, command, find, args) => ({
    name, networkInterface, command, port: port + offset, cameraPort: port + 2 + offset, wsPort: port + 10 + offset, dir: join(dir, name),
    find: find(port + offset), findCamera: find(port + 2 + offset), args: args(port + 10 + offset, join(dir, name, "server")),
});
const [ours, reference] = await Promise.all([
    side("ours", 0, process.env.CONFORMANCE_SERVER ?? local("../server/target/release/rs-matter-server"),
        port => ({ ip_addr: `${address}:${port}` }),
        (port, storage) => ["--listen", `127.0.0.1:${port}`, "--matter-port", port + 10, "--storage-path", storage, "--disable-ota"]),
    side("reference", 1, process.execPath,
        port => ({ filter_type: 2, filter: port % 4096 }),
        (port, storage) => [local("node_modules/matter-server/dist/esm/bin.js"), "--listen-address", "127.0.0.1", "--port", port, "--storage-path", storage, "--primary-interface", networkInterface, "--dcl-offline", "--enable-test-net-dcl", "--disable-ota"]),
].map(observe));

const facts = compareModels();
for (const [key, { value, details, ...expected }] of ours) {
    const other = reference.get(key);
    facts.set(key, { ours: value, reference: other?.value, ...expected, details: details ?? other?.details });
}
for (const [key, { value, details, ...expected }] of reference) if (!ours.has(key)) facts.set(key, { ours: undefined, reference: value, ...expected, details });
writeFileSync(join(dir, "facts.json"), toBigIntAwareJson(Object.fromEntries(facts), 1));

const kinds = new Map();
const unknown = [];
const matched = new Map(known.map(entry => [entry, []]));
for (const [key, fact] of facts) {
    const kind = key.split(" ")[0];
    const count = kinds.get(kind) ?? { compared: 0, different: 0 };
    kinds.set(kind, count);
    count.compared++;
    const same = key.startsWith("model") ? !Array.isArray(fact.ours) ? fact.ours === fact.reference : !fact.ours.length && !fact.reference.length : isDeepStrictEqual(fact.ours, fact.reference);
    // Something neither server did was not compared.
    if (same && fact.ours !== undefined) continue;
    count.different++;
    const entry = known.find(({ at, when }) => at.test(key) && (!when || when(fact)));
    if (entry) matched.get(entry).push(key);
    else unknown.push([key, fact]);
}

const total = count => clusters.reduce((sum, cluster) => sum + count(cluster), 0);
console.log(`\nCompared ${clusters.length} clusters, ${total(c => c.attributes.length)} attributes (${total(c => c.attributes.filter(a => a.writable).length)} writable), ${total(c => c.commands.length)} commands and ${total(c => c.events.length)} events`);
console.table(Object.fromEntries(kinds));
for (const cause of new Set(known.map(({ cause }) => cause))) {
    console.log(`\nKnown differences: ${cause}`);
    for (const [entry, keys] of matched) if (entry.cause === cause) console.log(`${String(keys.length).padStart(5)}  ${entry.reason}`);
}
const shown = value => (value === undefined ? "(nothing)" : toBigIntAwareJson(value)).slice(0, 300);
for (const [key, fact] of unknown) console.log(`\nNew difference: ${key}\n  ours      ${shown(fact.ours)}\n  reference ${shown(fact.reference)}\n  model     ${shown(fact.model)}${fact.details ? `\n  ${fact.details}` : ""}`);
const changed = [...matched].filter(([{ count }, keys]) => keys.length !== count);
for (const [{ reason, count }, keys] of changed) console.log(`\nExpected ${count} but found ${keys.length}: ${reason}\n  ${keys.slice(0, 40).join("\n  ")}`);
console.log(`\n${unknown.length} new differences, ${changed.length} known differences that changed`);
const failed = unknown.length + changed.length > 0;
if (!failed && !process.env.CONFORMANCE_DIR) rmSync(dir, { recursive: true });
process.exit(failed ? 1 : 0);
