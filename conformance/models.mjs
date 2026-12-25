// The two data models side by side: the registry this server is built with, and the model of matter.js.
// What vendors add is left out: vendor_clusters.json is generated from the model that it would be compared with.
import { readFileSync } from "node:fs";
import { Matter } from "@matter/main/model";
import { clusters } from "./samples.mjs";

const read = name => JSON.parse(readFileSync(new URL(`../server/src/matter/${name}`, import.meta.url)));
const registry = read("clusters.json");
const vendors = read("vendor_clusters.json");
const EVENT_LIST = 0xfffa;
const LAST_STANDARD_ID = 0xffff;
const spell = (id, name) => `${id} ${name.toLowerCase()}`;
const only = (list, other) => list.filter(element => !other.includes(element)).sort();

export function compareModels() {
    const seen = new Map();
    const compare = (key, ours, reference) => seen.set(`model ${key}`, { ours: only(ours, reference), reference: only(reference, ours) });
    for (const cluster of clusters) {
        const own = registry[cluster.id];
        seen.set(`model ${cluster.name}`, { ours: own || vendors[cluster.id] ? "present" : "missing", reference: "present" });
        if (!own) continue;
        const named = (elements = {}) => Object.entries(elements).map(([name, id]) => spell(id, name));
        const names = elements => elements.map(({ id, name }) => spell(id, name));
        const commands = Object.entries(own.commands ?? {}).map(([name, command]) => ({ name, ...command }));
        const attributes = cluster.attributes.filter(({ id }) => id !== EVENT_LIST && id <= LAST_STANDARD_ID);
        compare(`${cluster.name} attributes`, named(own.attributes), names(attributes));
        compare(`${cluster.name} writable attributes`, Object.keys(own.attr_types ?? {}), attributes.filter(a => a.writable).map(a => String(a.id)));
        compare(`${cluster.name} commands`, names(commands), names(cluster.commands));
        for (const command of cluster.commands) {
            const same = commands.find(({ id }) => id === command.id);
            if (!same) continue;
            compare(`${cluster.name}.${command.name} fields`, named(same.req), names(command.request.full.fields));
            if (command.response) compare(`${cluster.name}.${command.name} response fields`, named(same.resp), names(command.response.full.fields));
        }
    }
    for (const [id, { name }] of Object.entries(registry)) {
        if (!Matter.clusters.some(cluster => cluster.id === +id)) seen.set(`model ${name}`, { ours: "present", reference: "missing" });
    }
    return seen;
}
