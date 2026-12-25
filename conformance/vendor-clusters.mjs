// Generates server/src/matter/vendor_clusters.json, what @matter-server/custom-clusters adds to the Matter model, in the format of tools/build_registry.py.
// With --check it writes nothing and fails if the file is out of date.
import { readFileSync, writeFileSync } from "node:fs";
import { Matter, Metatype } from "@matter/main/model";

const EVENT_LIST = 0xfffa;
const FILE = new URL("../server/src/matter/vendor_clusters.json", import.meta.url);
const SCALARS = { [Metatype.boolean]: "bool", [Metatype.string]: "string", [Metatype.bytes]: "bytes" };

const elements = cluster => [...cluster.attributes, ...cluster.commands, ...cluster.events];
const standard = new Map(Matter.clusters.map(cluster => [cluster.id, new Set(elements(cluster).map(({ id }) => id))]));
// Imported late, because it changes the model that was just read.
await import("@matter-server/custom-clusters");
const added = cluster => elements(cluster).filter(({ id }) => !standard.get(cluster.id)?.has(id));

const unlessEmpty = object => (Object.keys(object).length ? object : undefined);
const byName = models => unlessEmpty(Object.fromEntries(models.map(({ name, id }) => [name, id])));

function describe(cluster) {
    const structs = {};
    const kindOf = model => {
        switch (model.effectiveMetatype) {
            case Metatype.integer: return model.metabase.name.startsWith("u") ? "int" : "sint";
            case Metatype.float: return model.metabase.name;
            case Metatype.array: return `list:${kindOf(model.conformant.fields("entry"))}`;
            case Metatype.object: {
                let type = model;
                while (type.base.base) type = type.base;
                structs[type.name] ??= { fields: byName(type.properties), ...typesOf(type) };
                return `struct:${type.name}`;
            }
            default: return SCALARS[model.effectiveMetatype] ?? "other";
        }
    };
    const kinds = models => unlessEmpty(Object.fromEntries(models.map(model => [model.id, kindOf(model)])));
    const typesOf = ({ properties }) => ({
        types: kinds(properties),
        omit_null: unlessEmpty(properties.filter(field => !field.mandatory && !field.nullable).map(({ id }) => id)),
    });
    const timed = ({ effectiveAccess }) => effectiveAccess.timed;

    const own = added(cluster);
    const attributes = own.filter(({ tag, writable, id }) => tag === "attribute" && writable && id !== EVENT_LIST);
    const commands = own.filter(({ tag, isRequest }) => tag === "command" && isRequest).map(command => {
        const response = command.responseModel?.properties ?? [];
        return [command.name, {
            id: command.id,
            timed: timed(command) || undefined,
            req: byName(command.properties),
            ...typesOf(command),
            resp: byName(response),
            resp_types: kinds(response.filter(field => kindOf(field).includes("struct:"))),
        }];
    });
    return {
        attr_types: kinds(attributes),
        timed_attributes: unlessEmpty(attributes.filter(timed).map(({ id }) => id)),
        commands: unlessEmpty(Object.fromEntries(commands)),
        event_types: kinds(own.filter(({ tag, properties }) => tag === "event" && properties.length)),
        structs: unlessEmpty(structs),
    };
}

const clusters = Matter.clusters.filter(cluster => cluster.id !== undefined && added(cluster).length);
const generated = JSON.stringify(Object.fromEntries(clusters.map(cluster => [cluster.id, describe(cluster)])));
if (!process.argv.includes("--check")) writeFileSync(FILE, generated);
else if (readFileSync(FILE, "utf8") !== generated) {
    console.error("server/src/matter/vendor_clusters.json is out of date: run `npm run vendor-clusters`");
    process.exit(1);
}
