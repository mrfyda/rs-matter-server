"""Generate server/src/matter/clusters.json from rs-matter's cluster code.

`device_command` addresses commands and their payload fields by name, so the
server needs the same cluster metadata the reference server gets from matter.js.
rs-matter generates exactly that — cluster ids, command ids, attribute ids, the
TLV context tags of every request and response struct, and each payload field's
type — as Rust source, so it is lifted from there rather than transcribed from
the specification. Taking it from the same stack that puts the bytes on the wire
means the two cannot drift apart.

Usage:

    # rs-matter writes its generated clusters into the build directory, so the
    # crate has to have been compiled at least once. The directory sits in
    # cargo's build-script output, whose parent path is cargo's to change, so it
    # is searched for rather than spelled out: `build/rs-matter-<hash>/out`
    # became `build/rs-matter/<hash>/out`.
    cargo build --manifest-path server/Cargo.toml --release
    python3 tools/build_registry.py \
        "$(find server/target/release/build -type d -name clusters_generated | head -1)" \
        server/src/matter/clusters.json

Re-run this after upgrading rs-matter. The output is checked in so that
building this project does not depend on locating a build artifact.

The names it emits are rs-matter's PascalCase spellings; converting them to the
wire form clients use is done at load time by server/src/matter/wire_naming.rs.

A payload field's kind is one of the scalar names below (`int` is unsigned,
`sint` signed, `single` and `double` the two widths of a float), `list:<kind>`
for an array, or `struct:<Name>` naming an entry in the same cluster's `structs`
table. Structs are emitted by reference rather than inlined: the same struct is
often reachable from several commands, and a reference cannot recurse forever
if a definition ever becomes cyclic. A cluster's `attr_types` gives its writable
attributes' kinds in the same terms, a command's `resp_types` those of the
response fields that hold structs, whose own fields have names to report, and
`event_types` those of the events that have fields.

`omit_null` lists the fields that may be left out but not be null. Clients send
null for them all the same. `large` marks a command that may only be sent over
TCP, whatever its size.

`timed` marks a command that has to be sent as a timed request, and
`timed_attributes` lists the attributes whose writes have to be.

Most structs are defined in the cluster file that uses them. A few — the
WebRTC ICE types among them — are shared across clusters and generated once
into the root module, `clusters_generated.rs`, which sits beside the
`clusters_generated/` directory. That file is read as a second scope: a struct
the cluster's own file does not define is looked up there, and is still
emitted into the cluster's `structs` table, so the JSON needs no notion of a
shared scope.
"""
import json
import re
import sys
from pathlib import Path

# These match generated code as `read_source` returns it.
ENUM_RE = re.compile(r"pub enum (\w+)\{([^{}]*)\}")
VARIANT_RE = re.compile(r"(\w+)=(\d+)(?:,|$)")
CLUSTER_ID_RE = re.compile(
    r"pub const FULL_CLUSTER:crate::dm::Cluster<'static>=crate::dm::Cluster::new\((\d+),(\d+),"
)
ACCESSOR_RE = re.compile(
    r"pub fn (\w+)\(&self,?\)->Result<([^{}]+?),crate::(?:error::Error|tlv::TlvError),?>"
    r"\{self\.0\.read(_opt)?\((\d+)\)"
)

# The commands that Matter lets travel over TCP only.
LARGE_COMMAND_RE = re.compile(
    r"crate::dm::Command::new\(CommandId::(\w+) as _,(?:(?!Command::new).)*?Access::LARGE_MESSAGE"
)

# Codegen gives the handler trait a setter for each writable attribute and no
# other, typed with what a write carries.
SETTER_RE = re.compile(
    r"fn set_(\w+)\(&self,ctx:impl crate::dm::WriteContext,value:([^{}]+?),?\)->"
)
# A list setter's type names the whole list first, then its element.
ARRAY_WRITE_RE = re.compile(r"^crate::dm::ArrayAttributeWrite<(.+?>),")

ARRAY_RE = re.compile(r"(?:TLVArray|ArrayIter)<\s*'\w+\s*,\s*(.+)>$")


def read_source(path: Path) -> str:
    """Generated code without comments, docs or any space that does not separate
    two words, so nothing here depends on whether or how it was formatted."""
    source = re.sub(r"^\s*//.*$", "", path.read_text(), flags=re.M)
    source = re.sub(r'#\s*\[\s*doc\s*=\s*"(?:[^"\\]|\\.)*"\s*\]', "", source)
    return re.sub(r"\s*([^\w\s])\s*", r"\1", re.sub(r"\s+", " ", source))


def unwrap(rust_type: str) -> str:
    """Strip the wrappers that do not change how a value is encoded."""
    for wrapper in ("Option<", "crate::tlv::Nullable<", "Nullable<"):
        while rust_type.startswith(wrapper):
            rust_type = rust_type[len(wrapper) : -1]
    return rust_type


def classify_type(rust_type: str, structs: set[str]) -> str:
    """Map a generated accessor return type onto a JSON-encodable kind.

    Encoding is what needs this: TLV is self-describing on read, but turning a
    JSON payload back into TLV has to know whether a string is text or base64
    bytes, and whether an object's keys are field names or numeric tags.
    """
    t = unwrap("".join(rust_type.split()))
    array = ARRAY_RE.search(t)
    if array:
        return "list:" + classify_type(array.group(1), structs)
    if "OctetStr" in t:
        return "bytes"
    if "Utf8Str" in t:
        return "string"
    if t.startswith("bool"):
        return "bool"
    # TLV element types carry signedness, and strict devices refuse the wrong one.
    # rs-matter's measurement types (`PowerMilliW`, `Money`, ...) are i64 aliases.
    if re.match(r"^(i(8|16|32|64)|crate::im::(\w+Milli\w+|Money))$", t):
        return "sint"
    if re.match(r"^u(8|16|32|64)$", t):
        return "int"
    if t in ("f32", "f64"):
        return "single" if t == "f32" else "double"
    # A struct is named by its own type, and the generated code always gives it
    # a tag enum. Anything else — an enum, a bitmap, an unsigned alias like
    # `Percent` — encodes from the JSON shape alone.
    bare = re.sub(r"<.*", "", t.split("::")[-1])
    if bare in structs:
        return "struct:" + bare
    return "other"


TIMED_RE = re.compile(
    r"::new\((Command|Attribute)Id::(\w+) as _,(?:(?!::new\().)*?Access::TIMED_ONLY"
)
COMMAND_RESPONSE_RE = re.compile(
    r"Command::new\(CommandId::(\w+) as _,Some\(CommandResponseId::(\w+) as _\),"
)


def omits_null(rust_type: str) -> bool:
    """Whether a field may be left out but not be null."""
    return rust_type.startswith("Option<") and "Nullable<" not in rust_type


def parse_command_responses(source: str) -> dict[str, str]:
    """Command name -> response struct name.

    The generated cluster metadata states this explicitly, which matters
    because a response struct is often shared and named for neither command
    that produces it (AddNOC, UpdateNOC, UpdateFabricLabel and RemoveFabric all
    answer with NOCResponse).
    """
    return dict(COMMAND_RESPONSE_RE.findall(source))


def parse_fields(
    source: str, type_name: str, structs: set[str]
) -> tuple[dict[str, str], list[int]]:
    """Field TLV tag -> kind, and the tags of the fields that are left out rather
    than null, read off a generated struct's own accessors.

    The same shape serves a command's request struct and any struct nested
    inside it: both are a `TLVElement` newtype with one accessor per field.
    """
    marker = f"impl<'a>{type_name}<'a>{{"
    start = source.find(marker)
    if start < 0:
        return {}, []
    # Stop at the brace that closes the block, or the next struct's accessors
    # would pair their types with this struct's tags.
    end, depth = start + len(marker), 1
    while depth:
        depth += {"{": 1, "}": -1}.get(source[end], 0)
        end += 1
    block = source[start:end]
    fields = [(tag, rust_type) for _, rust_type, _, tag in ACCESSOR_RE.findall(block)]
    types = {tag: classify_type(rust_type, structs) for tag, rust_type in fields}
    return types, sorted(int(tag) for tag, rust_type in fields if omits_null(rust_type))


def parse_attribute_types(
    source: str, attributes: dict[str, int], structs: set[str]
) -> dict[str, str]:
    """Attribute id -> kind, for every attribute a client may write."""
    ids = {name.lower(): str(id) for name, id in attributes.items()}
    out = {}
    for setter, rust_type in SETTER_RE.findall(source):
        rust_type = "".join(rust_type.split())
        array = ARRAY_WRITE_RE.match(rust_type)
        out[ids[setter.replace("_", "")]] = classify_type(
            array.group(1) if array else rust_type, structs
        )
    return out


def struct_reference(kind: str) -> str | None:
    """The struct a kind names, through any number of list wrappers."""
    while kind.startswith("list:"):
        kind = kind[len("list:") :]
    return kind[len("struct:") :] if kind.startswith("struct:") else None


# One generated source and the enums parsed out of it.
Scope = tuple[str, dict[str, dict[str, int]]]


def collect_structs(
    scopes: list[Scope], kinds: dict[str, str], structs: set[str]
) -> dict[str, dict]:
    """Every struct definition reachable from the given field kinds.

    `scopes` are searched in order — the cluster's own file first, then the
    shared globals — and the first that defines the struct's tag enum is the
    one its accessors are read from.

    Walks references breadth-first so a struct nested inside a struct is
    emitted too, and keeps a seen set so a cyclic definition would terminate.
    """
    out: dict[str, dict] = {}
    pending = [name for name in map(struct_reference, kinds.values()) if name]
    while pending:
        name = pending.pop()
        if name in out:
            continue
        for source, enums in scopes:
            fields = enums.get(f"{name}Tag")
            if fields:
                types, omit_null = parse_fields(source, name, structs)
                out[name] = {"fields": fields, "types": types}
                if omit_null:
                    out[name]["omit_null"] = omit_null
                pending.extend(ref for ref in map(struct_reference, types.values()) if ref)
                break
    return out


def pascal(snake: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in snake.split("_"))


def parse_enums(source: str) -> dict[str, dict[str, int]]:
    out = {}
    for name, body in ENUM_RE.findall(source):
        variants = {v: int(n) for v, n in VARIANT_RE.findall(body)}
        if variants:
            out[name] = variants
    return out


def tag_structs(enums: dict[str, dict[str, int]]) -> set[str]:
    """The structs a set of enums defines.

    A struct is anything with a tag enum; the suffix alone is not a reliable
    test, since request and response structs carry one too.
    """
    return {name[: -len("Tag")] for name in enums if name.endswith("Tag")}


def read_globals(directory: Path) -> Scope:
    """The shared types codegen writes into the root module beside the
    cluster directory. Its absence means the layout changed, which is worth a
    loud failure: silently falling back would emit every shared struct as
    `other` again."""
    path = directory.parent / "clusters_generated.rs"
    if not path.is_file():
        sys.exit(f"{path} not found: expected codegen's root module beside {directory}")
    source = read_source(path)
    return source, parse_enums(source)


def main(generated_dir: str, out_path: str) -> None:
    directory = Path(generated_dir)
    globals_scope = read_globals(directory)
    global_structs = tag_structs(globals_scope[1])
    registry = {}

    for path in sorted(directory.glob("*.rs")):
        source = read_source(path)
        cluster_match = CLUSTER_ID_RE.search(source)
        if cluster_match is None:
            continue
        cluster_id = int(cluster_match.group(1))
        revision = int(cluster_match.group(2))
        enums = parse_enums(source)
        structs = tag_structs(enums) | global_structs
        scopes = [(source, enums), globals_scope]

        command_responses = parse_command_responses(source)
        timed = set(TIMED_RE.findall(source))
        large_commands = set(LARGE_COMMAND_RE.findall(source))
        commands = {}
        definitions: dict[str, dict] = {}
        for command_name, command_id in enums.get("CommandId", {}).items():
            entry = {"id": command_id}
            if ("Command", command_name) in timed:
                entry["timed"] = True
            request = enums.get(f"{command_name}RequestTag")
            if request:
                entry["req"] = request
            # Prefer the declared response struct; fall back to the
            # same-named one for clusters that do not declare a mapping.
            response_struct = command_responses.get(command_name, command_name)
            if f"{response_struct}Tag" not in enums:
                response_struct = f"{command_name}Response"
            response = enums.get(f"{response_struct}Tag")
            if response:
                entry["resp"] = response
                types, _ = parse_fields(source, response_struct, structs)
                types = {tag: kind for tag, kind in types.items() if struct_reference(kind)}
                if types:
                    entry["resp_types"] = types
                    definitions.update(collect_structs(scopes, types, structs))
            types, omit_null = parse_fields(source, f"{command_name}Request", structs)
            if types:
                entry["types"] = types
                definitions.update(collect_structs(scopes, types, structs))
            if omit_null:
                entry["omit_null"] = omit_null
            if command_name in large_commands:
                entry["large"] = True
            commands[command_name] = entry

        attributes = enums.get("AttributeId", {})
        attr_types = parse_attribute_types(source, attributes, structs)
        definitions.update(collect_structs(scopes, attr_types, structs))

        events = enums.get("EventId", {})
        event_types = {
            str(id): f"struct:{name}" for name, id in events.items() if name in structs
        }
        definitions.update(collect_structs(scopes, event_types, structs))

        cluster = {
            "name": pascal(path.stem),
            "revision": revision,
            "commands": commands,
            "attributes": attributes,
            "events": events,
        }
        if attr_types:
            cluster["attr_types"] = attr_types
        if event_types:
            cluster["event_types"] = event_types
        if definitions:
            cluster["structs"] = definitions
        timed_attributes = [id for name, id in attributes.items() if ("Attribute", name) in timed]
        if timed_attributes:
            cluster["timed_attributes"] = sorted(timed_attributes)
        registry[str(cluster_id)] = cluster

    Path(out_path).write_text(json.dumps(registry, separators=(",", ":"), sort_keys=True))
    clusters = len(registry)
    commands = sum(len(c["commands"]) for c in registry.values())
    attributes = sum(len(c["attributes"]) for c in registry.values())
    structs = sum(len(c.get("structs", {})) for c in registry.values())
    print(
        f"{clusters} clusters, {commands} commands, {attributes} attributes, "
        f"{structs} structs"
    )


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
