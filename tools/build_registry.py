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
        server/src/matter/clusters.json \
        "$(ls -d ~/.cargo/registry/src/*/rs-matter-codegen-* | head -1)"

The third argument is rs-matter-codegen's source directory, which is where the
Matter IDL lives. It is read for one thing the generated Rust can no longer
say: whether an attribute is `epoch_us` or `epoch_s`, both of which codegen
lowers to a plain `u64`. Every one of them is checked against the generated
`AttributeId` — same id, same name — so a codegen that moved to a newer IDL
than the compiled crate fails here instead of silently mislabelling an
attribute.

Re-run this after upgrading rs-matter. The output is checked in so that
building this project does not depend on locating a build artifact.

The names it emits are rs-matter's PascalCase spellings; converting them to the
wire form clients use is done at load time by server/src/matter/wire_naming.rs.

A payload field's kind is one of the scalar names below — `int` for unsigned,
`sint` for signed, since TLV carries the distinction in the control byte —
`list:<kind>` for an array, or `struct:<Name>` naming an entry in the same
cluster's `structs` table.

Attributes additionally carry an `attr_types` table: attribute id -> IDL type
name, resolved through enum and bitmap typedefs. The Rust side acts only on
the types whose wire form differs from what the JSON shape implies (signed
integers, octet strings), so `other` is the safe default for everything else. Structs are emitted by reference rather than inlined: the same struct is
often reachable from several commands, and a reference cannot recurse forever
if a definition ever becomes cyclic.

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

# The closing brace is matched at any indentation: a cluster file's enums sit
# at column zero, the globals module's one level in.
ENUM_RE = re.compile(r"pub enum (\w+) \{(.*?)\n[ \t]*\}", re.S)
VARIANT_RE = re.compile(r"^\s*(\w+) = (\d+),", re.M)
CLUSTER_ID_RE = re.compile(
    r"pub const FULL_CLUSTER: crate::dm::Cluster<'static> = crate::dm::Cluster::new\(\s*(\d+),\s*(\d+),",
    re.S,
)

# The return type is captured lazily, so the tail has to match every spelling
# rustfmt produces: a one-line `Result<T, Error>` and the wrapped form, which
# puts each parameter on its own line and leaves a trailing comma. Without the
# optional comma the lazy group runs past the end of the accessor and pairs a
# later field's type with this field's tag.
ACCESSOR_RE = re.compile(
    r"pub fn (\w+)\(\s*&self,?\s*\)\s*->\s*Result<\s*(.+?),\s*crate::error::Error,?\s*>"
    r"\s*\{\s*self\.0\.read(_opt)?\((\d+)\)",
    re.S,
)

ARRAY_RE = re.compile(r"(?:TLVArray|ArrayIter)<\s*'\w+\s*,\s*(.+)>$")

# Which IDL revision the compiled crate generated from: codegen includes one
# and leaves the others commented out.
ACTIVE_IDL_RE = re.compile(r'^\s*include_str!\("(idl/parser/[\w.\-]+\.matter)"\)', re.M)
# `cluster Thermostat = 513 {`, with the qualifiers the IDL allows in front.
IDL_CLUSTER_RE = re.compile(
    r"^(?:provisional\s+|internal\s+)?(?:client\s+|server\s+)?cluster\s+(\w+)\s*=\s*(\d+)\s*\{",
    re.M,
)
# `readonly attribute optional nullable epoch_us localTime = 7;`
IDL_EPOCH_ATTRIBUTE_RE = re.compile(
    r"^\s*(?:readonly\s+)?attribute\s+(?:access\([^)]*\)\s+)?"
    r"(?:optional\s+)?(?:nullable\s+)?(?:optional\s+)?"
    r"(epoch_us|epoch_s)\s+(\w+)\s*=\s*(\d+)\s*;",
    re.M,
)
# Any attribute declaration: everything between `attribute` and the name is
# captured as one group, because the modifiers (`access(...)`, `optional`,
# `nullable`, ...) come in varying orders and `access(...)` contains spaces.
# A list attribute carries a `[]` suffix on its name (`acl[] = 0`). The
# qualifiers are the ones the IDL puts before `attribute`: `readonly`,
# `writeonly`, `timedwrite`, and `provisional`/`internal` in front of those.
IDL_ATTRIBUTE_RE = re.compile(
    r"^\s*(?:provisional\s+|internal\s+)?"
    r"(?:readonly\s+|writeonly\s+|timedwrite\s+)?attribute\s+(.+?)\s+(\w+)"
    r"(\[[^\]]*\])?\s*=\s*(\d+)\s*;",
    re.M,
)
# `enum SystemModeEnum : enum8 {` and `bitmap AlarmBitmap : bitmap32 {`.
IDL_TYPEDEF_RE = re.compile(r"^\s*(?:enum|bitmap)\s+(\w+)\s*:\s*(\w+)\s*\{", re.M)

# Modifiers that may sit between `attribute` and the type.
IDL_MODIFIERS = {"optional", "nullable", "fabric_sensitive", "fabric_scoped"}

# The IDL types codegen lowers to a scalar, string or bool — the same list its
# `field_type_builtin` matches on, lowercased. Anything else (a struct, a list,
# an unsupported type like `ipadr`) is emitted as `other`.
IDL_BUILTIN_TYPES = {
    # Unsigned integers, by width.
    "enum8", "int8u", "bitmap8", "priority", "status", "action_id", "namespace",
    "tag", "percent", "fabric_idx",
    "enum16", "int16u", "bitmap16", "group_id", "vendor_id", "entry_idx",
    "percent100ths", "endpoint_no",
    "int24u", "int32u", "bitmap32", "devtype_id", "event_id", "trans_id",
    "data_ver", "epoch_s", "utc", "elapsed_s", "cluster_id", "attrib_id",
    "field_id", "command_id",
    "int40u", "int48u", "int56u", "int64u", "bitmap64", "epoch_us", "posix_ms",
    "systime_us", "systime_ms", "node_id", "event_no", "fabric_id",
    # Signed integers, by width. The measurement newtypes are i64 aliases.
    "int8s", "int16s", "int24s", "int32s", "int40s", "int48s", "int56s",
    "int64s", "temperature", "energy_mwh", "energy_mvah", "energy_mvarh",
    "amperage_ma", "power_mw", "power_mva", "power_mvar", "voltage_mv", "money",
    # Floats, booleans and strings.
    "single", "double", "boolean",
    "char_string", "long_char_string", "octet_string", "long_octet_string",
}


def read_idl(codegen_dir: Path) -> str:
    """The IDL revision the compiled crate actually generated from."""
    active = ACTIVE_IDL_RE.search((codegen_dir / "src" / "idl.rs").read_text())
    if active is None:
        raise SystemExit(f"no active .matter IDL found in {codegen_dir}/src/idl.rs")
    return (codegen_dir / "src" / active.group(1)).read_text()


def parse_epoch_attributes(idl: str) -> dict[int, dict[int, tuple[str, str]]]:
    """Cluster id -> attribute id -> (unit, name as the IDL spells it).

    Matter measures these from 2000-01-01, and the reference server converts
    them to Unix time using its own cluster schema. The generated Rust has
    already lowered both to `u64`, so this is the only place the distinction
    survives.
    """
    clusters = [
        (match.start(), int(match.group(2))) for match in IDL_CLUSTER_RE.finditer(idl)
    ]
    out: dict[int, dict[int, tuple[str, str]]] = {}
    for index, (start, cluster_id) in enumerate(clusters):
        end = clusters[index + 1][0] if index + 1 < len(clusters) else len(idl)
        for unit, name, attribute_id in IDL_EPOCH_ATTRIBUTE_RE.findall(idl[start:end]):
            out.setdefault(cluster_id, {})[int(attribute_id)] = (
                unit.removeprefix("epoch_"),
                name,
            )
    return out


def parse_attribute_types(idl: str) -> dict[int, dict[int, str]]:
    """Cluster id -> attribute id -> resolved IDL type name.

    Enum and bitmap typedefs resolve to their base type (`SystemModeEnum` to
    `enum8`), length-parameterised strings lose the parameter, and structs,
    lists and anything unrecognised become `other`. The Rust side acts only on
    the types whose wire form differs from what the JSON shape implies, so an
    unresolved name is safe: it encodes the way it always did.
    """
    typedefs = {name: base.lower() for name, base in IDL_TYPEDEF_RE.findall(idl)}
    clusters = [
        (match.start(), int(match.group(2))) for match in IDL_CLUSTER_RE.finditer(idl)
    ]
    out: dict[int, dict[int, str]] = {}
    for index, (start, cluster_id) in enumerate(clusters):
        end = clusters[index + 1][0] if index + 1 < len(clusters) else len(idl)
        for modifiers, _name, brackets, attribute_id in IDL_ATTRIBUTE_RE.findall(
            idl[start:end]
        ):
            # A `[]` suffix makes it a list; lists encode from the JSON shape.
            type_name = (
                "other" if brackets else resolve_attribute_type(modifiers, typedefs)
            )
            out.setdefault(cluster_id, {})[int(attribute_id)] = type_name
    return out


def resolve_attribute_type(modifiers: str, typedefs: dict[str, str]) -> str:
    """The type token of an attribute declaration, resolved to a base name.

    The type is the token closest to the attribute name, so it is the last one
    left once the modifiers are stripped.
    """
    modifiers = re.sub(r"access\([^)]*\)", " ", modifiers)
    tokens = [token for token in modifiers.split() if token not in IDL_MODIFIERS]
    if not tokens:
        return "other"
    # Typedef names are case-sensitive; built-in type names are not.
    type_name = tokens[-1].split("<")[0]
    seen: set[str] = set()
    while type_name in typedefs and type_name not in seen:
        seen.add(type_name)
        type_name = typedefs[type_name]
    type_name = type_name.lower()
    return type_name if type_name in IDL_BUILTIN_TYPES else "other"


def check_against_generated(
    cluster_id: int, epochs: dict[int, tuple[str, str]], attributes: dict[str, int]
) -> dict[str, str]:
    """Attribute id -> unit, once the IDL and the generated code agree.

    A mismatch means the two inputs describe different Matter revisions, which
    would put an epoch label on the wrong attribute. That is worse than no
    label at all, so it stops the build rather than being warned about.
    """
    by_id = {id: name for name, id in attributes.items()}
    out = {}
    for attribute_id, (unit, idl_name) in sorted(epochs.items()):
        generated = by_id.get(attribute_id)
        if generated is None:
            raise SystemExit(
                f"cluster {cluster_id}: IDL has epoch attribute {idl_name} = "
                f"{attribute_id}, the generated code has no such attribute id"
            )
        if generated.lower() != idl_name.lower():
            raise SystemExit(
                f"cluster {cluster_id}: attribute {attribute_id} is {idl_name} in "
                f"the IDL and {generated} in the generated code"
            )
        out[str(attribute_id)] = unit
    return out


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
    # Signedness matters when encoding: TLV carries it in the control byte, so
    # a signed field must not go out as an unsigned integer.
    if re.match(r"^i(8|16|32|64)$", t):
        return "sint"
    if re.match(r"^u(8|16|32|64)$", t):
        return "int"
    if re.match(r"^f(32|64)$", t):
        return "float"
    # A struct is named by its own type, and the generated code always gives it
    # a tag enum. Anything else — an enum, a bitmap, a newtype like
    # `AmperageMilliA` — encodes from the JSON shape alone.
    bare = re.sub(r"<.*", "", t.split("::")[-1])
    if bare in structs:
        return "struct:" + bare
    return "other"


COMMAND_RESPONSE_RE = re.compile(
    r"Command::new\(\s*CommandId::(\w+) as _,\s*Some\(CommandResponseId::(\w+) as _\),",
    re.S,
)


def parse_command_responses(source: str) -> dict[str, str]:
    """Command name -> response struct name.

    The generated cluster metadata states this explicitly, which matters
    because a response struct is often shared and named for neither command
    that produces it (AddNOC, UpdateNOC, UpdateFabricLabel and RemoveFabric all
    answer with NOCResponse).
    """
    return dict(COMMAND_RESPONSE_RE.findall(source))


def parse_field_types(source: str, type_name: str, structs: set[str]) -> dict[str, str]:
    """Field TLV tag -> kind, read off a generated struct's own accessors.

    The same shape serves a command's request struct and any struct nested
    inside it: both are a `TLVElement` newtype with one accessor per field.
    """
    marker = f"impl<'a> {type_name}<'a> {{"
    start = source.find(marker)
    if start < 0:
        return {}
    # The block ends at the brace that closes it: the first one at the impl's
    # own indentation, which is column zero in a cluster file and one level in
    # for the globals module. Any shallower search would run into the next
    # struct's accessors and pair their types with this struct's tags.
    line_start = source.rfind("\n", 0, start) + 1
    indent = source[line_start:start]
    end = source.find(f"\n{indent}}}", start)
    block = source[start : end if end > 0 else len(source)]
    return {
        tag: classify_type(rust_type, structs)
        for _, rust_type, _, tag in ACCESSOR_RE.findall(block)
    }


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
                types = parse_field_types(source, name, structs)
                out[name] = {"fields": fields, "types": types}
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
    source = path.read_text()
    return source, parse_enums(source)


# Attribute ids at or above this are ones codegen synthesizes rather than
# taking from the IDL: the spec's global attributes (GeneratedCommandList
# through ClusterRevision, 0xFFF8-0xFFFD) and the internal UnitTesting
# cluster's test attributes. They carry no IDL type and encode from the JSON
# shape alone, so they are left out of the table instead of failing the check.
SYNTHESIZED_ATTRIBUTE_ID_FLOOR = 0xFFF0


def check_attribute_types(
    cluster_id: int, types: dict[int, str], attributes: dict[str, int]
) -> dict[str, str]:
    """Attribute id -> IDL type name, once the IDL and the generated code agree.

    Every ordinary attribute the generated code knows must carry a type from
    the IDL: a missing one means the two came from different revisions, which
    would silently label attributes with the wrong signedness — the very thing
    this table exists to prevent. Synthesized ids (see above) are skipped.
    """
    by_id = {id: name for name, id in attributes.items()}
    out: dict[str, str] = {}
    for attribute_id in sorted(attributes.values()):
        if attribute_id >= SYNTHESIZED_ATTRIBUTE_ID_FLOOR:
            continue
        type_name = types.get(attribute_id)
        if type_name is None:
            raise SystemExit(
                f"cluster {cluster_id}: generated code has attribute "
                f"{by_id[attribute_id]} = {attribute_id}, the IDL has no type for it"
            )
        out[str(attribute_id)] = type_name
    return out


def main(generated_dir: str, out_path: str, codegen_dir: str) -> None:
    directory = Path(generated_dir)
    idl = read_idl(Path(codegen_dir))
    epoch_attributes = parse_epoch_attributes(idl)
    attribute_types = parse_attribute_types(idl)
    globals_scope = read_globals(directory)
    global_structs = tag_structs(globals_scope[1])
    registry = {}

    for path in sorted(directory.glob("*.rs")):
        source = path.read_text()
        cluster_match = CLUSTER_ID_RE.search(source)
        if cluster_match is None:
            continue
        cluster_id = int(cluster_match.group(1))
        revision = int(cluster_match.group(2))
        enums = parse_enums(source)
        structs = tag_structs(enums) | global_structs
        scopes = [(source, enums), globals_scope]

        command_responses = parse_command_responses(source)
        commands = {}
        definitions: dict[str, dict] = {}
        for command_name, command_id in enums.get("CommandId", {}).items():
            entry = {"id": command_id}
            request = enums.get(f"{command_name}RequestTag")
            if request:
                entry["req"] = request
            # Prefer the declared response struct; fall back to the
            # same-named one for clusters that do not declare a mapping.
            response_struct = command_responses.get(command_name, command_name)
            response = enums.get(f"{response_struct}Tag") or enums.get(
                f"{command_name}ResponseTag"
            )
            if response:
                entry["resp"] = response
            types = parse_field_types(source, f"{command_name}Request", structs)
            if types:
                entry["types"] = types
                definitions.update(collect_structs(scopes, types, structs))
            commands[command_name] = entry

        cluster = {
            "name": pascal(path.stem),
            "revision": revision,
            "commands": commands,
            "attributes": enums.get("AttributeId", {}),
            "events": enums.get("EventId", {}),
        }
        if definitions:
            cluster["structs"] = definitions
        epochs = check_against_generated(
            cluster_id, epoch_attributes.get(cluster_id, {}), cluster["attributes"]
        )
        if epochs:
            cluster["epoch"] = epochs
        attr_types = check_attribute_types(
            cluster_id, attribute_types.get(cluster_id, {}), cluster["attributes"]
        )
        if attr_types:
            cluster["attr_types"] = attr_types
        registry[str(cluster_id)] = cluster

    Path(out_path).write_text(json.dumps(registry, separators=(",", ":"), sort_keys=True))
    clusters = len(registry)
    commands = sum(len(c["commands"]) for c in registry.values())
    attributes = sum(len(c["attributes"]) for c in registry.values())
    structs = sum(len(c.get("structs", {})) for c in registry.values())
    epochs = sum(len(c.get("epoch", {})) for c in registry.values())
    attr_types = sum(len(c.get("attr_types", {})) for c in registry.values())
    print(
        f"{clusters} clusters, {commands} commands, {attributes} attributes, "
        f"{structs} structs, {epochs} epoch attributes, {attr_types} typed attributes"
    )


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
