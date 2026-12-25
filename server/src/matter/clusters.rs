//! Cluster metadata registry.
//!
//! `device_command` addresses commands and their payload fields by *name*, so
//! the server needs the same cluster metadata the reference gets from
//! matter.js. The table is lifted from rs-matter's own generated cluster code
//! (see `clusters.json`), what vendors add to that from the reference's own
//! definitions (see `vendor_clusters.json`), and the names are converted with
//! the reference's wire naming rule, so `command_name: "moveToLevelWithOnOff"`
//! and a payload of `{"level": 128}` resolve to the same ids on both servers.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use serde::Deserialize;

use super::wire_naming::wire_field_name;

/// Generated from rs-matter's cluster definitions; see the module docs.
const REGISTRY_JSON: &str = include_str!("clusters.json");
/// The same for what vendors add, from the reference's definitions.
const VENDOR_JSON: &str = include_str!("vendor_clusters.json");

#[derive(Debug, Default, Deserialize)]
struct RawCluster {
    #[serde(default)]
    commands: BTreeMap<String, RawCommand>,
    /// Struct definitions the commands above refer to by name.
    #[serde(default)]
    structs: BTreeMap<String, RawStruct>,
    /// Writable attribute id (as a string key) -> kind, spelled as in
    /// `RawCommand::types`.
    #[serde(default)]
    attr_types: BTreeMap<String, String>,
    /// Event id (as a string key) -> kind, for the events that have fields.
    #[serde(default)]
    event_types: BTreeMap<String, String>,
    #[serde(default)]
    timed_attributes: BTreeSet<u32>,
}

#[derive(Debug, Deserialize)]
struct RawCommand {
    id: u32,
    #[serde(default)]
    timed: bool,
    #[serde(default)]
    req: BTreeMap<String, u32>,
    #[serde(default)]
    resp: BTreeMap<String, u32>,
    /// TLV tag (as a string key) -> field kind, used when encoding a payload.
    #[serde(default)]
    types: BTreeMap<String, String>,
    /// The same for the response fields that hold structs.
    #[serde(default)]
    resp_types: BTreeMap<String, String>,
    #[serde(default)]
    omit_null: BTreeSet<u32>,
    #[serde(default)]
    large: bool,
}

/// A struct a payload field can hold, named by the cluster that defines it.
#[derive(Debug, Deserialize)]
struct RawStruct {
    fields: BTreeMap<String, u32>,
    #[serde(default)]
    types: BTreeMap<String, String>,
    #[serde(default)]
    omit_null: BTreeSet<u32>,
}

#[derive(Debug)]
pub struct ClusterMeta {
    commands: Vec<CommandMeta>,
    attr_kinds: BTreeMap<u32, FieldKind>,
    event_kinds: BTreeMap<u32, FieldKind>,
    timed_attributes: BTreeSet<u32>,
}

/// What a payload field holds. TLV is self-describing except for names, so
/// this is mostly consulted when encoding: it is what tells a JSON string
/// destined for an octet-string field to be decoded from base64 rather than sent
/// as text, and a JSON object destined for a struct field which of its keys are
/// names. When decoding a response, it names the fields of its structs.
#[derive(Clone, Debug, PartialEq)]
pub enum FieldKind {
    Bytes,
    String,
    /// An unsigned integer.
    Int,
    /// A signed integer. TLV element types carry signedness, and strict devices
    /// refuse an unsigned element for a signed field.
    Signed,
    /// A 32-bit float. A strict device refuses one of the other width.
    Single,
    /// A 64-bit float.
    Double,
    Bool,
    /// A list, carrying what its elements are.
    List(Box<FieldKind>),
    /// A struct whose fields have names of their own.
    Struct(Arc<StructMeta>),
    /// An enum, bitmap, or anything else that encodes from the JSON shape
    /// alone.
    Other,
}

impl FieldKind {
    /// Resolve one generated kind string against the cluster's struct table.
    ///
    /// `structs` is being built as this runs, so a definition that is still
    /// on the stack — only possible if rs-matter ever emits a cyclic struct —
    /// resolves to `Other` rather than recursing forever.
    fn parse(
        raw: &str,
        definitions: &BTreeMap<String, RawStruct>,
        resolver: &mut Resolver,
    ) -> Self {
        if let Some(element) = raw.strip_prefix("list:") {
            return Self::List(Box::new(Self::parse(element, definitions, resolver)));
        }
        if let Some(name) = raw.strip_prefix("struct:") {
            return match resolver.resolve(name, definitions) {
                Some(meta) => Self::Struct(meta),
                None => Self::Other,
            };
        }
        match raw {
            "bytes" => Self::Bytes,
            "string" => Self::String,
            "int" => Self::Int,
            "sint" => Self::Signed,
            "single" => Self::Single,
            "double" => Self::Double,
            "bool" => Self::Bool,
            _ => Self::Other,
        }
    }

    /// What a list's elements hold. A field that is not a list has no
    /// elements, so its own kind is the best answer for the values inside it.
    pub fn element(&self) -> &FieldKind {
        match self {
            Self::List(element) => element,
            other => other,
        }
    }
}

/// A struct nested inside a payload, with its own named fields.
#[derive(Debug, PartialEq)]
pub struct StructMeta {
    /// Wire name, e.g. `credentialStruct`.
    pub name: String,
    /// Field wire name -> TLV context tag.
    fields: Vec<(String, u32)>,
    /// TLV context tag -> field kind.
    kinds: BTreeMap<u32, FieldKind>,
    omit_null: BTreeSet<u32>,
}

impl StructMeta {
    /// Look up the TLV tag for a field name, as [`CommandMeta::request_tag`]
    /// does one level up.
    pub fn tag(&self, field: &str) -> Option<u32> {
        let wanted = normalize(field);
        self.fields
            .iter()
            .find(|(name, _)| normalize(name) == wanted)
            .map(|(_, tag)| *tag)
    }

    /// The wire name of the field with a TLV tag.
    pub fn field(&self, tag: u32) -> Option<&str> {
        self.fields
            .iter()
            .find(|(_, field_tag)| *field_tag == tag)
            .map(|(name, _)| name.as_str())
    }

    pub fn kind(&self, tag: u32) -> &FieldKind {
        self.kinds.get(&tag).unwrap_or(&FieldKind::Other)
    }

    /// Whether a null for this field has to be left out: see
    /// [`CommandMeta::omits_null`].
    pub fn omits_null(&self, tag: u32) -> bool {
        self.omit_null.contains(&tag)
    }
}

/// Turns the generated struct table into resolved [`StructMeta`] values,
/// sharing one instance between every field that names it.
#[derive(Default)]
struct Resolver {
    done: BTreeMap<String, Arc<StructMeta>>,
    /// Definitions currently being resolved, so a cycle can be broken.
    active: Vec<String>,
}

impl Resolver {
    /// TLV tag -> kind, for the fields of a command or a struct.
    fn kinds(
        &mut self,
        types: &BTreeMap<String, String>,
        definitions: &BTreeMap<String, RawStruct>,
    ) -> BTreeMap<u32, FieldKind> {
        types
            .iter()
            .filter_map(|(tag, kind)| {
                Some((tag.parse().ok()?, FieldKind::parse(kind, definitions, self)))
            })
            .collect()
    }

    fn resolve(
        &mut self,
        name: &str,
        definitions: &BTreeMap<String, RawStruct>,
    ) -> Option<Arc<StructMeta>> {
        if let Some(meta) = self.done.get(name) {
            return Some(Arc::clone(meta));
        }
        if self.active.iter().any(|active| active == name) {
            return None;
        }
        let definition = definitions.get(name)?;
        self.active.push(name.to_string());
        let kinds = self.kinds(&definition.types, definitions);
        self.active.pop();

        let meta = Arc::new(StructMeta {
            name: wire_field_name(name),
            fields: definition
                .fields
                .iter()
                .map(|(field, tag)| (wire_field_name(field), *tag))
                .collect(),
            kinds,
            omit_null: definition.omit_null.clone(),
        });
        self.done.insert(name.to_string(), Arc::clone(&meta));
        Some(meta)
    }
}

#[derive(Debug)]
pub struct CommandMeta {
    pub id: u32,
    /// Whether a device refuses the command unless it is a timed request.
    pub timed: bool,
    /// Wire name, e.g. `moveToLevelWithOnOff`.
    pub name: String,
    /// Payload field wire name -> TLV context tag.
    pub request_fields: Vec<(String, u32)>,
    /// The struct the command is answered with, or `Other` if there is none.
    pub response: FieldKind,
    /// TLV context tag -> payload field kind.
    request_kinds: BTreeMap<u32, FieldKind>,
    omit_null: BTreeSet<u32>,
    /// Whether it may be sent over TCP only. A device refuses it over UDP,
    /// however small it is.
    pub large: bool,
}

impl ClusterMeta {
    /// Resolve a command by the name a client sent, or by its numeric id.
    ///
    /// Matching ignores case and separators, so `moveToLevelWithOnOff`,
    /// `MoveToLevelWithOnOff` and `move_to_level_with_on_off` all resolve —
    /// clients generated from different SDKs spell them differently.
    pub fn command(&self, name: &str) -> Option<&CommandMeta> {
        let wanted = normalize(name);
        self.commands
            .iter()
            .find(|command| normalize(&command.name) == wanted)
    }

    pub fn command_by_id(&self, id: u32) -> Option<&CommandMeta> {
        self.commands.iter().find(|command| command.id == id)
    }

    /// The kind of value a write to an attribute carries, if it is writable.
    pub fn attribute_kind(&self, id: u32) -> Option<&FieldKind> {
        self.attr_kinds.get(&id)
    }

    /// Whether a device refuses a write to an attribute unless it is timed.
    pub fn writes_timed(&self, id: u32) -> bool {
        self.timed_attributes.contains(&id)
    }

    /// The struct an event carries, or `Other` if it has no fields.
    pub fn event_kind(&self, id: u32) -> &FieldKind {
        self.event_kinds.get(&id).unwrap_or(&FieldKind::Other)
    }
}

impl CommandMeta {
    /// Look up the TLV tag for a payload field name.
    pub fn request_tag(&self, field: &str) -> Option<u32> {
        let wanted = normalize(field);
        self.request_fields
            .iter()
            .find(|(name, _)| normalize(name) == wanted)
            .map(|(_, tag)| *tag)
    }

    pub fn request_kind(&self, tag: u32) -> &FieldKind {
        self.request_kinds.get(&tag).unwrap_or(&FieldKind::Other)
    }

    /// Whether a payload field may be left out but not be null. Home Assistant
    /// sends null for every field it has no value for, and a device refuses the
    /// command if it gets one here.
    pub fn omits_null(&self, tag: u32) -> bool {
        self.omit_null.contains(&tag)
    }
}

/// Case- and separator-insensitive key for name matching.
fn normalize(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

fn registry() -> &'static BTreeMap<u32, ClusterMeta> {
    static REGISTRY: OnceLock<BTreeMap<u32, ClusterMeta>> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        let parse = |json| -> BTreeMap<String, RawCluster> {
            serde_json::from_str(json).expect("bundled cluster registry is valid JSON")
        };
        let mut raw = parse(REGISTRY_JSON);
        for (id, vendor) in parse(VENDOR_JSON) {
            let cluster = raw.entry(id).or_default();
            cluster.commands.extend(vendor.commands);
            cluster.structs.extend(vendor.structs);
            cluster.attr_types.extend(vendor.attr_types);
            cluster.event_types.extend(vendor.event_types);
            cluster.timed_attributes.extend(vendor.timed_attributes);
        }
        raw.into_iter()
            .filter_map(|(cluster_id, cluster)| {
                let cluster_id = cluster_id.parse::<u32>().ok()?;
                // One resolver per cluster: struct definitions are
                // cluster-scoped, and every field naming the same struct
                // should share the one instance.
                let definitions = cluster.structs;
                let mut resolver = Resolver::default();
                let commands = cluster
                    .commands
                    .into_iter()
                    .map(|(name, command)| CommandMeta {
                        id: command.id,
                        timed: command.timed,
                        name: wire_field_name(&name),
                        request_fields: command
                            .req
                            .into_iter()
                            .map(|(field, tag)| (wire_field_name(&field), tag))
                            .collect(),
                        response: if command.resp.is_empty() {
                            FieldKind::Other
                        } else {
                            FieldKind::Struct(Arc::new(StructMeta {
                                name: wire_field_name(&format!("{name}Response")),
                                fields: command
                                    .resp
                                    .iter()
                                    .map(|(field, tag)| (wire_field_name(field), *tag))
                                    .collect(),
                                kinds: resolver.kinds(&command.resp_types, &definitions),
                                omit_null: BTreeSet::new(),
                            }))
                        },
                        request_kinds: resolver.kinds(&command.types, &definitions),
                        omit_null: command.omit_null,
                        large: command.large,
                    })
                    .collect();
                Some((
                    cluster_id,
                    ClusterMeta {
                        commands,
                        attr_kinds: resolver.kinds(&cluster.attr_types, &definitions),
                        event_kinds: resolver.kinds(&cluster.event_types, &definitions),
                        timed_attributes: cluster.timed_attributes,
                    },
                ))
            })
            .collect()
    })
}

pub fn cluster(cluster_id: u32) -> Option<&'static ClusterMeta> {
    registry().get(&cluster_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_loads_every_cluster() {
        assert!(registry().len() > 100, "got {}", registry().len());
    }

    #[test]
    fn resolves_on_off_commands_by_wire_name() {
        let on_off = cluster(6).unwrap();
        assert_eq!(on_off.command("on").unwrap().id, 1);
        assert_eq!(on_off.command("off").unwrap().id, 0);
        assert_eq!(on_off.command("toggle").unwrap().id, 2);
        // Clients from other SDKs spell it differently.
        assert_eq!(on_off.command("Toggle").unwrap().id, 2);
    }

    #[test]
    fn resolves_level_control_payload_fields() {
        let level = cluster(8).unwrap();
        let command = level.command("moveToLevelWithOnOff").unwrap();
        assert_eq!(command.id, 4);
        assert_eq!(command.request_tag("level"), Some(0));
        assert_eq!(command.request_tag("transitionTime"), Some(1));
        assert_eq!(command.request_tag("optionsMask"), Some(2));
        assert_eq!(command.request_tag("nonexistent"), None);
    }

    #[test]
    fn camera_signalling_is_marked_large() {
        assert!(cluster(1363).unwrap().commands.iter().all(|c| c.large));
        assert!(!cluster(6).unwrap().command("on").unwrap().large);
    }

    #[test]
    fn response_fields_are_named_down_to_their_structs() {
        let general_commissioning = cluster(48).unwrap();
        let command = general_commissioning.command("armFailSafe").unwrap();
        let FieldKind::Struct(response) = &command.response else {
            panic!("got {:?}", command.response);
        };
        assert_eq!(response.field(0), Some("errorCode"));
        assert_eq!(response.field(1), Some("debugText"));
        assert_eq!(response.field(2), None);

        let get_user = cluster(257).unwrap().command("getUser").unwrap();
        let FieldKind::Struct(response) = &get_user.response else {
            panic!("got {:?}", get_user.response);
        };
        assert_eq!(response.field(6), Some("credentials"));
        let FieldKind::Struct(credential) = response.kind(6).element() else {
            panic!("got {:?}", response.kind(6));
        };
        assert_eq!(credential.field(1), Some("credentialIndex"));

        // Answered with a status only.
        let toggle = cluster(6).unwrap().command("toggle").unwrap();
        assert_eq!(toggle.response, FieldKind::Other);
    }

    #[test]
    fn event_fields_are_named_down_to_their_structs() {
        let switch = cluster(59).unwrap();
        let FieldKind::Struct(presses) = switch.event_kind(6) else {
            panic!("got {:?}", switch.event_kind(6));
        };
        assert_eq!(presses.field(0), Some("previousPosition"));
        assert_eq!(presses.field(1), Some("totalNumberOfPressesCounted"));

        let access_control = cluster(31).unwrap();
        let FieldKind::Struct(changed) = access_control.event_kind(0) else {
            panic!("got {:?}", access_control.event_kind(0));
        };
        let FieldKind::Struct(entry) = changed.kind(4) else {
            panic!("got {:?}", changed.kind(4));
        };
        assert_eq!(entry.field(1), Some("privilege"));

        // Aqara's VisitCountDelta, which rs-matter does not define.
        let aqara = cluster(0x115F_FC0B).unwrap();
        let FieldKind::Struct(visits) = aqara.event_kind(1) else {
            panic!("got {:?}", aqara.event_kind(1));
        };
        assert_eq!(visits.field(0), Some("countDelta"));

        // PumpConfigurationAndControl's AirDetection says nothing more.
        assert_eq!(*cluster(512).unwrap().event_kind(15), FieldKind::Other);
    }

    #[test]
    fn payload_field_kinds_are_available_for_encoding() {
        let network = cluster(49).unwrap();
        let command = network.command("addOrUpdateThreadNetwork").unwrap();
        let dataset_tag = command.request_tag("operationalDataset").unwrap();
        assert_eq!(*command.request_kind(dataset_tag), FieldKind::Bytes);
        let breadcrumb_tag = command.request_tag("breadcrumb").unwrap();
        assert_eq!(*command.request_kind(breadcrumb_tag), FieldKind::Int);
    }

    #[test]
    fn a_struct_typed_field_carries_its_own_schema() {
        let door_lock = cluster(257).unwrap();
        let command = door_lock.command("setCredential").unwrap();
        let tag = command.request_tag("credential").unwrap();
        let FieldKind::Struct(credential) = command.request_kind(tag) else {
            panic!(
                "credential should be a struct, got {:?}",
                command.request_kind(tag)
            );
        };
        assert_eq!(credential.name, "credentialStruct");
        assert_eq!(credential.tag("credentialType"), Some(0));
        assert_eq!(credential.tag("credentialIndex"), Some(1));
        assert_eq!(*credential.kind(1), FieldKind::Int);
        assert_eq!(credential.tag("nonexistent"), None);
    }

    #[test]
    fn a_list_field_carries_the_kind_of_its_elements() {
        let content_control = cluster(1295).unwrap();
        let command = content_control.command("addBlockApplications").unwrap();
        let tag = command.request_tag("applications").unwrap();
        let kind = command.request_kind(tag);
        assert!(matches!(kind, FieldKind::List(_)), "got {:?}", kind);
        let FieldKind::Struct(app) = kind.element() else {
            panic!("elements should be structs, got {:?}", kind.element());
        };
        assert_eq!(app.tag("catalogVendorID"), Some(0));
    }

    /// The same struct reached from two commands is one instance, so the
    /// table cannot grow a copy per reference.
    #[test]
    fn struct_definitions_are_shared_between_commands() {
        let application_launcher = cluster(1292).unwrap();
        let launch = application_launcher.command("launchApp").unwrap();
        let stop = application_launcher.command("stopApp").unwrap();
        let (FieldKind::Struct(from_launch), FieldKind::Struct(from_stop)) = (
            launch.request_kind(launch.request_tag("application").unwrap()),
            stop.request_kind(stop.request_tag("application").unwrap()),
        ) else {
            panic!("application should be a struct on both commands");
        };
        assert!(Arc::ptr_eq(from_launch, from_stop));
    }

    #[test]
    fn door_lock_commands_carry_their_payload_schema() {
        let door_lock = cluster(257).unwrap();
        let lock = door_lock.command("lockDoor").unwrap();
        assert_eq!(lock.id, 0);
        // Clients send this as PINCode or pinCode depending on their SDK.
        assert_eq!(lock.request_tag("PINCode"), lock.request_tag("pinCode"));
        assert!(lock.request_tag("PINCode").is_some());
    }

    #[test]
    fn attribute_types_drive_signed_encoding() {
        let thermostat = cluster(513).unwrap();
        // OccupiedHeatingSetpoint is int16s, so it must be encoded signed.
        assert_eq!(*thermostat.attribute_kind(18).unwrap(), FieldKind::Signed);
        // SystemMode is enum8, which JSON numbers already cover.
        assert_eq!(*thermostat.attribute_kind(28).unwrap(), FieldKind::Other);
        // An id the registry does not know has no kind.
        assert!(thermostat.attribute_kind(9999).is_none());
    }

    #[test]
    fn octet_string_attributes_decode_as_bytes() {
        // ThreadNetworkDirectory's PreferredExtendedPanID.
        let directory = cluster(1107).unwrap();
        assert_eq!(*directory.attribute_kind(0).unwrap(), FieldKind::Bytes);
    }

    #[test]
    fn signed_command_payload_fields_are_labelled() {
        let thermostat = cluster(513).unwrap();
        let command = thermostat.command("setpointRaiseLower").unwrap();
        // SetpointRaiseLower's amount is int8s.
        let amount_tag = command.request_tag("amount").unwrap();
        assert_eq!(*command.request_kind(amount_tag), FieldKind::Signed);
        // The mode field is an enum, which stays unsigned.
        let mode_tag = command.request_tag("mode").unwrap();
        assert_eq!(*command.request_kind(mode_tag), FieldKind::Other);
    }

    #[test]
    fn measurement_aliases_are_signed() {
        let evse = cluster(153).unwrap();
        let command = evse.command("enableCharging").unwrap();
        for current in ["minimumChargeCurrent", "maximumChargeCurrent"] {
            let tag = command.request_tag(current).unwrap();
            assert_eq!(*command.request_kind(tag), FieldKind::Signed);
        }
    }
}
