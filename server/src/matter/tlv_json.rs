//! TLV <-> JSON conversion.
//!
//! The reference server converts Matter values two different ways and clients
//! depend on both:
//!
//! * **Attribute reads** are *tag based*: a struct becomes a JSON object keyed
//!   by each member's TLV context tag, rendered as a decimal string.
//! * **Command (invoke) responses** are *name based*: struct members are keyed
//!   by their wire field names, at every level.
//!
//! Timestamps cross as the device counts them, from 2000-01-01. Home Assistant
//! converts them itself.
//!
//! Octet strings are base64 in both directions. Encoding needs the payload
//! schema for exactly that reason — a JSON string alone cannot say whether it
//! is text or bytes — so JSON is first resolved into a [`TlvNode`] tree using
//! the command metadata, and only then written. That split is also what keeps
//! argument errors reportable as `InvalidArguments` instead of surfacing as an
//! opaque TLV write failure.

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use serde_json::{Map, Value};

use rs_matter::error::Error;
use rs_matter::tlv::{TLVElement, TLVTag, TLVValue, TLVWrite, TlvError};

use crate::protocol::error::ApiError;

use super::clusters::{self, CommandMeta, FieldKind, StructMeta};

// ---------------------------------------------------------------------------
// Decoding: TLV -> JSON
// ---------------------------------------------------------------------------

/// Decode a value the way attribute reports are reported: structs keyed by
/// context tag.
pub fn to_json(element: &TLVElement<'_>) -> Result<Value, Error> {
    decode(element, &FieldKind::Other)
}

/// Decode an invoke response or an event: struct members are keyed by name, as
/// far as `kind` has names for them, and by context tag otherwise.
pub fn to_json_named(element: &TLVElement<'_>, kind: &FieldKind) -> Result<Value, Error> {
    decode(element, kind)
}

fn decode(element: &TLVElement<'_>, kind: &FieldKind) -> Result<Value, Error> {
    Ok(match element.value()? {
        TLVValue::S8(v) => Value::from(v),
        TLVValue::S16(v) => Value::from(v),
        TLVValue::S32(v) => Value::from(v),
        TLVValue::S64(v) => Value::from(v),
        TLVValue::U8(v) => Value::from(v),
        TLVValue::U16(v) => Value::from(v),
        TLVValue::U32(v) => Value::from(v),
        TLVValue::U64(v) => Value::from(v),
        TLVValue::False => Value::Bool(false),
        TLVValue::True => Value::Bool(true),
        TLVValue::F32(v) => Value::from(v),
        TLVValue::F64(v) => Value::from(v),
        TLVValue::Utf8l(v) | TLVValue::Utf16l(v) | TLVValue::Utf32l(v) | TLVValue::Utf64l(v) => {
            Value::String(v.to_string())
        }
        TLVValue::Str8l(v) | TLVValue::Str16l(v) | TLVValue::Str32l(v) | TLVValue::Str64l(v) => {
            Value::String(BASE64.encode(v))
        }
        TLVValue::Null => Value::Null,
        TLVValue::Array => {
            let mut items = Vec::new();
            for child in element.array()?.iter() {
                items.push(decode(&child?, kind.element())?);
            }
            Value::Array(items)
        }
        // Structures and lists both carry tagged members, so both decode to an
        // object; only an array is positional.
        TLVValue::Struct | TLVValue::List => {
            let mut object = Map::new();
            let schema = match kind {
                FieldKind::Struct(schema) => Some(schema),
                _ => None,
            };
            for (index, child) in element.container()?.iter().enumerate() {
                let child = child?;
                let (key, kind) = match child.try_ctx()? {
                    Some(tag) => (
                        schema
                            .and_then(|schema| schema.field(tag as u32))
                            .map_or_else(|| tag.to_string(), str::to_string),
                        schema.map_or(&FieldKind::Other, |schema| schema.kind(tag as u32)),
                    ),
                    // Anonymous members have no name to report; their position
                    // is the only stable key.
                    None => (index.to_string(), &FieldKind::Other),
                };
                object.insert(key, decode(&child, kind)?);
            }
            Value::Object(object)
        }
        TLVValue::EndCnt => Value::Null,
    })
}

// ---------------------------------------------------------------------------
// Encoding: JSON -> TLV
// ---------------------------------------------------------------------------

/// A JSON value resolved against the payload schema, ready to write.
///
/// Building this is fallible (bad base64, unknown field, non-numeric tag);
/// writing it is not, beyond running out of buffer.
#[derive(Clone, Debug, PartialEq)]
pub enum TlvNode {
    Null,
    Bool(bool),
    U64(u64),
    I64(i64),
    F32(f32),
    F64(f64),
    Utf8(String),
    Bytes(Vec<u8>),
    Struct(Vec<(u8, TlvNode)>),
    Array(Vec<TlvNode>),
}

impl TlvNode {
    pub fn write<W: TLVWrite>(&self, w: &mut W, tag: &TLVTag) -> Result<(), TlvError> {
        match self {
            Self::Null => w.null(tag),
            Self::Bool(value) => w.bool(tag, *value),
            Self::U64(value) => w.u64(tag, *value),
            Self::I64(value) => w.i64(tag, *value),
            Self::F32(value) => w.f32(tag, *value),
            Self::F64(value) => w.f64(tag, *value),
            Self::Utf8(value) => w.utf8(tag, value),
            Self::Bytes(value) => w.str(tag, value),
            Self::Struct(members) => {
                w.start_struct(tag)?;
                for (member_tag, node) in members {
                    node.write(w, &TLVTag::Context(*member_tag))?;
                }
                w.end_container()
            }
            Self::Array(items) => {
                w.start_array(tag)?;
                for item in items {
                    item.write(w, &TLVTag::Anonymous)?;
                }
                w.end_container()
            }
        }
    }
}

/// Resolve a JSON value against the kind its field is declared to hold.
///
/// An object is resolved by name when the schema says the field is a struct,
/// and by numeric TLV tag otherwise — which is how a client still reaches a
/// cluster this build has no metadata for.
pub fn from_json(value: &Value, kind: &FieldKind) -> Result<TlvNode, ApiError> {
    Ok(match value {
        Value::Null => TlvNode::Null,
        Value::Bool(value) => TlvNode::Bool(*value),
        Value::Number(number) => {
            let float = number.as_f64().unwrap_or_default();
            if matches!(kind, FieldKind::Signed) {
                TlvNode::I64(number.as_i64().ok_or_else(|| {
                    ApiError::invalid_args("Expected an integer value for a signed field")
                })?)
            } else if matches!(kind, FieldKind::Single) {
                TlvNode::F32(float as f32)
            } else if matches!(kind, FieldKind::Double) {
                TlvNode::F64(float)
            } else if let Some(value) = number.as_u64() {
                TlvNode::U64(value)
            } else if let Some(value) = number.as_i64() {
                TlvNode::I64(value)
            } else {
                TlvNode::F64(float)
            }
        }
        Value::String(text) => {
            if *kind == FieldKind::Bytes {
                TlvNode::Bytes(BASE64.decode(text).map_err(|_| {
                    ApiError::invalid_args(
                        "Expected a base64-encoded string for an octet-string field",
                    )
                })?)
            } else {
                TlvNode::Utf8(text.clone())
            }
        }
        Value::Array(items) => TlvNode::Array(
            items
                .iter()
                .map(|item| from_json(item, kind.element()))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(members) => match kind {
            FieldKind::Struct(schema) => struct_from_json(schema, members)?,
            _ => {
                let mut resolved = Vec::with_capacity(members.len());
                for (key, member) in members {
                    let tag = key.parse::<u8>().map_err(|_| {
                        ApiError::invalid_args(format!(
                            "Struct field '{}' must be addressed by its numeric TLV tag",
                            key
                        ))
                    })?;
                    resolved.push((tag, from_json(member, &FieldKind::Other)?));
                }
                resolved.sort_by_key(|(tag, _)| *tag);
                TlvNode::Struct(resolved)
            }
        },
    })
}

/// Resolve a nested struct whose fields the schema names.
///
/// A numeric key still works, so a payload written against an older build —
/// or against a field this one has no name for — keeps encoding the same way.
fn struct_from_json(
    schema: &StructMeta,
    members: &Map<String, Value>,
) -> Result<TlvNode, ApiError> {
    let mut resolved = Vec::with_capacity(members.len());
    for (key, member) in members {
        let tag = match schema.tag(key) {
            Some(tag) => tag,
            None if member.is_null() && key.parse::<u32>().is_err() => continue,
            None => key.parse::<u32>().map_err(|_| {
                ApiError::invalid_args(format!(
                    "Unknown field '{}' for struct '{}'",
                    key, schema.name
                ))
            })?,
        };
        let tag = u8::try_from(tag).map_err(|_| {
            ApiError::invalid_args(format!("Field '{}' has an out-of-range TLV tag", key))
        })?;
        if member.is_null() && schema.omits_null(tag as u32) {
            continue;
        }
        resolved.push((tag, from_json(member, schema.kind(tag as u32))?));
    }
    resolved.sort_by_key(|(tag, _)| *tag);
    Ok(TlvNode::Struct(resolved))
}

/// Resolve a `device_command` payload, whose top-level fields are named.
///
/// Unknown field names are rejected rather than dropped: silently sending a
/// command without the parameter the caller asked for is worse than an error.
/// A null asks for nothing: clients send one for every field without a value,
/// those of a newer Matter model included.
pub fn command_payload_from_json(
    command: &CommandMeta,
    payload: &Value,
) -> Result<TlvNode, ApiError> {
    let members = match payload {
        Value::Null => return Ok(TlvNode::Struct(Vec::new())),
        Value::Object(members) => members,
        _ => return Err(ApiError::invalid_args("payload must be an object")),
    };

    let mut resolved = Vec::with_capacity(members.len());
    for (name, value) in members {
        let tag = match command.request_tag(name) {
            Some(tag) => tag,
            None if value.is_null() && name.parse::<u32>().is_err() => continue,
            // Numeric keys address a field directly, which is how a client
            // reaches a command this build has no metadata for.
            None => name.parse::<u32>().map_err(|_| {
                ApiError::invalid_args(format!(
                    "Unknown field '{}' for command '{}'",
                    name, command.name
                ))
            })?,
        };
        let tag = u8::try_from(tag).map_err(|_| {
            ApiError::invalid_args(format!("Field '{}' has an out-of-range TLV tag", name))
        })?;
        if value.is_null() && command.omits_null(tag as u32) {
            continue;
        }
        resolved.push((tag, from_json(value, command.request_kind(tag as u32))?));
    }
    resolved.sort_by_key(|(tag, _)| *tag);
    Ok(TlvNode::Struct(resolved))
}

/// Encode an attribute value for a write, as the kind the registry gives the
/// attribute.
pub fn attribute_value_from_json(
    cluster_id: u32,
    attribute_id: u32,
    value: &Value,
) -> Result<TlvNode, ApiError> {
    let kind = clusters::cluster(cluster_id)
        .and_then(|cluster| cluster.attribute_kind(attribute_id))
        .unwrap_or(&FieldKind::Other);
    from_json(value, kind)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_matter::utils::storage::WriteBuf;
    use serde_json::json;

    /// Write a node and read it straight back, which is the only way to be
    /// sure the encoder and the decoder agree on the wire form.
    fn encode(node: &TlvNode, buf: &mut [u8]) -> usize {
        let mut writer = WriteBuf::new(buf);
        node.write(&mut writer, &TLVTag::Anonymous).unwrap();
        writer.get_tail()
    }

    fn roundtrip(node: &TlvNode) -> Value {
        let mut buf = [0u8; 512];
        let len = encode(node, &mut buf);
        to_json(&TLVElement::new(&buf[..len])).unwrap()
    }

    #[test]
    fn scalars_round_trip() {
        assert_eq!(roundtrip(&TlvNode::Bool(true)), json!(true));
        assert_eq!(roundtrip(&TlvNode::U64(42)), json!(42));
        assert_eq!(roundtrip(&TlvNode::I64(-7)), json!(-7));
        assert_eq!(roundtrip(&TlvNode::Utf8("ACME".into())), json!("ACME"));
        assert_eq!(roundtrip(&TlvNode::Null), Value::Null);
    }

    #[test]
    fn octet_strings_are_base64_on_the_wire() {
        let node = TlvNode::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]);
        assert_eq!(roundtrip(&node), json!("3q2+7w=="));
    }

    #[test]
    fn structs_are_keyed_by_tag_and_arrays_are_positional() {
        let node = TlvNode::Struct(vec![
            (0, TlvNode::U64(1)),
            (2, TlvNode::Array(vec![TlvNode::U64(7), TlvNode::U64(8)])),
        ]);
        assert_eq!(roundtrip(&node), json!({ "0": 1, "2": [7, 8] }));
    }

    #[test]
    fn nested_structs_keep_tag_keys() {
        let node = TlvNode::Struct(vec![(
            1,
            TlvNode::Struct(vec![(0, TlvNode::Utf8("inner".into()))]),
        )]);
        assert_eq!(roundtrip(&node), json!({ "1": { "0": "inner" } }));
    }

    /// Home Assistant looks up the credentials of a lock's user by name.
    #[test]
    fn a_response_is_keyed_by_name_at_every_level() {
        let credential =
            |kind, index| TlvNode::Struct(vec![(0, TlvNode::U64(kind)), (1, TlvNode::U64(index))]);
        let node = TlvNode::Struct(vec![
            (0, TlvNode::U64(3)),
            (1, TlvNode::Null),
            (6, TlvNode::Array(vec![credential(1, 2), credential(2, 4)])),
            // Newer than the registry.
            (200, TlvNode::Struct(vec![(0, TlvNode::Bool(true))])),
        ]);
        let mut buf = [0u8; 256];
        let len = encode(&node, &mut buf);
        let element = TLVElement::new(&buf[..len]);

        let door_lock = crate::matter::clusters::cluster(257).unwrap();
        let get_user = door_lock.command("getUser").unwrap();
        assert_eq!(
            to_json_named(&element, &get_user.response).unwrap(),
            json!({
                "userIndex": 3,
                "userName": null,
                "credentials": [
                    { "credentialType": 1, "credentialIndex": 2 },
                    { "credentialType": 2, "credentialIndex": 4 },
                ],
                "200": { "0": true },
            })
        );
    }

    /// Home Assistant sends every field, with null for those it has no value
    /// for. A lock refuses a null `PINCode`, which may only be left out, but
    /// wants to see the nulls of `SetUser`.
    #[test]
    fn a_null_is_left_out_only_where_the_field_cannot_hold_one() {
        let door_lock = crate::matter::clusters::cluster(257).unwrap();
        let encoded = |command: &str, payload| {
            command_payload_from_json(door_lock.command(command).unwrap(), &payload).unwrap()
        };
        assert_eq!(
            encoded("lockDoor", json!({ "PINCode": null })),
            TlvNode::Struct(Vec::new())
        );
        assert_eq!(
            encoded("lockDoor", json!({ "PINCode": "MTIzNA==" })),
            TlvNode::Struct(vec![(0, TlvNode::Bytes(b"1234".to_vec()))])
        );
        assert_eq!(
            encoded("setUser", json!({ "userIndex": 1, "userName": null })),
            TlvNode::Struct(vec![(1, TlvNode::U64(1)), (2, TlvNode::Null)])
        );
    }

    #[test]
    fn command_payloads_resolve_field_names_to_tags() {
        let level = crate::matter::clusters::cluster(8).unwrap();
        let command = level.command("moveToLevelWithOnOff").unwrap();
        let payload = json!({ "level": 128, "transitionTime": 10 });
        let node = command_payload_from_json(command, &payload).unwrap();
        assert_eq!(
            node,
            TlvNode::Struct(vec![(0, TlvNode::U64(128)), (1, TlvNode::U64(10))])
        );
    }

    #[test]
    fn command_payloads_accept_numeric_tags_and_reject_unknown_names() {
        let level = crate::matter::clusters::cluster(8).unwrap();
        let command = level.command("moveToLevelWithOnOff").unwrap();
        assert!(command_payload_from_json(command, &json!({ "0": 5 })).is_ok());
        let error = command_payload_from_json(command, &json!({ "brightness": 5 })).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(error.details.contains("Unknown field 'brightness'"));
    }

    #[test]
    fn nested_payload_structs_resolve_their_field_names() {
        let door_lock = crate::matter::clusters::cluster(257).unwrap();
        let command = door_lock.command("setCredential").unwrap();
        let payload = json!({
            "operationType": 0,
            "credential": { "credentialType": 1, "credentialIndex": 2 },
            "credentialData": "3q2+7w==",
        });
        let node = command_payload_from_json(command, &payload).unwrap();
        assert_eq!(
            node,
            TlvNode::Struct(vec![
                (0, TlvNode::U64(0)),
                (
                    1,
                    TlvNode::Struct(vec![(0, TlvNode::U64(1)), (1, TlvNode::U64(2))])
                ),
                (2, TlvNode::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF])),
            ])
        );
    }

    #[test]
    fn nested_structs_still_accept_numeric_tags() {
        let door_lock = crate::matter::clusters::cluster(257).unwrap();
        let command = door_lock.command("setCredential").unwrap();
        let named = json!({ "credential": { "credentialType": 1, "credentialIndex": 2 } });
        let numeric = json!({ "1": { "0": 1, "1": 2 } });
        assert_eq!(
            command_payload_from_json(command, &named).unwrap(),
            command_payload_from_json(command, &numeric).unwrap()
        );
    }

    #[test]
    fn an_unknown_nested_field_names_the_struct_it_was_meant_for() {
        let door_lock = crate::matter::clusters::cluster(257).unwrap();
        let command = door_lock.command("setCredential").unwrap();
        let payload = json!({ "credential": { "kind": 1 } });
        let error = command_payload_from_json(command, &payload).unwrap_err();
        assert_eq!(error.code.as_i64(), 8);
        assert!(
            error.details.contains("Unknown field 'kind'")
                && error.details.contains("credentialStruct"),
            "{}",
            error.details
        );
    }

    /// A client with a newer Matter model sends null for its new fields too.
    #[test]
    fn a_null_for_an_unknown_field_is_left_out() {
        let door_lock = crate::matter::clusters::cluster(257).unwrap();
        let command = door_lock.command("setCredential").unwrap();
        let encoded = |new_field: Value| {
            let credential = json!({ "credentialIndex": 2, "newField": new_field });
            let nested = command_payload_from_json(command, &json!({ "credential": credential }));
            let payload = json!({ "userIndex": 3, "newField": new_field });
            (nested, command_payload_from_json(command, &payload))
        };

        let (nested, top) = encoded(Value::Null);
        let credential = TlvNode::Struct(vec![(1, TlvNode::U64(2))]);
        assert_eq!(nested.unwrap(), TlvNode::Struct(vec![(1, credential)]));
        assert_eq!(top.unwrap(), TlvNode::Struct(vec![(3, TlvNode::U64(3))]));

        let (nested, top) = encoded(json!(false));
        for error in [nested.unwrap_err(), top.unwrap_err()] {
            assert_eq!(error.code.as_i64(), 8);
            assert!(error.details.contains("Unknown field 'newField'"));
        }
    }

    #[test]
    fn a_list_of_structs_resolves_every_element() {
        let content_control = crate::matter::clusters::cluster(1295).unwrap();
        let command = content_control.command("addBlockApplications").unwrap();
        let payload = json!({
            "applications": [
                { "catalogVendorID": 1, "applicationID": "one" },
                { "catalogVendorID": 2, "applicationID": "two" },
            ]
        });
        let node = command_payload_from_json(command, &payload).unwrap();
        assert_eq!(
            node,
            TlvNode::Struct(vec![(
                0,
                TlvNode::Array(vec![
                    TlvNode::Struct(vec![(0, TlvNode::U64(1)), (1, TlvNode::Utf8("one".into()))]),
                    TlvNode::Struct(vec![(0, TlvNode::U64(2)), (1, TlvNode::Utf8("two".into()))]),
                ])
            )])
        );
    }

    /// `DSTOffsetStruct.Offset` is an `int32`. Sent as an unsigned element, a
    /// connectedhomeip device fails to decode the payload and answers the whole
    /// command with INVALID_COMMAND — the IKEA ALPSTUGA did. The epoch fields
    /// beside it are unsigned and must stay so, `null` included.
    #[test]
    fn signed_fields_encode_signed_whatever_the_sign_of_the_value() {
        let time_sync = crate::matter::clusters::cluster(56).unwrap();
        let command = time_sync.command("setDstOffset").unwrap();
        let payload = json!({
            "dstOffset": [
                { "offset": 3600, "validStarting": 0, "validUntil": 852_080_400_000_000u64 },
                { "offset": 0, "validStarting": 852_080_400_000_000u64, "validUntil": null },
            ]
        });
        let node = command_payload_from_json(command, &payload).unwrap();
        assert_eq!(
            node,
            TlvNode::Struct(vec![(
                0,
                TlvNode::Array(vec![
                    TlvNode::Struct(vec![
                        (0, TlvNode::I64(3600)),
                        (1, TlvNode::U64(0)),
                        (2, TlvNode::U64(852_080_400_000_000)),
                    ]),
                    TlvNode::Struct(vec![
                        (0, TlvNode::I64(0)),
                        (1, TlvNode::U64(852_080_400_000_000)),
                        (2, TlvNode::Null),
                    ]),
                ])
            )])
        );

        let command = time_sync.command("setTimeZone").unwrap();
        let payload =
            json!({ "timeZone": [{ "offset": 3600, "validAt": 0, "name": "Europe/Prague" }] });
        let TlvNode::Struct(fields) = command_payload_from_json(command, &payload).unwrap() else {
            panic!("a payload is a struct");
        };
        let TlvNode::Array(zones) = &fields[0].1 else {
            panic!("timeZone is a list");
        };
        assert_eq!(
            zones[0],
            TlvNode::Struct(vec![
                (0, TlvNode::I64(3600)),
                (1, TlvNode::U64(0)),
                (2, TlvNode::Utf8("Europe/Prague".into())),
            ])
        );
    }

    #[test]
    fn octet_string_payload_fields_are_base64_decoded() {
        let network = crate::matter::clusters::cluster(49).unwrap();
        let command = network.command("addOrUpdateThreadNetwork").unwrap();
        let node = command_payload_from_json(command, &json!({ "operationalDataset": "3q2+7w==" }))
            .unwrap();
        assert_eq!(
            node,
            TlvNode::Struct(vec![(0, TlvNode::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]))])
        );

        let error =
            command_payload_from_json(command, &json!({ "operationalDataset": "not base64!" }))
                .unwrap_err();
        assert!(error.details.contains("base64"));
    }

    #[test]
    fn an_empty_payload_encodes_as_an_empty_struct() {
        let on_off = crate::matter::clusters::cluster(6).unwrap();
        let command = on_off.command("toggle").unwrap();
        assert_eq!(
            command_payload_from_json(command, &Value::Null).unwrap(),
            TlvNode::Struct(Vec::new())
        );
        assert_eq!(
            command_payload_from_json(command, &json!({})).unwrap(),
            TlvNode::Struct(Vec::new())
        );
    }

    #[test]
    fn attribute_writes_address_struct_fields_by_tag() {
        // Basic Information's NodeLabel.
        let node = attribute_value_from_json(40, 5, &json!({ "1": 5, "0": "text" })).unwrap();
        assert_eq!(
            node,
            TlvNode::Struct(vec![
                (0, TlvNode::Utf8("text".into())),
                (1, TlvNode::U64(5))
            ])
        );
        let error = attribute_value_from_json(40, 5, &json!({ "label": 5 })).unwrap_err();
        assert!(error.details.contains("numeric TLV tag"));
    }

    /// Home Assistant adds the 30 years from 1970 to 2000 itself.
    #[test]
    fn timestamps_are_passed_on_as_the_device_counts_them() {
        // EnergyEvse::NextChargeStartTime and TimeSynchronization::UTCTime.
        for (cluster, attribute, value) in [(153, 35, 53_315_200), (56, 0, 53_315_200_000_000)] {
            let written = attribute_value_from_json(cluster, attribute, &json!(value)).unwrap();
            assert_eq!(written, TlvNode::U64(value));
            assert_eq!(roundtrip(&written), json!(value));
        }
    }

    #[test]
    fn signed_attributes_encode_as_signed_tlv() {
        // Thermostat's OccupiedHeatingSetpoint is int16s: 21.00 °C in hundredths.
        let node = attribute_value_from_json(513, 18, &json!(2100)).unwrap();
        assert_eq!(node, TlvNode::I64(2100));

        let mut buf = [0u8; 8];
        let len = encode(&node, &mut buf);
        // Anonymous S16: control byte 0x01, then little-endian 2100.
        assert_eq!(&buf[..len], &[0x01, 0x34, 0x08]);

        // The same value on an unsigned attribute keeps the old encoding.
        let len = encode(&TlvNode::U64(2100), &mut buf);
        assert_eq!(&buf[..len], &[0x05, 0x34, 0x08]);
    }

    #[test]
    fn signed_attributes_refuse_non_integer_values() {
        let error = attribute_value_from_json(513, 18, &json!(21.5)).unwrap_err();
        assert!(error.details.contains("integer"));
    }

    /// A strict device refuses a double for a single, and an integer for either.
    #[test]
    fn floats_keep_the_width_of_their_field_even_for_a_whole_number() {
        let wire = |node: &TlvNode| {
            let mut buf = [0u8; 16];
            let len = encode(node, &mut buf);
            buf[..len].to_vec()
        };
        // UnitTesting's FloatSingle and FloatDouble.
        for value in [json!(2), json!(-1.5)] {
            let float = value.as_f64().unwrap();
            let single = attribute_value_from_json(0xFFF1_FC05, 23, &value).unwrap();
            let double = attribute_value_from_json(0xFFF1_FC05, 24, &value).unwrap();
            assert_eq!(wire(&single)[1..], (float as f32).to_le_bytes());
            assert_eq!(wire(&double)[1..], float.to_le_bytes());
        }

        // The size of a ContentLauncher background is in standard doubles.
        let launcher = crate::matter::clusters::cluster(1290).unwrap();
        let background = json!({ "size": { "width": 2, "height": 1.5, "metric": 0 } });
        let payload = json!({ "brandingInformation": { "background": background } });
        let holding = |tag, node| TlvNode::Struct(vec![(tag, node)]);
        let size = TlvNode::Struct(vec![
            (0, TlvNode::F64(2.0)),
            (1, TlvNode::F64(1.5)),
            (2, TlvNode::U64(0)),
        ]);
        assert_eq!(
            command_payload_from_json(launcher.command("launchUrl").unwrap(), &payload).unwrap(),
            holding(2, holding(1, holding(2, size)))
        );
    }

    /// rs-matter does not define these; the reference's own definitions do.
    #[test]
    fn vendor_clusters_encode_by_name_and_kind() {
        const HEIMAN: u32 = 0x120B_FC01;
        const AQARA_SENSING: u32 = 0x115F_FC0A;
        const HEIMAN_CLIMATE: u32 = 0x120B_FE90;
        const EVE: u32 = 0x130A_FC01;
        let command = |cluster, name: &str, payload| {
            let cluster = crate::matter::clusters::cluster(cluster).unwrap();
            command_payload_from_json(cluster.command(name).unwrap(), &payload).unwrap()
        };
        assert_eq!(
            command(HEIMAN, "MutingSensor", json!({ "mutingTime": 60 })),
            TlvNode::Struct(vec![(0, TlvNode::U64(60))])
        );
        let zone = TlvNode::Struct(vec![(2, TlvNode::Bytes(vec![0xDE, 0xAD]))]);
        assert_eq!(
            command(
                AQARA_SENSING,
                "AppendZone",
                json!({ "zone": { "zoneBitmask": "3q0=" } })
            ),
            TlvNode::Struct(vec![(0, zone)])
        );

        let written = |cluster, attribute, value| {
            attribute_value_from_json(cluster, attribute, &value).unwrap()
        };
        assert_eq!(written(HEIMAN_CLIMATE, 0, json!(150)), TlvNode::I64(150));
        let set_config = written(EVE, 0x130A_0001, json!("3q0="));
        assert_eq!(set_config, TlvNode::Bytes(vec![0xDE, 0xAD]));

        // Apple's presets in the standard Thermostat, whose own attributes stay.
        let preset = json!([{ "presetHandle": "3q0=", "systemMode": 4, "enabled": true }]);
        assert_eq!(
            written(513, 0x1349_0010, preset),
            TlvNode::Array(vec![TlvNode::Struct(vec![
                (0, TlvNode::Bytes(vec![0xDE, 0xAD])),
                (1, TlvNode::U64(4)),
                (2, TlvNode::Bool(true)),
            ])])
        );
        assert_eq!(written(513, 18, json!(2100)), TlvNode::I64(2100));
    }

    #[test]
    fn octet_string_attributes_are_base64_decoded() {
        // ThreadNetworkDirectory's PreferredExtendedPanID.
        let node = attribute_value_from_json(1107, 0, &json!("3q2+7w==")).unwrap();
        assert_eq!(node, TlvNode::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]));
    }

    #[test]
    fn list_attributes_encode_their_struct_fields_by_kind() {
        // Thermostat's Presets, addressed by tag as a read reports them. A
        // cooling setpoint cannot be null, a name can.
        let presets = json!([{ "0": "3q0=", "1": 1, "2": null, "3": null, "4": 2000, "5": null }]);
        let encoded = TlvNode::Array(vec![TlvNode::Struct(vec![
            (0, TlvNode::Bytes(vec![0xDE, 0xAD])),
            (1, TlvNode::U64(1)),
            (2, TlvNode::Null),
            (4, TlvNode::I64(2000)),
            (5, TlvNode::Null),
        ])]);
        assert_eq!(
            attribute_value_from_json(513, 80, &presets).unwrap(),
            encoded
        );
    }
}
