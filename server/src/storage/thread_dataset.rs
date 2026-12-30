//! Minimal Thread operational dataset decoder.
//!
//! A dataset is a flat MeshCoP TLV sequence: one type byte, one length byte,
//! then the value. Only the fields the protocol surfaces are decoded — the
//! network name and extended PAN id for credential summaries, and what it takes
//! to become the network's commissioner.

/// MeshCoP TLV types used here.
const TLV_EXT_PAN_ID: u8 = 2;
const TLV_NETWORK_NAME: u8 = 3;
const TLV_PSKC: u8 = 4;
const TLV_NETWORK_KEY: u8 = 5;
const TLV_MESH_LOCAL_PREFIX: u8 = 7;

/// A length byte of 0xFF introduces a 16-bit extended length.
const EXTENDED_LENGTH_MARKER: u8 = 0xFF;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OperationalDataset {
    pub network_name: Option<String>,
    /// Uppercase hex, as the reference reports it.
    pub ext_pan_id: Option<String>,
    pub has_pskc: bool,
    pub has_network_key: bool,
}

impl OperationalDataset {
    /// The extended PAN id as raw bytes.
    ///
    /// `ConnectNetwork` identifies a Thread network by these bytes, where a
    /// Wi-Fi network is identified by its SSID. Kept here so hex handling
    /// stays in one place.
    pub fn ext_pan_id_bytes(&self) -> Option<Vec<u8>> {
        self.ext_pan_id.as_deref().and_then(from_hex)
    }
}

/// Split a Thread TLV sequence into types and values. `None` when the framing is
/// malformed.
pub fn tlvs(mut bytes: &[u8]) -> Option<Vec<(u8, &[u8])>> {
    let mut found = Vec::new();
    while let [tlv_type, length, rest @ ..] = bytes {
        let (length, rest) = match (*length, rest) {
            (EXTENDED_LENGTH_MARKER, [high, low, rest @ ..]) => {
                (usize::from(u16::from_be_bytes([*high, *low])), rest)
            }
            (EXTENDED_LENGTH_MARKER, _) => return None,
            (length, rest) => (usize::from(length), rest),
        };
        let (value, rest) = rest.split_at_checked(length)?;
        found.push((*tlv_type, value));
        bytes = rest;
    }
    bytes.is_empty().then_some(found)
}

/// Parse a hex-encoded dataset. Returns `None` when the hex or the TLV framing
/// is malformed; callers degrade to an id-only summary rather than failing the
/// request, matching the reference.
pub fn decode(hex_dataset: &str) -> Option<OperationalDataset> {
    let bytes = from_hex(hex_dataset)?;
    let mut dataset = OperationalDataset::default();
    for (tlv_type, value) in tlvs(&bytes)? {
        match tlv_type {
            TLV_NETWORK_NAME => {
                dataset.network_name = std::str::from_utf8(value).ok().map(str::to_string)
            }
            TLV_EXT_PAN_ID => dataset.ext_pan_id = Some(crate::hex::encode(value)),
            TLV_PSKC => dataset.has_pskc = !value.iter().all(|&b| b == 0),
            TLV_NETWORK_KEY => dataset.has_network_key = !value.iter().all(|&b| b == 0),
            _ => {}
        }
    }
    Some(dataset)
}

/// What a dataset holds for becoming its network's commissioner. It has no
/// `Debug`, so that the PSKc cannot end up in a log.
#[derive(Clone, PartialEq, Eq)]
pub struct CommissionerCredentials {
    pub pskc: [u8; 16],
    pub mesh_local_prefix: [u8; 8],
}

/// `None` for a dataset without a PSKc, or with one of zeroes, which stands for
/// none.
pub fn commissioner_credentials(hex_dataset: &str) -> Option<CommissionerCredentials> {
    let bytes = from_hex(hex_dataset)?;
    let tlvs = tlvs(&bytes)?;
    let value = |wanted| {
        let found = tlvs.iter().find(|(tlv_type, _)| *tlv_type == wanted);
        found.map(|(_, value)| *value)
    };
    let pskc: [u8; 16] = value(TLV_PSKC)?.try_into().ok()?;
    (pskc != [0; 16]).then_some(CommissionerCredentials {
        pskc,
        mesh_local_prefix: value(TLV_MESH_LOCAL_PREFIX)?.try_into().ok()?,
    })
}

/// Decode a hex string. Public because commissioning needs the dataset as raw
/// bytes to hand to `AddOrUpdateThreadNetwork`.
pub fn from_hex(hex: &str) -> Option<Vec<u8>> {
    crate::hex::decode(hex).filter(|bytes| !bytes.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Network name "MyThreadNet", ext PAN id 1122334455667788, plus a
    /// non-zero PSKc and network key.
    fn sample() -> String {
        let name = "MyThreadNet";
        let name_hex: String = name.bytes().map(|b| format!("{:02x}", b)).collect();
        format!(
            "0208{}03{:02x}{}04{:02x}{}05{:02x}{}",
            "1122334455667788",
            name.len(),
            name_hex,
            16,
            "000102030405060708090a0b0c0d0e0f",
            16,
            "0f0e0d0c0b0a09080706050403020100"
        )
    }

    #[test]
    fn decodes_name_and_ext_pan_id() {
        let dataset = decode(&sample()).unwrap();
        assert_eq!(dataset.network_name.as_deref(), Some("MyThreadNet"));
        assert_eq!(dataset.ext_pan_id.as_deref(), Some("1122334455667788"));
    }

    #[test]
    fn all_zero_secrets_do_not_enable_meshcop() {
        let dataset =
            decode("0410000000000000000000000000000000000510ffffffffffffffffffffffffffffffff")
                .unwrap();
        assert!(!dataset.has_pskc);
        assert!(dataset.has_network_key);
    }

    #[test]
    fn only_a_dataset_with_a_pskc_and_a_prefix_makes_a_commissioner() {
        let prefix = "0708fd3a13edf8001b5f";
        let credentials = commissioner_credentials(&(sample() + prefix)).unwrap();
        assert_eq!(credentials.pskc[..4], [0, 1, 2, 3]);
        assert_eq!(credentials.mesh_local_prefix[..3], [0xfd, 0x3a, 0x13]);

        assert!(commissioner_credentials(&sample()).is_none());
        assert!(commissioner_credentials(prefix).is_none());
        let zeroes = format!("0410{}{}", "00".repeat(16), prefix);
        assert!(commissioner_credentials(&zeroes).is_none());
    }

    #[test]
    fn a_tlv_can_have_an_extended_length() {
        let mut bytes = vec![48, 0xff, 1, 0];
        bytes.extend([7; 256]);
        bytes.extend([49, 1, 9]);
        let found = tlvs(&bytes).unwrap();
        assert_eq!(found, [(48, &[7u8; 256][..]), (49, &[9][..])]);
        assert!(tlvs(&[48, 0xff, 1]).is_none());
        assert!(tlvs(&[48]).is_none());
    }

    #[test]
    fn malformed_datasets_decode_to_none() {
        assert!(decode("zz").is_none());
        assert!(decode("0208112233").is_none(), "truncated value");
        assert!(decode("020").is_none(), "odd length");
    }

    #[test]
    fn hex_validation_matches_the_documented_rule() {
        assert!(from_hex("00ff").is_some());
        assert!(from_hex("").is_none());
        assert!(from_hex("abc").is_none());
        assert!(from_hex("zz").is_none());
    }
}
