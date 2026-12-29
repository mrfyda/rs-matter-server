//! A matterjs-server storage directory, as it looks on disk.
//!
//! The certificates are generated here, not recorded.

use std::io::Write;
use std::path::Path;

use rs_matter::cert::gen::{CertGenerator, CertType, IssuerDN, SubjectDN, VALID_FOREVER};
use rs_matter::cert::{CertRef, MAX_CERT_TLV_AND_ASN1_LEN};
use rs_matter::crypto::{
    default_crypto, CanonPkcPublicKey, CanonPkcSecretKey, Crypto, PublicKey, SecretKey,
    SigningSecretKey,
};
use rs_matter::tlv::TLVElement;
use serde_json::{json, Value};

pub const FABRIC_ID: u64 = 0x1122_3344_5566_7788;
pub const CONTROLLER_NODE_ID: u64 = 112233;
const ROOT_ID: u64 = 10;
const ICAC_ID: u64 = 20;
const VENDOR_ID: u16 = 0xFFF1;

/// A fabric's certificates and keys, as matter.js would hold them.
pub struct Material {
    pub root_cert: Vec<u8>,
    pub root_key: Vec<u8>,
    /// Present only for the three-tier variant.
    pub icac: Vec<u8>,
    pub icac_key: Vec<u8>,
    pub noc: Vec<u8>,
    pub operational_key: Vec<u8>,
    pub ipk: Vec<u8>,
}

/// Build a real fabric's worth of certificates, in the shape matter.js gives them.
///
/// Retried for the same reason the server retries: rs-matter's generators
/// reject a small fraction of random keys, and a test that fails once in two
/// hundred runs is worse than no test.
pub fn generate(with_icac: bool) -> Material {
    let mut last = String::new();
    for _ in 0..5 {
        match generate_once(with_icac) {
            Ok(material) => return material,
            Err(error) => last = error,
        }
    }
    panic!("could not generate fabric material: {}", last);
}

fn generate_once(with_icac: bool) -> Result<Material, String> {
    let crypto = default_crypto(
        rand_core_10::UnwrapErr(getrandom::SysRng),
        rs_matter::dm::devices::test::DAC_PRIVKEY,
    );

    let root = sign(&crypto, CertType::Rcac, ca(ROOT_ID), None)?;
    let icac = if with_icac {
        Some(sign(&crypto, CertType::Icac, ca(ICAC_ID), Some(&root))?)
    } else {
        None
    };
    let controller = SubjectDN {
        node_id: Some(CONTROLLER_NODE_ID),
        fabric_id: Some(FABRIC_ID),
        cat_ids: &[],
        ca_id: None,
    };
    let signer = icac.as_ref().unwrap_or(&root);
    let noc = sign(&crypto, CertType::Noc, controller, Some(signer))?;

    let (icac, icac_key) = icac.map(|icac| (icac.cert, icac.key)).unwrap_or_default();
    Ok(Material {
        root_cert: root.cert,
        root_key: root.key,
        icac,
        icac_key,
        noc: noc.cert,
        operational_key: noc.key,
        ipk: (0u8..16).collect(),
    })
}

/// The subject of a CA as matter.js writes it: without the fabric id, which the
/// Matter spec leaves optional there.
fn ca(id: u64) -> SubjectDN<'static> {
    SubjectDN {
        node_id: None,
        fabric_id: None,
        cat_ids: &[],
        ca_id: Some(id),
    }
}

struct Signed {
    cert: Vec<u8>,
    key: Vec<u8>,
}

/// A new key and a certificate for it, signed by a CA or, for a root, by itself.
fn sign<C: Crypto>(
    crypto: &C,
    cert_type: CertType,
    subject: SubjectDN<'_>,
    signer: Option<&Signed>,
) -> Result<Signed, String> {
    let failed = |e: rs_matter::error::Error| format!("{:?}", e.code());
    let secret_key = crypto.generate_secret_key().map_err(failed)?;
    let mut key = CanonPkcSecretKey::new();
    secret_key.write_canon(&mut key).map_err(failed)?;
    let mut public_key = CanonPkcPublicKey::new();
    let public = secret_key.pub_key().map_err(failed)?;
    public.write_canon(&mut public_key).map_err(failed)?;

    let mut issuer = IssuerDN {
        ca_id: None,
        fabric_id: None,
        is_rcac: false,
    };
    let mut signing_key = key.clone();
    let mut signer_public_key = None;
    let signer_cert = signer.map(|signer| CertRef::new(TLVElement::new(&signer.cert)));
    if let (Some(signer), Some(cert)) = (signer, &signer_cert) {
        let id = cert.get_ca_id().map_err(failed)?;
        issuer.ca_id = Some(id);
        issuer.is_rcac = id == ROOT_ID;
        signing_key = signer.key.as_slice().try_into().map_err(failed)?;
        signer_public_key = Some(cert.pubkey().map_err(failed)?.try_into().map_err(failed)?);
    }

    let mut buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
    let len = CertGenerator::new(&mut buf)
        .generate(
            crypto,
            cert_type,
            &[1],
            VALID_FOREVER,
            subject,
            issuer,
            public_key.reference(),
            signer_public_key,
            &crypto.secret_key(signing_key.reference()).map_err(failed)?,
        )
        .map_err(failed)?;
    Ok(Signed {
        cert: buf[..len].to_vec(),
        key: key.access().to_vec(),
    })
}

// -- writing a matter.js storage directory -------------------------------

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{:02x}", byte)).collect()
}

/// A byte string in matter.js's tagged encoding.
fn tagged_bytes(bytes: &[u8]) -> Value {
    Value::String(format!(
        r#"{{"__object__":"Uint8Array","__value__":"{}"}}"#,
        hex(bytes)
    ))
}

fn tagged_bigint(value: u64) -> Value {
    Value::String(format!(
        r#"{{"__object__":"BigInt","__value__":"{}"}}"#,
        value
    ))
}

/// As stored, optionally carrying matter.js's own compressed fabric id.
fn fabric_config_claiming(material: &Material, compressed_fabric_id: Option<u64>) -> Value {
    let mut fabric = json!({
        "fabricIndex": 1,
        "fabricId": tagged_bigint(FABRIC_ID),
        "nodeId": tagged_bigint(CONTROLLER_NODE_ID),
        "rootNodeId": tagged_bigint(CONTROLLER_NODE_ID),
        "rootVendorId": VENDOR_ID,
        "rootCert": tagged_bytes(&material.root_cert),
        "operationalCert": tagged_bytes(&material.noc),
        "identityProtectionKey": tagged_bytes(&material.ipk),
        "keyPair": {
            "privateKey": tagged_bytes(&material.operational_key),
            "publicKey": tagged_bytes(&[4u8; 65]),
        },
        "label": "Living Room",
    });
    if !material.icac.is_empty() {
        fabric["intermediateCACert"] = tagged_bytes(&material.icac);
    } else {
        // matter.js writes the field as an explicit `undefined`, which is not
        // the same thing as leaving it out.
        fabric["intermediateCACert"] = Value::String(r#"{"__object__":"Undefined"}"#.into());
    }
    if let Some(id) = compressed_fabric_id {
        fabric["operationalId"] = tagged_bytes(&id.to_be_bytes());
    }
    fabric
}

fn credentials_claiming(material: &Material, compressed_fabric_id: Option<u64>) -> Value {
    let mut credentials = json!({
        "fabric": fabric_config_claiming(material, compressed_fabric_id),
        "rootCertId": 0,
        "rootCertBytes": tagged_bytes(&material.root_cert),
        "rootKeyIdentifier": tagged_bytes(&[7u8; 20]),
        "nextCertificateId": 5,
        "rootKeyPair": {
            "privateKey": tagged_bytes(&material.root_key),
            "publicKey": tagged_bytes(&[4u8; 65]),
        },
    });
    if !material.icac.is_empty() {
        credentials["icacCertId"] = json!(1);
        credentials["icacCertBytes"] = tagged_bytes(&material.icac);
        credentials["icacKeyIdentifier"] = tagged_bytes(&[8u8; 20]);
        credentials["icacKeyPair"] = json!({
            "privateKey": tagged_bytes(&material.icac_key),
            "publicKey": tagged_bytes(&[4u8; 65]),
        });
    }
    credentials
}

/// Write a namespace the way the `wal` driver does — a gzipped snapshot plus a
/// log of later commits — which is what matterjs-server writes today.
fn write_wal_namespace(path: &Path, snapshot: Value, commits: &[Value]) {
    std::fs::create_dir_all(path.join("wal")).unwrap();
    std::fs::write(path.join("driver.json"), r#"{"kind":"wal","type":"kv"}"#).unwrap();

    let document = json!({
        "commitId": { "segment": 0, "offset": 0 },
        "ts": 1_700_000_000_000u64,
        "data": snapshot,
    });
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(serde_json::to_string(&document).unwrap().as_bytes())
        .unwrap();
    std::fs::write(path.join("snapshot.json.gz"), encoder.finish().unwrap()).unwrap();

    let lines: Vec<String> = commits
        .iter()
        .map(|commit| serde_json::to_string(commit).unwrap())
        .collect();
    std::fs::write(path.join("wal/00000000.jsonl"), lines.join("\n") + "\n").unwrap();
}

/// Write a namespace the way the older `file` driver does: one file per key.
pub fn write_file_namespace(path: &Path, values: &[(&str, &str, Value)]) {
    std::fs::create_dir_all(path).unwrap();
    for (context, key, value) in values {
        std::fs::write(
            path.join(format!("{}.{}", context, key)),
            serde_json::to_string(value).unwrap(),
        )
        .unwrap();
    }
}

/// A complete source directory: the controller in `wal`, the settings in
/// `file`, which is a mix a real upgrade path produces.
pub fn write_source(root: &Path, material: &Material) {
    write_source_claiming(root, material, None)
}

pub fn write_source_claiming(root: &Path, material: &Material, compressed_fabric_id: Option<u64>) {
    let snapshot = json!({
        "credentials": credentials_claiming(material, compressed_fabric_id),
        // Only the first node is in the snapshot; the second arrives in the
        // log, as it would if it were commissioned after the last snapshot.
        "nodes": { "commissionedNodes": [[tagged_bigint(1), {}]] },
        "nodes.peer1.endpoints.0.commissioning": {
            "peerAddress": { "fabricIndex": 1, "nodeId": tagged_bigint(1) },
            "commissionedAt": 1_700_000_000_000u64,
            "fabricIndexOnPeer": 3,
            "addresses": [
                { "type": "udp", "ip": "fd11::1", "port": 5540 },
                { "type": "udp", "ip": "fd11::2", "port": 5540 }
            ],
        },
    });

    let commits = vec![
        // Offset 0 is covered by the snapshot: a reader that replays it anyway
        // would resurrect a node the user removed.
        json!({ "ts": 1, "ops": [
            { "op": "upd", "key": "nodes", "values": { "commissionedNodes": [[tagged_bigint(99), {}]] } }
        ] }),
        json!({ "ts": 2, "ops": [
            { "op": "upd", "key": "nodes", "values": {
                "commissionedNodes": [[tagged_bigint(1), {}], [tagged_bigint(2), {}]]
            } },
            { "op": "upd", "key": "nodes.peer2.endpoints.0.commissioning", "values": {
                "peerAddress": { "fabricIndex": 1, "nodeId": tagged_bigint(2) },
                "commissionedAt": 1_700_000_100_000u64
            } }
        ] }),
    ];

    write_wal_namespace(&root.join("server"), snapshot, &commits);

    write_file_namespace(
        &root.join("config"),
        &[
            ("values", "fabricLabel", json!("Living Room")),
            ("values", "nextNodeId", json!(7)),
            ("values", "wifiSsid", json!("home-network")),
            ("values", "wifiCredentials", json!("hunter2")),
            ("values", "threadDataset", json!("0e080000000000010000")),
            (
                "values",
                "additionalWifiCredentials",
                json!([{ "id": "guest", "ssid": "guest-net", "credentials": "letmein" }]),
            ),
        ],
    );
}
