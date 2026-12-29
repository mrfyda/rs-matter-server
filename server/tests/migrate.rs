//! Adopting a matterjs-server installation, end to end.
//!
//! The fixtures here are built from generated certificates, not from recorded
//! bytes, so what is being tested is the whole path a migrating user
//! takes: a matter.js storage directory in, a working fabric plus node list
//! and settings out, and the same fabric still there on the next start.
//!
//! What cannot be tested here is the only thing that finally matters — that a
//! device already commissioned by matterjs-server accepts the imported
//! identity — because that needs the device. What is checked instead is that
//! every value which decides that outcome (root certificate, the controller's
//! NOC and operational key, the IPK, the node and fabric ids) crosses over
//! unchanged.

mod matterjs;

use std::path::Path;

use matterjs::{
    generate, write_file_namespace, write_source, write_source_claiming, CONTROLLER_NODE_ID,
    FABRIC_ID,
};
use rs_matter_server::matter::controller::{
    awaits_import, init_controller, init_controller_with_import, FabricConfig, FabricOrigin,
};
use rs_matter_server::migrate::Import;
use rs_matter_server::storage::NodeStore;
use serde_json::{json, Value};

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

// -- the tests -----------------------------------------------------------

#[test]
fn a_matterjs_installation_is_adopted_whole() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let material = generate(false);
    write_source(source.path(), &material);

    let import = rs_matter_server::migrate::read(source.path(), None).expect("read the source");
    let controller = init_controller_with_import(
        target.path().to_str().unwrap(),
        &FabricConfig::default(),
        Some(&import.fabric),
    )
    .expect("install the imported fabric");
    assert_eq!(controller.origin, FabricOrigin::Imported);
    rs_matter_server::migrate::apply_state(&import, target.path()).expect("write the state");

    // The identity a device checks: same fabric, same controller node, and the
    // root certificate byte for byte.
    let (fabric_id, node_id, root_ca, icac, label) = controller.matter.with_state(|state| {
        let fabric = state.fabrics.iter().next().expect("a fabric");
        (
            fabric.fabric_id(),
            fabric.node_id(),
            fabric.root_ca().to_vec(),
            fabric.icac().to_vec(),
            fabric.label().to_string(),
        )
    });
    assert_eq!(fabric_id, FABRIC_ID);
    assert_eq!(node_id, CONTROLLER_NODE_ID);
    assert_eq!(root_ca, material.root_cert);
    assert!(icac.is_empty(), "matter.js signs NOCs with the root");
    assert_eq!(label, "Living Room");

    // The key that will sign certificates for devices commissioned from now on.
    let issuer = std::fs::read(target.path().join("controller-icac-key.bin")).unwrap();
    assert_eq!(issuer, material.root_key);

    // The node list: both nodes, one from the snapshot and one from the log.
    let nodes = NodeStore::load(target.path().join("nodes.json")).unwrap();
    assert_eq!(nodes.len(), 2);
    let first = nodes.get_stored(1).expect("node 1");
    assert_eq!(first.data.date_commissioned, "2023-11-14T22:13:20.000Z");
    assert_eq!(first.ip_addresses, vec!["fd11::1", "fd11::2"]);
    assert_eq!(first.device_fabric_index, Some(3));
    assert!(
        !first.data.available && first.data.attributes.is_empty(),
        "nothing has been read from the device yet"
    );
    assert!(nodes.contains(2), "a node added after the snapshot");
    assert!(
        !nodes.contains(99),
        "a commit the snapshot already covers must not be replayed"
    );

    // The settings, including the named credential list.
    let config = read_json(&target.path().join("config.json"));
    assert_eq!(config["fabric_label"], "Living Room");
    assert_eq!(config["wifi_ssid"], "home-network");
    assert_eq!(config["wifi_credentials"], "hunter2");
    assert_eq!(config["thread_dataset"], "0e080000000000010000");
    assert_eq!(config["additional_wifi"][0]["id"], "guest");
    assert_eq!(config["additional_wifi"][0]["credentials"], "letmein");
    assert_eq!(
        config["next_node_id"], 7,
        "the source's counter is carried over so ids are never reused"
    );
}

#[test]
fn a_three_tier_fabric_keeps_issuing_through_its_intermediate() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let material = generate(true);
    write_source(source.path(), &material);

    let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
    let controller = init_controller_with_import(
        target.path().to_str().unwrap(),
        &FabricConfig::default(),
        Some(&import.fabric),
    )
    .unwrap();

    let icac = controller
        .matter
        .with_state(|state| state.fabrics.iter().next().unwrap().icac().to_vec());
    assert_eq!(
        icac, material.icac,
        "the intermediate certificate travels with the fabric, because CASE sends it"
    );
    assert_eq!(
        std::fs::read(target.path().join("controller-icac-key.bin")).unwrap(),
        material.icac_key,
        "NOCs must go on being signed by the certificate that signed the last ones"
    );
}

#[test]
fn the_imported_fabric_survives_a_restart_and_the_flag_stays_harmless() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let material = generate(false);
    write_source(source.path(), &material);

    let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
    init_controller_with_import(
        target.path().to_str().unwrap(),
        &FabricConfig::default(),
        Some(&import.fabric),
    )
    .unwrap();
    rs_matter_server::migrate::apply_state(&import, target.path()).unwrap();
    assert!(!awaits_import(target.path()), "the source is done with");

    // A restart with the flag still in place, as it would be in a compose
    // file: the fabric is loaded, not imported again.
    let restarted = init_controller_with_import(
        target.path().to_str().unwrap(),
        &FabricConfig::default(),
        Some(&import.fabric),
    )
    .unwrap();
    assert_eq!(restarted.origin, FabricOrigin::Loaded);
    let (fabric_id, node_id) = restarted.matter.with_state(|state| {
        let fabric = state.fabrics.iter().next().unwrap();
        (fabric.fabric_id(), fabric.node_id())
    });
    assert_eq!(fabric_id, FABRIC_ID);
    assert_eq!(node_id, CONTROLLER_NODE_ID);

    // And a plain start, without the flag, finds the same fabric.
    let plain = init_controller(target.path().to_str().unwrap(), &FabricConfig::default()).unwrap();
    assert_eq!(plain.origin, FabricOrigin::Loaded);
}

#[test]
fn an_import_never_lands_on_a_server_that_already_has_a_fabric() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let material = generate(false);
    write_source(source.path(), &material);

    // A server that has been running on its own fabric.
    let own = init_controller(target.path().to_str().unwrap(), &FabricConfig::default()).unwrap();
    let own_fabric_id = own
        .matter
        .with_state(|state| state.fabrics.iter().next().unwrap().fabric_id());
    drop(own);

    let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
    let controller = init_controller_with_import(
        target.path().to_str().unwrap(),
        &FabricConfig::default(),
        Some(&import.fabric),
    )
    .unwrap();

    assert_eq!(controller.origin, FabricOrigin::Loaded);
    assert_eq!(
        controller
            .matter
            .with_state(|state| state.fabrics.iter().next().unwrap().fabric_id()),
        own_fabric_id,
        "the server's own fabric must not be replaced"
    );
}

fn start(target: &Path, import: Option<&Import>) -> anyhow::Result<FabricOrigin> {
    init_controller_with_import(
        target.to_str().unwrap(),
        &FabricConfig::default(),
        import.map(|import| &import.fabric),
    )
    .map(|controller| controller.origin)
}

/// Killed once the fabric is written, before its nodes and settings are.
#[test]
fn an_interrupted_import_is_finished_by_the_next_start() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    write_source(source.path(), &generate(false));
    let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
    start(target.path(), Some(&import)).unwrap();

    // Without the flag there is nothing to finish it from, and running without
    // the nodes would hand their ids out again.
    let error = start(target.path(), None).unwrap_err().to_string();
    assert!(error.contains("--import-matterjs"), "{}", error);

    assert!(awaits_import(target.path()));
    let origin = start(target.path(), Some(&import)).unwrap();
    assert_eq!(origin, FabricOrigin::Imported);
    rs_matter_server::migrate::apply_state(&import, target.path()).unwrap();

    assert_eq!(start(target.path(), None).unwrap(), FabricOrigin::Loaded);
    let nodes = NodeStore::load(target.path().join("nodes.json")).unwrap();
    assert_eq!(nodes.len(), 2);
    let config = read_json(&target.path().join("config.json"));
    assert_eq!(config["next_node_id"], 7);
}

#[test]
fn an_interrupted_import_is_not_finished_from_another_source() {
    let source = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    write_source(source.path(), &generate(false));
    write_source(other.path(), &generate(false));
    let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
    start(target.path(), Some(&import)).unwrap();

    let before = fingerprint(target.path());
    let import = rs_matter_server::migrate::read(other.path(), None).unwrap();
    assert!(start(target.path(), Some(&import)).is_err());
    assert_eq!(before, fingerprint(target.path()));
}

/// Killed before the fabric is written, and started again without the flag.
#[test]
fn an_import_given_up_before_the_fabric_leaves_an_ordinary_first_start() {
    let target = tempfile::tempdir().unwrap();
    std::fs::write(target.path().join("import-unfinished"), b"").unwrap();

    assert_eq!(start(target.path(), None).unwrap(), FabricOrigin::Created);
    assert_eq!(start(target.path(), None).unwrap(), FabricOrigin::Loaded);
}

/// The signing key left behind may be the only copy.
#[test]
fn an_import_does_not_replace_a_fabric_that_cannot_be_read() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    write_source(source.path(), &generate(false));
    let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
    start(target.path(), None).unwrap();
    std::fs::write(target.path().join("k_0001"), b"not a fabric").unwrap();

    let before = fingerprint(target.path());
    assert!(start(target.path(), Some(&import)).is_err());
    assert_eq!(before, fingerprint(target.path()));
}

#[test]
fn a_credential_that_cannot_be_used_does_not_stop_the_import() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    write_source(source.path(), &generate(false));
    write_file_namespace(
        &source.path().join("config"),
        &[(
            "values",
            "additionalWifiCredentials",
            json!([
                { "id": "open", "ssid": "open-net", "credentials": "" },
                { "id": "guest", "ssid": "guest-net", "credentials": "letmein" },
            ]),
        )],
    );
    let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
    rs_matter_server::migrate::apply_state(&import, target.path()).unwrap();

    let config = read_json(&target.path().join("config.json"));
    assert_eq!(config["additional_wifi"].as_array().unwrap().len(), 1);
    assert_eq!(config["additional_wifi"][0]["id"], "guest");
    assert_eq!(config["thread_dataset"], "0e080000000000010000");
    assert_eq!(config["next_node_id"], 7);
}

#[test]
fn a_source_that_cannot_be_read_fails_before_anything_is_written() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();

    // Storage that exists but holds no fabric — a path pointed at the wrong
    // directory is the likely mistake.
    std::fs::create_dir_all(source.path().join("config")).unwrap();
    std::fs::write(
        source.path().join("config/driver.json"),
        r#"{"kind":"json"}"#,
    )
    .unwrap();
    std::fs::write(
        source.path().join("config/storage.json"),
        r#"{"values":{"fabricLabel":"Home"}}"#,
    )
    .unwrap();

    let error = rs_matter_server::migrate::read(source.path(), None).unwrap_err();
    assert!(
        error.to_string().contains("no controller fabric"),
        "{}",
        error
    );
    assert_eq!(
        std::fs::read_dir(target.path()).unwrap().count(),
        0,
        "the target must be untouched, so a corrected path can still import"
    );
}

#[test]
fn the_source_directory_is_never_modified() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let material = generate(false);
    write_source(source.path(), &material);

    let before = fingerprint(source.path());
    let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
    init_controller_with_import(
        target.path().to_str().unwrap(),
        &FabricConfig::default(),
        Some(&import.fabric),
    )
    .unwrap();
    rs_matter_server::migrate::apply_state(&import, target.path()).unwrap();

    assert_eq!(
        before,
        fingerprint(source.path()),
        "going back to matterjs-server has to remain possible"
    );
}

#[test]
fn the_compressed_fabric_id_is_checked_against_what_the_source_announced() {
    let material = generate(false);

    // What rs-matter derives from these certificates. matter.js derives it the
    // same way, from the root public key and the fabric id.
    let derived = {
        let source = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        write_source(source.path(), &material);
        let import = rs_matter_server::migrate::read(source.path(), None).unwrap();
        let controller = init_controller_with_import(
            target.path().to_str().unwrap(),
            &FabricConfig::default(),
            Some(&import.fabric),
        )
        .unwrap();
        controller
            .matter
            .with_state(|state| state.fabrics.iter().next().unwrap().compressed_fabric_id())
    };

    // A source that announces that id imports.
    let agreeing = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    write_source_claiming(agreeing.path(), &material, Some(derived));
    let import = rs_matter_server::migrate::read(agreeing.path(), None).unwrap();
    assert_eq!(import.fabric.compressed_fabric_id, Some(derived));
    assert!(init_controller_with_import(
        target.path().to_str().unwrap(),
        &FabricConfig::default(),
        Some(&import.fabric),
    )
    .is_ok());

    // One that announces a different id does not: the certificates and the
    // identity the devices know would not be the same fabric.
    let disagreeing = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    write_source_claiming(disagreeing.path(), &material, Some(derived ^ 1));
    let import = rs_matter_server::migrate::read(disagreeing.path(), None).unwrap();
    let error = match init_controller_with_import(
        target.path().to_str().unwrap(),
        &FabricConfig::default(),
        Some(&import.fabric),
    ) {
        Ok(_) => panic!("a fabric that is not the source's fabric must not be installed"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains("do not match"), "{}", error);
}

/// Every file under a directory, with its contents.
fn fingerprint(root: &Path) -> Vec<(String, Vec<u8>)> {
    let mut entries = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                entries.push((
                    path.strip_prefix(root).unwrap().display().to_string(),
                    std::fs::read(&path).unwrap(),
                ));
            }
        }
    }
    entries.sort();
    entries
}
