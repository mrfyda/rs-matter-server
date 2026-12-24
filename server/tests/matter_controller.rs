//! Integration tests for the Matter controller initialization.
//!
//! Verifies that we can create a new fabric, persist it to a temp directory,
//! and load it back on a second invocation.

use rs_matter_server::matter::controller::{init_matter, persist_fabric, FabricConfig};

/// Test 1: Create a new fabric and verify it's installed.
#[test]
fn test_create_fabric() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let path = tmp.path().to_str().unwrap().to_string();
    let config = FabricConfig::default();

    let matter = init_matter(&path, &config).expect("init_matter");

    // Verify a fabric is installed.
    assert!(matter.has_fabrics(), "expected a fabric to be installed");

    // Verify the fabric ID matches our config.
    let fabric_id = matter.with_state(|state| state.fabrics.iter().next().map(|f| f.fabric_id()));
    assert_eq!(fabric_id, Some(config.fabric_id));
}

/// The port a device will be told to come back to has to be the one this node
/// is listening on, so it is configured rather than assumed.
#[test]
fn the_configured_port_is_the_one_the_node_advertises() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let path = tmp.path().to_str().unwrap().to_string();
    let config = FabricConfig {
        port: 5999,
        ..FabricConfig::default()
    };

    let matter = init_matter(&path, &config).expect("init_matter");
    assert_eq!(matter.port(), 5999);
    // The default is Matter's own port, not an ephemeral one.
    assert_eq!(FabricConfig::default().port, 5540);
}

/// Replacing an unreadable fabric with a new one would orphan every device.
#[test]
fn an_unreadable_fabric_is_never_replaced() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let path = tmp.path().to_str().unwrap().to_string();
    let config = FabricConfig::default();
    drop(init_matter(&path, &config).expect("init_matter"));

    let files = || -> Vec<_> {
        let entries = std::fs::read_dir(tmp.path()).unwrap();
        let mut files: Vec<_> = entries.map(|entry| entry.unwrap().path()).collect();
        files.sort();
        files
    };
    let key = tmp.path().join("controller-icac-key.bin");
    for file in files().iter().filter(|file| **file != key) {
        std::fs::write(file, b"not a fabric").unwrap();
    }
    let contents = || -> Vec<_> {
        let files = files();
        files
            .into_iter()
            .map(|file| (std::fs::read(&file).unwrap(), file))
            .collect()
    };
    let before = contents();

    assert!(init_matter(&path, &config).is_err());
    assert_eq!(contents(), before);
}

/// A disk that fills up must cost the write, not the fabric already there.
#[test]
fn a_fabric_that_cannot_be_written_is_reported_and_kept() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let path = tmp.path().to_str().unwrap().to_string();
    let config = FabricConfig::default();
    let matter = init_matter(&path, &config).expect("init_matter");
    let blob = tmp.path().join("k_0001");
    let before = std::fs::read(&blob).unwrap();

    // A directory where the temporary file goes makes the write fail, even for
    // a test running as root.
    let obstacle = tmp.path().join("k_0001.tmp");
    std::fs::create_dir(&obstacle).unwrap();
    assert!(persist_fabric(&matter, tmp.path()).is_err());
    assert_eq!(std::fs::read(&blob).unwrap(), before);

    std::fs::remove_dir(&obstacle).unwrap();
    persist_fabric(&matter, tmp.path()).expect("a disk that recovered");
    init_matter(&path, &config).expect("the same fabric");
}

/// Killed after the fabric is written, before its signing key has its name.
#[test]
fn a_first_start_interrupted_before_the_key_is_named_recovers() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let path = tmp.path().to_str().unwrap().to_string();
    let config = FabricConfig::default();
    drop(init_matter(&path, &config).expect("init_matter"));

    let key = tmp.path().join("controller-icac-key.bin");
    let before = std::fs::read(&key).unwrap();
    std::fs::rename(&key, tmp.path().join("controller-icac-key.pending")).unwrap();

    init_matter(&path, &config).expect("the same fabric");
    assert_eq!(std::fs::read(&key).unwrap(), before);
}

/// Test 2: Reload an existing fabric from disk.
#[test]
fn test_reload_fabric() {
    let tmp = tempfile::tempdir().expect("create tempdir");
    let path = tmp.path().to_str().unwrap().to_string();
    let config = FabricConfig::default();

    // First init: creates the fabric.
    {
        let matter = init_matter(&path, &config).expect("init_matter");
        assert!(matter.has_fabrics());
    }

    // Second init: should load from storage.
    let matter2 = init_matter(&path, &config).expect("reload");
    assert!(
        matter2.has_fabrics(),
        "fabric should be loaded from storage"
    );
}

/// Fabric creation must not be flaky.
///
/// CI hit `InvalidData` from `init_matter` once, on x86_64, where this suite
/// otherwise passes. Certificate and CSR encoding both embed DER-encoded
/// ECDSA signatures whose length varies with the random values inside them,
/// so a rare encoding case is the obvious suspect. Run with `--ignored` to
/// hunt for it.
#[test]
#[ignore]
fn fabric_creation_is_not_flaky() {
    // Roughly one creation in three hundred has failed, so a short run proves
    // nothing. Override with FABRIC_FLAKE_ITERATIONS when hunting.
    let iterations: usize = std::env::var("FABRIC_FLAKE_ITERATIONS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(300);

    let mut failures = Vec::new();
    for attempt in 0..iterations {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().to_str().unwrap().to_string();
        if let Err(error) = init_matter(&path, &FabricConfig::default()) {
            failures.push(format!("attempt {attempt}: {error:?}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {iterations} fabric creations failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
