//! What the server logs about its fabric. On its own because a logger is
//! installed once per process.

use std::sync::Mutex;

use rs_matter_server::matter::controller::{init_matter, FabricConfig};

static LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Capture;

impl log::Log for Capture {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }

    fn log(&self, record: &log::Record) {
        LINES.lock().unwrap().push(record.args().to_string());
    }

    fn flush(&self) {}
}

#[test]
fn no_log_level_prints_the_fabrics_keys() {
    log::set_logger(&Capture).unwrap();
    log::set_max_level(log::LevelFilter::Trace);

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    init_matter(path, &FabricConfig::default()).unwrap();
    init_matter(path, &FabricConfig::default()).unwrap();

    let lines = LINES.lock().unwrap();
    assert!(!lines.is_empty(), "nothing was captured");
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let file = entry.unwrap().path();
        let secret = format!("{:?}", &std::fs::read(&file).unwrap()[..16]);
        let secret = secret.trim_matches(['[', ']']);
        assert!(
            !lines.iter().any(|line| line.contains(secret)),
            "{} was logged",
            file.display()
        );
    }
}
