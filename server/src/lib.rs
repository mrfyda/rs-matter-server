//! rs-matter-server: A Rust Matter controller server with a matterjs-server-
//! compatible WebSocket API.
//!
//! From the wire inwards; a module only uses the ones below it:
//! - `server`    — startup, and the loops that make up the running server
//! - `ws`        — the listener, connection lifecycle, and HTTP endpoints
//! - `api`       — command handlers, one module per area of the protocol
//! - `responder` — the other direction: what a device asks of this server
//! - `confirm`, `monitor`, `time_sync` — background work
//! - `updates`   — the one path by which a node's values change and are announced
//! - `state`     — what the server knows while it runs, shared by all of the above
//! - `matter`    — rs-matter: the controller actor, commissioning, TLV codec
//! - `clients`, `mdns` — the ledger, border routers, and finding devices
//! - `migrate`   — reading a matterjs-server installation
//! - `storage`   — persistent state the protocol promises to survive a restart
//! - `protocol`  — the wire contract: envelopes, models, events, paths
//! - `hex`       — bytes as hex text

pub mod api;
pub(crate) mod camera;
mod clients;
mod confirm;
mod hex;
pub mod matter;
mod mdns;
pub mod migrate;
pub mod monitor;
pub mod protocol;
pub mod responder;
pub mod server;
pub mod state;
pub mod storage;
mod time_sync;
pub mod updates;
#[cfg(feature = "test-support")]
pub mod ws;
#[cfg(not(feature = "test-support"))]
mod ws;

/// The version this build reports, over `--version` and in `sdk_version`.
///
/// Releases are cut from every commit that lands on main, so the patch number
/// is derived from the tag history at build time rather than committed to the
/// manifest — CI passes the result in as `RS_MATTER_SERVER_VERSION`, and the
/// image is tagged with the same string. A build without it, which is any build
/// that is not a release, reports the manifest's version: the floor of the
/// series it belongs to.
pub const VERSION: &str = match option_env!("RS_MATTER_SERVER_VERSION") {
    // An unset build argument reaches this as an empty string rather than as
    // nothing at all, because the Dockerfile always defines the variable.
    Some(version) if !version.is_empty() => version,
    _ => env!("CARGO_PKG_VERSION"),
};
