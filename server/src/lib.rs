//! rs-matter-server: A Rust Matter controller server with a matterjs-server-
//! compatible WebSocket API.
//!
//! Module layout:
//! - `protocol` — the wire contract: envelopes, models, events, paths
//! - `api`      — command handlers, one module per area of the protocol
//! - `matter`   — rs-matter: the controller actor, commissioning, TLV codec
//! - `migrate`  — reading a matterjs-server installation into that state
//! - `storage`  — persistent state the protocol promises to survive a restart
//! - `confirm`, `monitor`, `time_sync` — background work driven by the node store and events
//! - `updates`  — the one path by which a node's values change and are announced
//! - `ws`       — the listener, connection lifecycle, and HTTP endpoints

pub mod api;
pub mod confirm;
pub mod matter;
pub mod migrate;
pub mod monitor;
pub mod net;
pub mod protocol;
pub mod storage;
pub mod time_sync;
pub mod updates;
pub mod ws;
