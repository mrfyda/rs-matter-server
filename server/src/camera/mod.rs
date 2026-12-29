//! What a client gets from a camera without knowing its limits: the server picks
//! the streams, reuses and frees them, and follows the WebRTC sessions.
//!
//! The rules are the reference's, as its `docs/websockets_api.md` has them.

#![allow(dead_code)] // Until the commands use it.

pub(crate) mod errors;
pub(crate) mod policy;
pub(crate) mod provider;
pub(crate) mod sdp;
pub(crate) mod search;
pub(crate) mod snapshots;
pub(crate) mod state;
pub(crate) mod types;
