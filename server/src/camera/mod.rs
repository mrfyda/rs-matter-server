//! What a client gets from a camera without knowing its limits: the server picks
//! the streams, reuses and frees them, and follows the WebRTC sessions.
//!
//! The rules are the reference's, as its `docs/websockets_api.md` has them.

pub(crate) mod sdp;
pub(crate) mod types;
