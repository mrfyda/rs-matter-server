//! Finding devices, and being found: the interfaces mDNS runs on, browsing, and
//! the responder.

#[cfg(target_os = "macos")]
mod bonjour;
pub mod browser;
pub mod interfaces;
#[cfg(not(target_os = "macos"))]
mod responder;

#[cfg(target_os = "macos")]
pub use bonjour::{prepare, run};
#[cfg(not(target_os = "macos"))]
pub use responder::{prepare, run};
