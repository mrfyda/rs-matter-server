use rs_matter::utils::init::{Init, InitMaybeUninit};

pub mod actor;
// Bluetooth commissioning needs BlueZ over D-Bus, which rs-matter only backs on
// Linux.
#[cfg(all(feature = "bluetooth", target_os = "linux"))]
pub mod ble;
pub(crate) mod clusters;
pub(crate) mod commissioning;
pub mod controller;
pub(crate) mod interaction;
pub(crate) mod read;
pub(crate) mod spake2p_verifier;
pub(crate) mod tlv_json;
pub(crate) mod turns;
pub(crate) mod wire_naming;

/// Build `T` where it is going to stay.
///
/// rs-matter's buffers are large and most are never used. Memory nobody has
/// written to takes no room, but moving a buffer writes to all of it.
pub(crate) fn boxed<T>(init: impl Init<T>) -> Box<T> {
    let mut boxed = Box::new_uninit();
    boxed.init_with(init);
    // SAFETY: `init_with` initialized it, or would not have returned.
    unsafe { boxed.assume_init() }
}
