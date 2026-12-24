//! Serving firmware images to devices.
//!
//! `check_node_update` finds updates and `POST /ota-upload/<id>` stores them,
//! but a device does not accept an image; it *fetches* one. The Matter flow is
//! that the controller tells the device where a provider is
//! (`AnnounceOTAProvider`), the device asks that provider what it has
//! (`QueryImage` on the OTA Software Update Provider cluster), downloads it
//! over BDX, and applies it on its own schedule. Every step after the first is
//! the device talking to a node it expects to be there.
//!
//! So this server becomes that node. rs-matter supplies both halves —
//! [`OtaProviderHandler`] answers the cluster commands and [`OtaBdxHandler`]
//! streams the bytes — over two traits this module implements against the
//! images `api::ota` already holds:
//!
//! * [`OtaImagesRegistry`] decides what to offer a device that asks.
//! * [`OtaImages`] hands over the bytes when it downloads.
//!
//! **The file designator is the lookup key.** A `QueryImage` answer carries a
//! `bdx://` URI naming a file, and the device asks for that name back when it
//! downloads. Rather than keep per-transfer state, the name *is* the query:
//! `<vendor>-<product>-<version>.ota` says exactly which stored image it means,
//! so a download that arrives after a restart either finds the image or does
//! not, instead of finding a dangling handle.

use std::sync::Arc;

use rs_matter::dm::clusters::ota_prov::{
    OtaImageMeta, OtaImages, OtaImagesRegistry, OtaQueryOutcome, OtaRequestorId,
};
use rs_matter::error::{Error, ErrorCode};

use crate::state::ServerContext;

/// The endpoint this server hosts the OTA Provider cluster on.
///
/// Zero, as the reference OTA provider application does: a controller has no
/// other endpoints to distinguish it from, and it is the endpoint announced to
/// the device.
pub const OTA_PROVIDER_ENDPOINT: u16 = 0;

/// The update token handed to the device and echoed back when it applies.
/// Eight bytes is the Matter minimum, and a version is exactly that.
const UPDATE_TOKEN_LEN: usize = 8;

/// Name the image a device would download for `(vendor, product, version)`.
fn designator(vendor_id: u16, product_id: u16, version: u64) -> String {
    format!("{}-{}-{}.ota", vendor_id, product_id, version)
}

/// Read a designator back into the image it names.
fn parse_designator(designator: &[u8]) -> Option<(u16, u16, u64)> {
    let text = std::str::from_utf8(designator).ok()?.strip_suffix(".ota")?;
    let mut parts = text.split('-');
    let vendor_id = parts.next()?.parse().ok()?;
    let product_id = parts.next()?.parse().ok()?;
    let version = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((vendor_id, product_id, version))
}

/// The images this server holds, as the OTA Provider cluster sees them.
pub struct ImageStore {
    context: Arc<ServerContext>,
}

impl ImageStore {
    pub fn new(context: Arc<ServerContext>) -> Self {
        Self { context }
    }
}

impl OtaImagesRegistry for ImageStore {
    async fn query<'b>(
        &self,
        requestor: OtaRequestorId,
        vendor_id: u16,
        product_id: u16,
        current_version: u32,
        _requestor_can_consent: bool,
        designator_buf: &'b mut [u8],
    ) -> OtaQueryOutcome<'b> {
        let ota = &self.context.ota;
        let Some(image) = ota.offered_to(requestor.node_id).and_then(|version| {
            ota.best_match(vendor_id, product_id, current_version as u64, Some(version))
        }) else {
            return OtaQueryOutcome::NotAvailable;
        };
        let name = designator(vendor_id, product_id, image.software_version);
        let name = name.as_bytes();
        let version = image.software_version_string.as_bytes();
        let len = name.len() + UPDATE_TOKEN_LEN + version.len();
        if designator_buf.len() < len {
            log::warn!(
                "No room to name the image offered to {}/{}",
                vendor_id,
                product_id
            );
            return OtaQueryOutcome::NotAvailable;
        }

        // These share the caller's buffer because they borrow from it for as long
        // as the answer lives.
        designator_buf[..name.len()].copy_from_slice(name);
        designator_buf[name.len()..name.len() + UPDATE_TOKEN_LEN]
            .copy_from_slice(&image.software_version.to_be_bytes());
        designator_buf[name.len() + UPDATE_TOKEN_LEN..len].copy_from_slice(version);
        let written: &'b [u8] = &designator_buf[..len];
        let (name, rest) = written.split_at(name.len());
        let (update_token, version_str) = rest.split_at(UPDATE_TOKEN_LEN);

        OtaQueryOutcome::Available(OtaImageMeta {
            version: image.software_version as u32,
            // Both are written from a `String` above, so they are valid UTF-8.
            version_str: std::str::from_utf8(version_str).unwrap_or_default(),
            file_designator: std::str::from_utf8(name).unwrap_or_default(),
            update_token,
            // Consent is the client's business: a user asked for this update
            // through `update_node` before the device was ever told about it.
            user_consent_needed: false,
        })
    }
}

impl OtaImages for ImageStore {
    async fn size(&self, file_designator: &[u8]) -> Option<u64> {
        let (vendor_id, product_id, version) = parse_designator(file_designator)?;
        self.context.ota.image_size(vendor_id, product_id, version)
    }

    async fn read(
        &self,
        file_designator: &[u8],
        offset: u64,
        buf: &mut [u8],
    ) -> Result<usize, Error> {
        let Some((vendor_id, product_id, version)) = parse_designator(file_designator) else {
            return Err(ErrorCode::NotFound.into());
        };
        self.context
            .ota
            .read_image(vendor_id, product_id, version, offset, buf)
            .ok_or_else(|| ErrorCode::NotFound.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_designator_names_one_stored_image() {
        assert_eq!(designator(5264, 1, 16908353), "5264-1-16908353.ota");
        assert_eq!(
            parse_designator(b"5264-1-16908353.ota"),
            Some((5264, 1, 16908353))
        );
    }

    /// The designator arrives from the device, so it is untrusted input.
    #[test]
    fn a_designator_that_names_nothing_is_refused() {
        assert_eq!(parse_designator(b""), None);
        assert_eq!(parse_designator(b"5264-1-16908353"), None);
        assert_eq!(parse_designator(b"5264-1.ota"), None);
        assert_eq!(parse_designator(b"5264-1-2-3.ota"), None);
        assert_eq!(parse_designator(b"../../etc/passwd.ota"), None);
        assert_eq!(parse_designator(b"99999999-1-1.ota"), None);
        assert_eq!(parse_designator(&[0xFF, 0xFE]), None);
    }

    /// A device asks on its own schedule too, and nobody has agreed to that.
    #[test]
    fn a_device_is_offered_the_version_it_was_told_to_fetch() {
        let context = Arc::new(crate::api::tests_support::test_context());
        for version in [2, 3] {
            context
                .ota
                .store(crate::state::firmware::tests::image(version));
        }
        let images = ImageStore::new(context.clone());
        let offered = |node_id: u64, running: u32| {
            let requestor = OtaRequestorId {
                fab_idx: std::num::NonZeroU8::new(1).unwrap(),
                node_id,
            };
            let mut buf = [0; 128];
            let query = images.query(requestor, 0xFFF1, 0x8001, running, false, &mut buf);
            match futures_lite::future::block_on(query) {
                OtaQueryOutcome::Available(image) => Some(image.version),
                _ => None,
            }
        };

        assert_eq!(offered(1, 1), None);
        context.ota.offer(1, 2);
        assert_eq!(offered(1, 1), Some(2));
        assert_eq!(offered(1, 2), None, "already running it");
        assert_eq!(offered(7, 1), None);
    }

    /// rs-matter caps a file designator at 128 bytes, and the token shares
    /// the same buffer. The longest name this produces has to fit in both.
    #[test]
    fn the_longest_designator_fits_the_buffer_it_shares() {
        let longest = designator(u16::MAX, u16::MAX, u64::MAX);
        assert!(
            longest.len() + UPDATE_TOKEN_LEN <= 128,
            "{} is too long to name",
            longest
        );
    }
}
