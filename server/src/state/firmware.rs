//! Firmware images held for devices to fetch, and the uploads that bring them.
//!
//! The store is in memory. Images are held for the life of the process, are
//! not written to the storage directory, and are not evicted once a device has
//! taken one — so a restart between the upload and the update means uploading
//! (or fetching) again, and a long-running server holds every image it was
//! ever given.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::protocol::error::ApiError;
use crate::protocol::model::{MatterSoftwareVersion, OtaUploadTicket, UpdateSource};

/// How long a reserved upload id stays valid.
const UPLOAD_TTL: Duration = Duration::from_secs(60);
/// The largest image the upload endpoint accepts.
///
/// Held whole in memory, both while it is being received and afterwards, so
/// this is a memory bound as much as a request one.
pub const MAX_UPLOAD_SIZE: u64 = 64 * 1024 * 1024;
/// How many uploads may be in flight at once.
const MAX_IN_FLIGHT_UPLOADS: usize = 4;

/// One reserved upload slot.
#[derive(Clone, Debug)]
struct Reservation {
    peer: String,
    expires_at: Instant,
}

/// A firmware image held in the local store.
#[derive(Clone, Debug)]
pub struct StoredImage {
    pub version: MatterSoftwareVersion,
    pub bytes: Vec<u8>,
}

impl StoredImage {
    /// Whether this is the image a device asking for that exact version wants.
    fn matches(&self, vendor_id: u16, product_id: u16, software_version: u64) -> bool {
        self.version.vid == vendor_id
            && self.version.pid == product_id
            && self.version.software_version == software_version
    }
}

/// Upload reservations plus the images they produced.
///
/// A reservation is single use and bound to the client that made it, so a
/// leaked id cannot be redeemed from elsewhere.
pub struct OtaUploadRegistry {
    reservations: Mutex<BTreeMap<String, Reservation>>,
    /// In memory, for the life of the process: see the module header.
    images: Mutex<Vec<StoredImage>>,
    /// The version each node was told to fetch.
    offers: Mutex<BTreeMap<u64, u64>>,
}

impl OtaUploadRegistry {
    pub fn new() -> Self {
        Self {
            reservations: Mutex::new(BTreeMap::new()),
            images: Mutex::new(Vec::new()),
            offers: Mutex::new(BTreeMap::new()),
        }
    }

    /// Reserve an id for `peer`.
    pub fn reserve(&self, peer: &str) -> Result<OtaUploadTicket, ApiError> {
        let mut reservations = self.reservations.lock().unwrap();
        let now = Instant::now();
        reservations.retain(|_, reservation| reservation.expires_at > now);
        if reservations.len() >= MAX_IN_FLIGHT_UPLOADS {
            return Err(ApiError::ota_upload(
                "Too many uploads are already in flight; retry once one completes or expires",
            ));
        }

        let upload_id = uuid::Uuid::new_v4().simple().to_string();
        reservations.insert(
            upload_id.clone(),
            Reservation {
                peer: peer.to_string(),
                expires_at: now + UPLOAD_TTL,
            },
        );
        Ok(OtaUploadTicket {
            upload_id,
            expires_in: UPLOAD_TTL.as_secs(),
            max_size: MAX_UPLOAD_SIZE,
        })
    }

    /// Redeem a reservation.
    ///
    /// The id is consumed once it is accepted, whether or not the image that
    /// follows turns out to be valid. A request from the wrong client does not
    /// consume it — otherwise anyone who learned the id could cancel a
    /// legitimate upload.
    pub fn redeem(&self, upload_id: &str, peer: &str) -> Result<(), ApiError> {
        let mut reservations = self.reservations.lock().unwrap();
        let reservation = reservations
            .get(upload_id)
            .cloned()
            .ok_or_else(|| ApiError::ota_upload("Unknown or already-used upload id"))?;

        if reservation.expires_at <= Instant::now() {
            reservations.remove(upload_id);
            return Err(ApiError::ota_upload("The upload id has expired"));
        }
        // Compare only the address, not the ephemeral port: a client may open
        // a separate connection for the upload.
        if host_of(&reservation.peer) != host_of(peer) {
            return Err(ApiError::ota_upload(
                "The upload id was reserved by a different client",
            ));
        }
        reservations.remove(upload_id);
        Ok(())
    }

    pub fn store(&self, image: StoredImage) {
        let mut images = self.images.lock().unwrap();
        images.retain(|existing| {
            existing.version.vid != image.version.vid
                || existing.version.pid != image.version.pid
                || existing.version.software_version != image.version.software_version
        });
        images.push(image);
    }

    /// Have a node offered this version when it asks.
    pub fn offer(&self, node_id: u64, software_version: u64) {
        self.offers
            .lock()
            .unwrap()
            .insert(node_id, software_version);
    }

    pub fn offered_to(&self, node_id: u64) -> Option<u64> {
        self.offers.lock().unwrap().get(&node_id).copied()
    }

    /// The newest stored image that applies to a device, or the one with the
    /// version asked for.
    pub fn best_match(
        &self,
        vendor_id: u16,
        product_id: u16,
        current_version: u64,
        requested: Option<u64>,
    ) -> Option<MatterSoftwareVersion> {
        self.images
            .lock()
            .unwrap()
            .iter()
            .filter(|image| {
                image.version.vid == vendor_id
                    && image.version.pid == product_id
                    && image.version.software_version > current_version
                    && requested.is_none_or(|version| image.version.software_version == version)
                    && image.version.min_applicable_software_version <= current_version
                    && image.version.max_applicable_software_version >= current_version
            })
            .max_by_key(|image| image.version.software_version)
            .map(|image| image.version.clone())
    }

    pub fn image_count(&self) -> usize {
        self.images.lock().unwrap().len()
    }

    /// The size of one stored image, if it is held.
    pub fn image_size(
        &self,
        vendor_id: u16,
        product_id: u16,
        software_version: u64,
    ) -> Option<u64> {
        self.images
            .lock()
            .unwrap()
            .iter()
            .find(|image| image.matches(vendor_id, product_id, software_version))
            .map(|image| image.bytes.len() as u64)
    }

    /// Copy part of a stored image into `buf`, returning how much was copied.
    ///
    /// A read that starts at or past the end returns zero, which is how a BDX
    /// transfer learns it is finished. `None` means no such image, which is a
    /// different answer from "no bytes left".
    pub fn read_image(
        &self,
        vendor_id: u16,
        product_id: u16,
        software_version: u64,
        offset: u64,
        buf: &mut [u8],
    ) -> Option<usize> {
        let images = self.images.lock().unwrap();
        let image = images
            .iter()
            .find(|image| image.matches(vendor_id, product_id, software_version))?;

        let offset = usize::try_from(offset).ok()?;
        if offset >= image.bytes.len() {
            return Some(0);
        }
        let remaining = &image.bytes[offset..];
        let len = remaining.len().min(buf.len());
        buf[..len].copy_from_slice(&remaining[..len]);
        Some(len)
    }
}

impl Default for OtaUploadRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn host_of(peer: &str) -> &str {
    // "1.2.3.4:5678" -> "1.2.3.4"; "[fd00::1]:5678" -> "[fd00::1]".
    match peer.rfind(':') {
        Some(index) if !peer[index + 1..].contains(']') => &peer[..index],
        _ => peer,
    }
}

/// Parse the header of a Matter `.ota` image.
///
/// The file starts with a fixed magic, the total size, a header size, and then
/// a TLV structure carrying the vendor id, product id and software version the
/// image applies to.
pub fn parse_ota_header(bytes: &[u8]) -> Result<MatterSoftwareVersion, ApiError> {
    const OTA_MAGIC: u32 = 0x1BEE_F11E;
    const FIXED_HEADER_LEN: usize = 4 + 8 + 4;

    if bytes.len() < FIXED_HEADER_LEN {
        return Err(ApiError::ota_upload(
            "The image is too short to be an OTA file",
        ));
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    if magic != OTA_MAGIC {
        return Err(ApiError::ota_upload(
            "The image does not start with the Matter OTA file identifier",
        ));
    }
    let total_len = u64::from_le_bytes(bytes[4..12].try_into().unwrap());
    if total_len != bytes.len() as u64 {
        return Err(ApiError::ota_upload(format!(
            "The image says it is {} bytes, and {} arrived",
            total_len,
            bytes.len()
        )));
    }
    let header_len = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
    let header_end = FIXED_HEADER_LEN
        .checked_add(header_len)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| ApiError::ota_upload("The OTA header extends past the end of the file"))?;

    let header = rs_matter::tlv::TLVElement::new(&bytes[FIXED_HEADER_LEN..header_end]);
    let decoded = crate::matter::tlv_json::to_json(&header)
        .map_err(|_| ApiError::ota_upload("The OTA header is not valid TLV"))?;

    // OTA header TLV tags: 0 vendorId, 1 productId, 2 softwareVersion,
    // 3 softwareVersionString, 4 payloadSize, 5 minApplicableVersion,
    // 6 maxApplicableVersion, 7 releaseNotesUrl.
    let field = |tag: &str| decoded.get(tag).cloned().unwrap_or(Value::Null);
    let integer = |tag: &str| field(tag).as_u64();

    let id = |tag: &str, name: &str| {
        integer(tag)
            .and_then(|id| u16::try_from(id).ok())
            .ok_or_else(|| ApiError::ota_upload(format!("The OTA header has no valid {name} id")))
    };
    let vid = id("0", "vendor")?;
    let pid = id("1", "product")?;
    let software_version = integer("2")
        .ok_or_else(|| ApiError::ota_upload("The OTA header has no software version"))?;

    Ok(MatterSoftwareVersion {
        vid,
        pid,
        software_version,
        software_version_string: field("3")
            .as_str()
            .unwrap_or(&software_version.to_string())
            .to_string(),
        firmware_information: None,
        min_applicable_software_version: integer("5").unwrap_or(0),
        max_applicable_software_version: integer("6").unwrap_or(u64::MAX),
        release_notes_url: field("7").as_str().map(str::to_string),
        update_source: UpdateSource::Local,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn version(software_version: u64) -> MatterSoftwareVersion {
        MatterSoftwareVersion {
            vid: 0xFFF1,
            pid: 0x8001,
            software_version,
            software_version_string: software_version.to_string(),
            firmware_information: None,
            min_applicable_software_version: 0,
            max_applicable_software_version: u64::MAX,
            release_notes_url: None,
            update_source: UpdateSource::Local,
        }
    }

    pub(crate) fn image(software_version: u64) -> StoredImage {
        StoredImage {
            version: version(software_version),
            bytes: vec![0; 4],
        }
    }

    /// What a BDX transfer walks: the whole image, in the block sizes the
    /// transfer happens to use, and a clean end.
    #[test]
    fn a_stored_image_reads_back_in_pieces() {
        let registry = OtaUploadRegistry::new();
        let bytes: Vec<u8> = (0..=255u8).collect();
        registry.store(StoredImage {
            version: version(2),
            bytes: bytes.clone(),
        });

        assert_eq!(registry.image_size(0xFFF1, 0x8001, 2), Some(256));

        let mut read = Vec::new();
        let mut buf = [0u8; 100];
        loop {
            let len = registry
                .read_image(0xFFF1, 0x8001, 2, read.len() as u64, &mut buf)
                .expect("the image is there");
            if len == 0 {
                break;
            }
            read.extend_from_slice(&buf[..len]);
        }
        assert_eq!(read, bytes);
    }

    #[test]
    fn an_image_that_is_not_held_is_told_apart_from_one_that_has_ended() {
        let registry = OtaUploadRegistry::new();
        registry.store(StoredImage {
            version: version(2),
            bytes: vec![1, 2, 3],
        });

        let mut buf = [0u8; 8];
        // Past the end of an image that exists: no bytes, but it exists.
        assert_eq!(
            registry.read_image(0xFFF1, 0x8001, 2, 99, &mut buf),
            Some(0)
        );
        // A version, product or vendor that was never stored.
        assert_eq!(registry.read_image(0xFFF1, 0x8001, 3, 0, &mut buf), None);
        assert_eq!(registry.read_image(0xFFF1, 0x8002, 2, 0, &mut buf), None);
        assert_eq!(registry.read_image(0xFFF2, 0x8001, 2, 0, &mut buf), None);
        assert_eq!(registry.image_size(0xFFF1, 0x8001, 3), None);
    }

    #[test]
    fn the_newest_applicable_image_wins() {
        let registry = OtaUploadRegistry::new();
        registry.store(StoredImage {
            version: version(2),
            bytes: vec![],
        });
        registry.store(StoredImage {
            version: version(5),
            bytes: vec![],
        });
        assert_eq!(
            registry
                .best_match(0xFFF1, 0x8001, 1, None)
                .unwrap()
                .software_version,
            5
        );
        // Nothing newer than what the device already runs.
        assert!(registry.best_match(0xFFF1, 0x8001, 5, None).is_none());
        // A different product does not match.
        assert!(registry.best_match(0xFFF1, 0x9999, 1, None).is_none());
    }

    #[test]
    fn storing_the_same_version_twice_replaces_it() {
        let registry = OtaUploadRegistry::new();
        registry.store(StoredImage {
            version: version(2),
            bytes: vec![1],
        });
        registry.store(StoredImage {
            version: version(2),
            bytes: vec![2],
        });
        assert_eq!(registry.image_count(), 1);
    }

    #[test]
    fn a_corrupt_image_is_rejected_with_the_ota_upload_code() {
        let error = parse_ota_header(b"not an ota file").unwrap_err();
        assert_eq!(error.code.as_i64(), 101);
        assert!(parse_ota_header(&[]).is_err());
    }

    #[test]
    fn a_vendor_or_product_id_over_16_bits_is_refused() {
        let parse = |vendor_id: u32, product_id: u32| {
            let mut header = vec![0x15, 0x26, 0];
            header.extend(vendor_id.to_le_bytes());
            header.extend([0x26, 1]);
            header.extend(product_id.to_le_bytes());
            header.extend([0x24, 2, 2, 0x18]);
            let mut file = 0x1BEE_F11Eu32.to_le_bytes().to_vec();
            file.extend((16 + header.len() as u64).to_le_bytes());
            file.extend((header.len() as u32).to_le_bytes());
            file.extend(header);
            parse_ota_header(&file)
        };

        let version = parse(0xFFF1, 0x8001).unwrap();
        assert_eq!((version.vid, version.pid), (0xFFF1, 0x8001));
        assert!(parse(0x1_0001, 0x8001).is_err());
        assert!(parse(0xFFF1, 0x1_0001).is_err());
    }

    #[test]
    fn peer_hosts_compare_without_their_port() {
        assert_eq!(host_of("192.168.1.5:40001"), "192.168.1.5");
        assert_eq!(host_of("[fd00::1]:40001"), "[fd00::1]");
        assert_eq!(host_of("192.168.1.5"), "192.168.1.5");
    }

    #[test]
    fn a_reservation_is_single_use_and_bound_to_its_client() {
        let registry = OtaUploadRegistry::new();
        let ticket = registry.reserve("192.168.1.5:40001").unwrap();
        assert_eq!(ticket.max_size, MAX_UPLOAD_SIZE);
        assert_eq!(ticket.expires_in, 60);

        // A different client cannot redeem it.
        assert!(registry
            .redeem(&ticket.upload_id, "192.168.1.6:40002")
            .is_err());
        // The reserving client can, from a different port.
        assert!(registry
            .redeem(&ticket.upload_id, "192.168.1.5:55555")
            .is_ok());
        // ...but only once.
        assert!(registry
            .redeem(&ticket.upload_id, "192.168.1.5:40001")
            .is_err());
    }

    #[test]
    fn in_flight_uploads_are_capped() {
        let registry = OtaUploadRegistry::new();
        for _ in 0..MAX_IN_FLIGHT_UPLOADS {
            registry.reserve("10.0.0.1:1").unwrap();
        }
        let error = registry.reserve("10.0.0.1:1").unwrap_err();
        assert_eq!(error.code.as_i64(), 101);
    }
}
