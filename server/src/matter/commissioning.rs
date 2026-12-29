//! Pairing-code parsing and the commissioning flow.
//!
//! A pairing code carries two things the controller needs: the setup passcode,
//! and enough of the device's identity to find it on the network. rs-matter's
//! payload parsers produce both, including the discriminator filter — a QR code
//! carries the full 12-bit discriminator while a manual code carries only its
//! top 4 bits, and the filter records which, so discovery matches the same way
//! the reference does.

use std::num::NonZeroU8;
use std::time::Instant;

use rs_matter::cert::gen::VALID_FOREVER;
use rs_matter::cert::{MAX_CERT_TLV_AND_ASN1_LEN, MAX_CERT_TLV_LEN};
use rs_matter::crypto::{CanonPkcSecretKey, Crypto};
use rs_matter::dm::clusters::decl::network_commissioning::{
    Feature, NetworkCommissioningClient, NetworkCommissioningStatusEnum,
};
use rs_matter::dm::endpoints::ROOT_ENDPOINT_ID;
use rs_matter::error::{Error, ErrorCode};
use rs_matter::onboard::noc::NocGenerator;
use rs_matter::onboard::{CommissionOptions, Commissioner};
use rs_matter::pairing::qr::{QrPayload, QR_PREFIX};
use rs_matter::sc::ExchangeInitiator;
use rs_matter::tlv::OctetStr;
use rs_matter::transport::exchange::Exchange;
use rs_matter::transport::network::mdns::CommissionableFilter;
use rs_matter::transport::network::Address;
use rs_matter::Matter;

use crate::protocol::error::{ApiError, CommissionFailure};

/// What a pairing code resolves to.
#[derive(Clone, Debug)]
pub struct PairingInfo {
    pub passcode: u32,
    /// Discovery filter matching this device: a long discriminator from a QR
    /// code, a short one from a manual code.
    pub filter: CommissionableFilter,
}

/// Credentials for the network a device should be told to join.
///
/// Both kinds are carried rather than one, because which one applies is a
/// property of the device: a controller can hold Wi-Fi and Thread credentials
/// at once, and only the device's `NetworkCommissioning` feature map says
/// which it can use.
#[derive(Clone, Debug, Default)]
pub struct NetworkCredentials {
    pub wifi: Option<WifiCredentials>,
    pub thread: Option<ThreadCredentials>,
}

#[derive(Clone, Debug)]
pub struct WifiCredentials {
    pub ssid: String,
    pub password: String,
}

#[derive(Clone, Debug)]
pub struct ThreadCredentials {
    /// The operational dataset, as raw MeshCoP TLV.
    pub dataset: Vec<u8>,
    /// The extended PAN id, which is how `ConnectNetwork` names a Thread
    /// network — the equivalent of an SSID.
    pub ext_pan_id: Vec<u8>,
}

/// A device to commission.
pub struct Peer {
    pub address: Address,
    pub passcode: u32,
    /// When to give up on setting up a session with it. Without it, rs-matter's
    /// own limits hold.
    pub reach_by: Option<Instant>,
}

/// What happens after AddNOC is accepted.
///
/// The two travel together because both answer the same question — how to
/// finish once the device holds its operational certificate — and splitting
/// them across separate parameters made the signature unreadable.
pub struct Completion<'a> {
    /// The network to hand the device, for one that does not have one yet.
    pub credentials: Option<&'a NetworkCredentials>,
}

/// What a completed commissioning produced.
#[derive(Clone, Copy, Debug)]
pub struct CommissionOutcome {
    pub node_id: u64,
    /// The fabric slot the device assigned to us, needed to remove ourselves
    /// from it later.
    pub device_fabric_index: u8,
}

/// One device as its setup code describes it. An id of 0 says nothing, and is
/// `None`.
#[derive(Clone, Debug)]
pub struct SetupCode {
    pub pairing: PairingInfo,
    pub vendor_id: Option<u16>,
    pub product_id: Option<u16>,
    pub form: SetupCodeForm,
}

#[derive(Clone, Debug)]
pub enum SetupCodeForm {
    Qr {
        version: u8,
        flow_type: u8,
        discovery_capabilities: u8,
        discriminator: u16,
    },
    Manual {
        short_discriminator: u8,
    },
}

impl SetupCode {
    /// Refuses what no device may have (Matter Core § 5.1.7.1 and § 2.5.2).
    fn checked(
        pairing: PairingInfo,
        (vendor_id, product_id): (u16, u16),
        form: SetupCodeForm,
    ) -> Result<Self, ApiError> {
        const LAST_VENDOR: u16 = 0xFFF4;
        let stated = |id: u16| (id != 0).then_some(id);
        if FORBIDDEN_PASSCODES.contains(&pairing.passcode) || pairing.passcode > 99_999_998 {
            return Err(undecodable("its passcode is not valid"));
        }
        if vendor_id > LAST_VENDOR || (vendor_id != 0 && product_id == 0) {
            return Err(undecodable("its vendor and product ids are not valid"));
        }
        Ok(Self {
            pairing,
            vendor_id: stated(vendor_id),
            product_id: stated(product_id),
            form,
        })
    }
}

/// Passcodes the Matter spec forbids, because they are trivially guessable.
pub const FORBIDDEN_PASSCODES: &[u32] = &[
    0, 11111111, 22222222, 33333333, 44444444, 55555555, 66666666, 77777777, 88888888, 99999999,
    12345678, 87654321,
];

fn undecodable(why: impl std::fmt::Display) -> ApiError {
    ApiError {
        reason: Some(CommissionFailure::InvalidPayload),
        ..ApiError::invalid_args(format!("Invalid pairing code: {why}"))
    }
}

/// Parse a QR (`MT:`) or manual pairing code into the device to look for. Of
/// several devices in one QR code, that is the first.
pub fn parse_pairing_code(code: &str) -> Result<PairingInfo, ApiError> {
    Ok(decode_setup_code(code)?.remove(0).pairing)
}

/// Every device in a QR (`MT:`) or manual pairing code: at least one.
pub fn decode_setup_code(code: &str) -> Result<Vec<SetupCode>, ApiError> {
    let code = code.trim();
    if let Some(payloads) = code.strip_prefix(QR_PREFIX) {
        return payloads.split('*').map(decode_qr_payload).collect();
    }
    decode_manual_code(code).map(|decoded| vec![decoded])
}

fn decode_qr_payload(payload: &str) -> Result<SetupCode, ApiError> {
    let mut buf = [0u8; 256];
    let payload = QrPayload::parse(&format!("{QR_PREFIX}{payload}"), &mut buf)
        .map(|payload| {
            SetupCode::checked(
                PairingInfo {
                    passcode: payload.passcode(),
                    filter: CommissionableFilter::for_qr_code(&payload),
                },
                (payload.vid(), payload.pid()),
                SetupCodeForm::Qr {
                    version: payload.version(),
                    flow_type: payload.comm_flow() as u8,
                    discovery_capabilities: payload.discovery_capabilities().bits(),
                    discriminator: payload.discriminator(),
                },
            )
        })
        .map_err(|e| undecodable(format!("{:?}", e.code())))??;
    match payload.form {
        SetupCodeForm::Qr { version, .. } if version != 0 => {
            Err(undecodable(format!("its version is {version}")))
        }
        _ => Ok(payload),
    }
}

fn decode_manual_code(code: &str) -> Result<SetupCode, ApiError> {
    let digits: String = code.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() != code.chars().filter(|c| !matches!(c, '-' | ' ')).count() {
        return Err(undecodable("it has other characters than digits"));
    }

    let payload = QrPayload::parse_pairing_code(&digits)
        .map_err(|e| undecodable(format!("{:?}", e.code())))?;
    SetupCode::checked(
        PairingInfo {
            passcode: payload.passcode(),
            filter: CommissionableFilter::for_pairing_code(&payload),
        },
        payload.vid_pid().unwrap_or_default(),
        SetupCodeForm::Manual {
            short_discriminator: payload.short_discriminator(),
        },
    )
}

/// Run PASE, AddNOC, CASE and CommissioningComplete against a device at a
/// known address.
pub async fn commission_at_address<C: Crypto>(
    matter: &Matter<'_>,
    crypto: &C,
    issuer_private_key: &CanonPkcSecretKey,
    peer: Peer,
    node_id: u64,
    completion: Completion<'_>,
) -> Result<CommissionOutcome, ApiError> {
    let fab_idx: NonZeroU8 = matter
        .with_state(|state| state.fabrics.iter().next().map(|f| f.fab_idx()))
        .ok_or_else(|| other_failure("No fabric is installed on the controller"))?;

    // The NOC generator only caches certificate metadata, so it is rebuilt per
    // request; that keeps its scratch buffer on this stack frame instead of in
    // a self-referential long-lived structure, and the actor already
    // serializes the requests that use it.
    let mut noc_buf = [0u8; MAX_CERT_TLV_AND_ASN1_LEN];
    let mut noc_generator = matter
        .with_state(|state| {
            let fabric = state.fabrics.fabric(fab_idx)?;
            // Two shapes of fabric reach this line. One created here has an
            // ICAC and signs with the ICAC key; one imported from
            // matterjs-server usually has none and signs with the root key.
            // rs-matter picks the issuer from whether `icac` is empty, so both
            // work as long as the stored key is the one that matches.
            NocGenerator::create(
                issuer_private_key.reference(),
                fabric.root_ca(),
                fabric.icac(),
                &mut noc_buf,
            )
        })
        .map_err(|e| other_failure(format!("Failed to prepare NOC issuance: {:?}", e.code())))?;

    let mut commissioner_buf = [0u8; MAX_CERT_TLV_LEN];
    let mut commissioner = Commissioner::new(
        matter,
        crypto,
        fab_idx,
        &mut noc_generator,
        &mut commissioner_buf,
    );
    let options = CommissionOptions {
        // rs-matter has no DCL-backed attestation verification yet, and
        // rejecting every device instead would make commissioning impossible.
        allow_test_attestation: true,
        ..CommissionOptions::default()
    };

    let pase_session_id = establish_pase(matter, crypto, peer).await?;
    let phase1 = commissioner
        .commission_over_pase(pase_session_id, &options, node_id, VALID_FOREVER, ())
        .await
        .map_err(|e| step_failed("Commissioning failed", e))?;
    // A device reached over Bluetooth has no network yet, so it has to be
    // given one before phase 2 can reach it over IP at all. This sits between
    // AddNOC and CASE because the Matter spec puts it there: the fail-safe is
    // still armed and the PASE session is still the only way to talk.
    if let Some(credentials) = completion.credentials {
        let session = phase1.pase_session_id;
        if let Err(error) = provision_network(matter, crypto, session, credentials).await {
            // The device takes no other session while it holds this one.
            let _ = commissioner.disarm_fail_safe(session).await;
            commissioner.end_pase(session);
            return Err(error);
        }
    }

    commissioner
        .complete_via_case(&phase1, ())
        .await
        .map_err(|e| {
            const STEP: &str = "Commissioning could not be completed over CASE";
            match e.code() {
                // The device has not turned up on its network.
                ErrorCode::NotFound => ApiError::commission_failed(
                    CommissionFailure::Timeout,
                    format!("{STEP}: {:?}", e.code()),
                ),
                _ => step_failed(STEP, e),
            }
        })?;

    Ok(CommissionOutcome {
        node_id: phase1.device_node_id,
        device_fabric_index: phase1.fabric_index.get(),
    })
}

async fn establish_pase<C: Crypto>(
    matter: &Matter<'_>,
    crypto: &C,
    peer: Peer,
) -> Result<u32, ApiError> {
    let establish = async {
        Exchange::establish_pase(matter, crypto, peer.address, peer.passcode)
            .await
            .map_err(pase_failed)
    };
    let give_up = async {
        match peer.reach_by {
            Some(reach_by) => async_io::Timer::at(reach_by).await,
            None => std::future::pending().await,
        };
        Err(ApiError::commission_failed(
            CommissionFailure::Timeout,
            "The device was found, but did not set up a session in time",
        ))
    };
    futures_lite::future::or(establish, give_up).await
}

/// rs-matter gives the same error for a passcode the device does not have and
/// for a device that takes no session now, as while another controller has one.
fn pase_failed(error: Error) -> ApiError {
    match error.code() {
        ErrorCode::Invalid => ApiError::commission_failed(
            CommissionFailure::PasscodeMismatch,
            "The device did not accept the pairing code. Check the code, and that no other \
             controller is adding the device.",
        ),
        _ => step_failed("Commissioning failed", error),
    }
}

/// The error for a step that the device was asked to take.
pub(super) fn step_failed(step: &str, error: Error) -> ApiError {
    let reason = if error.is_peer_unresponsive() {
        CommissionFailure::Timeout
    } else {
        CommissionFailure::Other
    };
    ApiError::commission_failed(reason, format!("{step}: {:?}", error.code()))
}

fn other_failure(details: impl Into<String>) -> ApiError {
    ApiError::commission_failed(CommissionFailure::Other, details)
}

/// Hand a device its network credentials over the existing PASE session.
///
/// Each client view consumes its exchange, which is why there are three of
/// them: one IM transaction each.
async fn provision_network<C: Crypto>(
    matter: &Matter<'_>,
    crypto: &C,
    pase_session_id: u32,
    credentials: &NetworkCredentials,
) -> Result<(), ApiError> {
    // Which command the device accepts is a property of the device, not of
    // what happens to be stored here, so ask rather than assume. Getting it
    // wrong produces an obscure failure several steps later.
    let features = {
        let exchange = pase_exchange(matter, crypto, pase_session_id)?;
        let raw = exchange
            .network_commissioning()
            .feature_map_read(ROOT_ENDPOINT_ID)
            .await
            .map_err(|e| {
                step_failed(
                    "Could not read the device's NetworkCommissioning features",
                    e,
                )
            })?;
        Feature::from_bits_truncate(raw)
    };

    // The device decides, not the store: a controller may hold both kinds.
    if features.contains(Feature::WI_FI_NETWORK_INTERFACE) {
        if let Some(wifi) = &credentials.wifi {
            let exchange = pase_exchange(matter, crypto, pase_session_id)?;
            let handle = exchange
                .network_commissioning()
                .add_or_update_wi_fi_network(ROOT_ENDPOINT_ID, |req| {
                    req.ssid(OctetStr::new(wifi.ssid.as_bytes()))?
                        .credentials(OctetStr::new(wifi.password.as_bytes()))?
                        .breadcrumb(Some(0))?
                        .end()
                })
                .await
                .map_err(|e| step_failed("AddOrUpdateWiFiNetwork failed", e))?;
            check_network_status(
                handle
                    .response()
                    .ok()
                    .and_then(|r| r.networking_status().ok()),
                "AddOrUpdateWiFiNetwork",
            )?;
            let _ = handle.complete().await;

            return connect_network(matter, crypto, pase_session_id, wifi.ssid.as_bytes()).await;
        }
    }

    if features.contains(Feature::THREAD_NETWORK_INTERFACE) {
        if let Some(thread) = &credentials.thread {
            let exchange = pase_exchange(matter, crypto, pase_session_id)?;
            let handle = exchange
                .network_commissioning()
                .add_or_update_thread_network(ROOT_ENDPOINT_ID, |req| {
                    req.operational_dataset(OctetStr::new(&thread.dataset))?
                        .breadcrumb(Some(0))?
                        .end()
                })
                .await
                .map_err(|e| step_failed("AddOrUpdateThreadNetwork failed", e))?;
            check_network_status(
                handle
                    .response()
                    .ok()
                    .and_then(|r| r.networking_status().ok()),
                "AddOrUpdateThreadNetwork",
            )?;
            let _ = handle.complete().await;

            return connect_network(matter, crypto, pase_session_id, &thread.ext_pan_id).await;
        }
    }

    // Ethernet devices need no provisioning: they are on a network the moment
    // they are plugged in, so an empty intersection is only a failure when the
    // device actually has a radio to configure.
    if features.contains(Feature::ETHERNET_NETWORK_INTERFACE)
        && !features
            .intersects(Feature::WI_FI_NETWORK_INTERFACE | Feature::THREAD_NETWORK_INTERFACE)
    {
        return Ok(());
    }

    Err(other_failure(format!(
        "No usable credentials for this device. It supports {:?}, and this server has {}. \
         Store matching credentials with `set_wifi_credentials` or `set_thread_dataset`.",
        features,
        match (&credentials.wifi, &credentials.thread) {
            (Some(_), Some(_)) => "both Wi-Fi and Thread",
            (Some(_), None) => "Wi-Fi only",
            (None, Some(_)) => "Thread only",
            (None, None) => "none",
        }
    )))
}

/// Tell the device to join the network it was just given.
///
/// The device drops its Bluetooth link and brings up its radio, so this is the
/// last thing that can be said over PASE.
async fn connect_network<C: Crypto>(
    matter: &Matter<'_>,
    crypto: &C,
    pase_session_id: u32,
    network_id: &[u8],
) -> Result<(), ApiError> {
    let exchange = pase_exchange(matter, crypto, pase_session_id)?;
    let handle = exchange
        .network_commissioning()
        .connect_network(ROOT_ENDPOINT_ID, |req| {
            req.network_id(OctetStr::new(network_id))?
                .breadcrumb(Some(0))?
                .end()
        })
        .await
        .map_err(|e| step_failed("ConnectNetwork failed", e))?;
    check_network_status(
        handle
            .response()
            .ok()
            .and_then(|r| r.networking_status().ok()),
        "ConnectNetwork",
    )?;
    let _ = handle.complete().await;

    Ok(())
}

fn pase_exchange<'a, C: Crypto>(
    matter: &'a Matter<'a>,
    crypto: &C,
    pase_session_id: u32,
) -> Result<Exchange<'a>, ApiError> {
    Exchange::initiate_for_session(matter.transport(), crypto, pase_session_id)
        .map_err(|e| step_failed("Could not open an exchange on the PASE session", e))
}

/// Turn a `NetworkCommissioningStatus` into something an operator can act on.
///
/// These are the failures a person actually hits — a mistyped password, an
/// SSID the device cannot see — so they are worth naming rather than
/// reporting as a generic commissioning failure.
fn check_network_status(
    status: Option<NetworkCommissioningStatusEnum>,
    command: &str,
) -> Result<(), ApiError> {
    let Some(status) = status else {
        return Err(other_failure(format!(
            "{command} returned a response that could not be decoded"
        )));
    };

    if status == NetworkCommissioningStatusEnum::Success {
        return Ok(());
    }

    let explanation = match status {
        NetworkCommissioningStatusEnum::AuthFailure => {
            "the credentials stored on this server were rejected"
        }
        NetworkCommissioningStatusEnum::NetworkNotFound => {
            "the device cannot see that network from where it is"
        }
        NetworkCommissioningStatusEnum::NetworkIDNotFound => {
            "the device has no network configured under that id"
        }
        NetworkCommissioningStatusEnum::UnsupportedSecurity => {
            "the network's security mode is not one the device supports"
        }
        NetworkCommissioningStatusEnum::RegulatoryError => {
            "the device rejected the network on regulatory grounds"
        }
        NetworkCommissioningStatusEnum::IPV6Failed => {
            "the device joined the network but could not bring up IPv6, which Matter needs"
        }
        NetworkCommissioningStatusEnum::OutOfRange
        | NetworkCommissioningStatusEnum::BoundsExceeded => {
            "the device rejected a value as out of range"
        }
        _ => "the device rejected it",
    };

    Err(other_failure(format!(
        "{command} was refused: {explanation} ({status:?})"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_manual_pairing_code_into_a_short_discriminator_filter() {
        // The canonical chip-tool test code for passcode 20202021 /
        // discriminator 3840.
        let info = parse_pairing_code("34970112332").unwrap();
        assert_eq!(info.passcode, 20202021);
        // A manual code only carries the top 4 bits of the discriminator, so
        // discovery has to browse the short-discriminator subtype.
        assert_eq!(info.filter.short_discriminator, Some(0x0F));
        assert_eq!(info.filter.discriminator, None);
    }

    #[test]
    fn accepts_manual_codes_with_separators() {
        let plain = parse_pairing_code("34970112332").unwrap();
        let spaced = parse_pairing_code("3497-011-2332").unwrap();
        assert_eq!(plain.passcode, spaced.passcode);
    }

    #[test]
    fn a_failure_says_what_a_client_can_do_about_it() {
        use CommissionFailure::*;
        let reason = |error: ApiError| {
            assert_eq!(error.code.as_i64(), 1);
            error.reason.unwrap()
        };
        assert_eq!(
            reason(pase_failed(ErrorCode::Invalid.into())),
            PasscodeMismatch
        );
        assert_eq!(reason(pase_failed(ErrorCode::RxTimeout.into())), Timeout);
        assert_eq!(reason(pase_failed(ErrorCode::NoMemory.into())), Other);
        // Past PASE the passcode was right.
        let step = |code: ErrorCode| reason(step_failed("AddNOC failed", code.into()));
        assert_eq!(step(ErrorCode::Invalid), Other);
        assert_eq!(step(ErrorCode::TxTimeout), Timeout);
    }

    #[test]
    fn rejects_empty_and_malformed_codes() {
        assert_eq!(parse_pairing_code("").unwrap_err().code.as_i64(), 8);
        assert_eq!(parse_pairing_code("   ").unwrap_err().code.as_i64(), 8);
        assert!(parse_pairing_code("not-a-code").is_err());
        assert!(parse_pairing_code("MT:GARBAGE").is_err());
    }
}
