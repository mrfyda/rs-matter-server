//! The controller's responder.
//!
//! Everything else in this server *initiates*: a read, a write, an invoke, a
//! commissioning flow. But a Matter node is reachable in both directions, and
//! four things a controller wants arrive as exchanges the *device* starts —
//! subscription reports, ICD check-ins, an OTA requestor's `QueryImage`, a
//! camera's WebRTC answer. Until this module existed the server ran
//! `matter.run` and nothing else, so those exchanges were accepted by nobody:
//! the device retransmitted its message until MRP gave up, and learned nothing
//! from the silence.
//!
//! This is the accept side, and it is rs-matter's own: [`Responder`] owns the
//! loop (accept, hand to a handler, log, repeat, several handlers at once as a
//! single future, so it shares the thread that owns the `!Send` `Matter`), and
//! [`Responder::new_default`] pairs the Interaction Model with the Secure
//! Channel handler exactly as an accessory would.
//!
//! **A controller is a node too.** That pairing needs a data model to answer
//! against, so one is built here. It is deliberately small: a controller is not
//! a commissionable device, and hosting the clusters one would need
//! (Operational Credentials, Administrator Commissioning, Network
//! Commissioning) would be surface serving nobody. What it hosts is what a
//! device has to reach to talk *to* a controller — the OTA Software Update
//! Provider for an update, the WebRTC Transport Requestor for a camera's
//! answer — plus the Descriptor every endpoint owes. Anything else a device
//! asks for is answered "no such endpoint", which is the truth and is what a
//! client SDK expects; the alternative was a timeout.
//!
//! The rest of what the data model is for comes with it:
//!
//! * the Interaction Model's *report* side, which is how a controller consumes
//!   the `ReportData` its subscriptions produce — rs-matter hands each one to
//!   [`ReportReceiver`] with the `(fabric, peer, subscription id)` it belongs
//!   to, which is the only way to know which node a report came from;
//! * the Secure Channel handler, which lets a device establish CASE *to* this
//!   node — needed by anything that calls back, an OTA requestor and a camera
//!   among them — and which carries the hook rs-matter provides for the one
//!   Secure Channel message an accessory would drop and a controller wants:
//!   an ICD's check-in.
//!

pub(crate) mod checkin;
pub(crate) mod ota_provider;
pub(crate) mod reports;
pub(crate) mod webrtc;

use std::num::NonZeroU8;
use std::path::PathBuf;
use std::sync::Arc;

use rand_core_10::UnwrapErr;
use rs_matter::acl::{AclEntry, AuthMode, Target};
use rs_matter::bdx::{Bdx, BdxBuffer, PROTO_ID_BDX};
use rs_matter::crypto::Crypto;
use rs_matter::dm::clusters::app::webrtc_req;
use rs_matter::dm::clusters::desc::{ClusterHandler as _, DescHandler};
use rs_matter::dm::clusters::ota_prov::{self, OtaBdxHandler, OtaProviderHandler};
use rs_matter::dm::devices::DEV_TYPE_OTA_PROVIDER;
use rs_matter::dm::{Async, Dataver, EmptyHandler, Endpoint, Node, Privilege};
use rs_matter::error::Error;
use rs_matter::im::{InteractionModel, InteractionModelState, PROTO_ID_INTERACTION_MODEL};
use rs_matter::respond::{ChainedExchangeHandler, Responder};
use rs_matter::sc::SecureChannel;
use rs_matter::transport::MatterBuffers;
use rs_matter::utils::storage::pooled::PooledBuffers;
use rs_matter::Matter;
use rs_matter::{clusters, devices};

use crate::matter::boxed;
use crate::state::ServerContext;
use crate::storage::blobs::PrivateBlobStore;

use checkin::CheckInReceiver;
use ota_provider::ImageStore;
use reports::ReportReceiver;
use webrtc::WebRtcRequestor;

/// How many exchanges may be handled at once.
///
/// Each handler holds one accepted exchange, and a device is limited to five
/// exchanges per session anyway. Four is enough for a few devices reporting at
/// the same moment and small enough that the futures stay cheap; the work
/// behind each one is short.
const HANDLERS: usize = 4;

/// Exchange-sized buffers to keep for the Interaction Model. Two per handler:
/// one for the message being read and one for the answer being written.
/// rs-matter's own default is ten, sized for an accessory that also serves
/// subscriptions to several controllers at once, which this node does not.
const BUFFER_POOL: usize = HANDLERS * 2;

/// How many subscriptions this node would serve as a publisher: none. A
/// controller subscribes, it is not subscribed to.
const SUBSCRIPTIONS: usize = 0;

/// How much room to keep for events this node would emit. It emits none —
/// there are no clusters here to emit them.
const EVENTS_BUFFER: usize = 0;

/// How many image downloads may run at once.
///
/// Each holds one staging buffer for the BDX blocks it is sending. Updates are
/// something a user starts one at a time; two is enough that a second device
/// asking mid-transfer is not turned away.
const CONCURRENT_DOWNLOADS: usize = 2;

/// The controller as a Matter node: one endpoint, serving what a device must
/// reach to be updated.
const CONTROLLER_NODE: Node<'static> = Node {
    endpoints: &[Endpoint::new(
        ota_provider::OTA_PROVIDER_ENDPOINT,
        devices!(DEV_TYPE_OTA_PROVIDER),
        clusters!(
            DescHandler::CLUSTER,
            ota_prov::FULL_CLUSTER,
            webrtc_req::FULL_CLUSTER
        ),
    )],
};

/// Let the devices on this fabric use what [`CONTROLLER_NODE`] hosts for them.
/// Returns whether the fabric changed.
///
/// One entry for all of them, because rs-matter keeps four in a fabric. What a
/// device gets out of it is up to the cluster: firmware is only offered to a
/// device that was told to fetch it.
pub fn admit_devices(matter: &Matter<'_>, fabric_index: NonZeroU8) -> Result<bool, Error> {
    let targets = [ota_prov::FULL_CLUSTER.id, webrtc_req::FULL_CLUSTER.id]
        .map(|cluster| Target::new(Some(0), Some(cluster), None));
    let mut entry = AclEntry::new(Some(fabric_index), Privilege::OPERATE, AuthMode::Case);
    for target in &targets {
        entry.add_target(target.clone())?;
    }

    matter.with_state(|state| {
        let fabric = state.fabrics.fabric_mut(fabric_index)?;
        // Earlier versions added an entry per updated device.
        let superseded = |existing: &AclEntry| {
            existing.targets().as_opt_ref().is_some_and(|existing| {
                !existing.is_empty() && existing.iter().all(|target| targets.contains(target))
            })
        };
        if fabric.acl_iter().any(|existing| *existing == entry) {
            return Ok(false);
        }
        loop {
            let Some(index) = fabric.acl_iter().position(superseded) else {
                break;
            };
            fabric.acl_remove(index)?;
        }
        fabric.acl_add(entry)?;
        Ok(true)
    })
}

/// Accept and answer device-initiated exchanges, forever.
///
/// Runs alongside the transport on the Matter thread. It never returns: a
/// failed exchange is logged by the responder and the next one is accepted.
///
/// `storage_path` is where the Interaction Model would persist state of its
/// own. It has none to persist while this node serves no clusters, but the
/// store is real rather than a stub so that adding one later does not change
/// where its data lives.
pub async fn run<'a, C: Crypto + Clone>(
    matter: &'a Matter<'a>,
    crypto: C,
    storage_path: PathBuf,
    context: Arc<ServerContext>,
) {
    let buffers = boxed(MatterBuffers::<BUFFER_POOL, BUFFER_POOL>::init());
    let state: InteractionModelState<SUBSCRIPTIONS, EVENTS_BUFFER> = InteractionModelState::new();
    let kv = matter.kv(PrivateBlobStore::new(storage_path));

    let reports = ReportReceiver::new(context.clone());
    let check_ins = CheckInReceiver::new(context.clone(), crypto.clone());
    let webrtc_context = context.clone();
    let images = ImageStore::new(context);

    // Every endpoint owes a Descriptor, and the provider cluster is what a
    // device invokes `QueryImage` on.
    let handlers = EmptyHandler
        .chain(
            |endpoint, cluster| {
                endpoint == ota_provider::OTA_PROVIDER_ENDPOINT
                    && cluster == DescHandler::CLUSTER.id
            },
            Async(DescHandler::new(Dataver::new_rand(&mut UnwrapErr(getrandom::SysRng))).adapt()),
        )
        .chain(
            |endpoint, cluster| {
                endpoint == ota_provider::OTA_PROVIDER_ENDPOINT
                    && cluster == ota_prov::FULL_CLUSTER.id
            },
            OtaProviderHandler::new(
                Dataver::new_rand(&mut UnwrapErr(getrandom::SysRng)),
                matter,
                &images,
            )
            .adapt(),
        )
        .chain(
            |endpoint, cluster| {
                endpoint == webrtc::WEBRTC_REQUESTOR_ENDPOINT
                    && cluster == webrtc_req::FULL_CLUSTER.id
            },
            WebRtcRequestor::new(
                webrtc_context,
                matter,
                Dataver::new_rand(&mut UnwrapErr(getrandom::SysRng)),
            )
            .adapt(),
        );

    let data_model = InteractionModel::new_with_reports(
        matter,
        crypto.clone(),
        &*buffers,
        (CONTROLLER_NODE, handlers),
        &kv,
        &reports,
        &state,
    );

    // `Responder::new_default` builds this same pair, but with a Secure
    // Channel handler that drops check-ins. This is that construction with the
    // controller's handler in place of the accessory's silence.
    // The image bytes go out over BDX, a third protocol on the same responder:
    // the device opens a BDX exchange once the cluster has told it where to
    // look.
    let download_buffers = boxed(PooledBuffers::<BdxBuffer, CONCURRENT_DOWNLOADS>::init());
    let handler = ChainedExchangeHandler::new(
        PROTO_ID_INTERACTION_MODEL,
        &data_model,
        SecureChannel::new_with_handler(matter, crypto, &data_model, check_ins),
    )
    .chain(
        PROTO_ID_BDX,
        Bdx::new(OtaBdxHandler::new(&*download_buffers, &images)),
    );

    let responder = Responder::new("controller", handler, matter, 0);
    if let Err(error) = responder.run::<HANDLERS>().await {
        log::error!("The responder stopped: {:?}", error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matter::controller::{init_matter, FabricConfig};
    use rs_matter::acl::{AccessReq, AccessorSubjects, SubjectDescriptor};
    use rs_matter::dm::{Access, Cluster};
    use rs_matter::im::GenericPath;

    const FABRIC: NonZeroU8 = NonZeroU8::new(1).unwrap();

    fn may_invoke_all(matter: &Matter<'_>, node_id: u64, cluster: &Cluster<'_>) -> bool {
        let subjects = AccessorSubjects::new(node_id);
        let device = SubjectDescriptor::new(1, false, subjects, Some(AuthMode::Case));
        cluster.commands.iter().all(|command| {
            let path = GenericPath::new(Some(0), Some(cluster.id), Some(command.id));
            let mut request = AccessReq::new(&device, path, Access::WRITE, &[]);
            request.set_target_perms(command.access);
            matter.with_state(|state| state.fabrics.allow(&request, false))
        })
    }

    #[test]
    fn every_device_may_use_what_is_hosted_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let matter = init_matter(dir.path().to_str().unwrap(), &FabricConfig::default()).unwrap();
        // The most entries an earlier version could have added.
        matter.with_state(|state| {
            let fabric = state.fabrics.fabric_mut(FABRIC).unwrap();
            for node_id in 42..45 {
                let mut entry = AclEntry::new(Some(FABRIC), Privilege::OPERATE, AuthMode::Case);
                entry.add_subject(node_id).unwrap();
                entry
                    .add_target(Target::new(Some(0), Some(ota_prov::FULL_CLUSTER.id), None))
                    .unwrap();
                fabric.acl_add(entry).unwrap();
            }
        });
        assert!(!may_invoke_all(&matter, 50, &ota_prov::FULL_CLUSTER));

        assert!(admit_devices(&matter, FABRIC).unwrap());
        assert!(!admit_devices(&matter, FABRIC).unwrap(), "once is enough");
        for node_id in [42, 50] {
            assert!(may_invoke_all(&matter, node_id, &ota_prov::FULL_CLUSTER));
            assert!(may_invoke_all(&matter, node_id, &webrtc_req::FULL_CLUSTER));
        }
        // The controller's own, and the one for devices.
        let entries = |state: &mut rs_matter::MatterState| {
            state.fabrics.fabric(FABRIC).unwrap().acl_iter().count()
        };
        assert_eq!(matter.with_state(entries), 2);
    }
}
