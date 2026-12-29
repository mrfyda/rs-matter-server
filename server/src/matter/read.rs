//! Reads and subscriptions as a client words them, and what comes back.
//!
//! The server's own reads want values and nothing else. A client that builds a
//! Matter request itself also wants to know which paths the device declined,
//! and which data versions the values belong to.

use std::collections::BTreeMap;
use std::num::NonZeroU8;

use serde_json::{json, Map, Value};

use rs_matter::crypto::Crypto;
use rs_matter::error::Error;
use rs_matter::im::{
    AttrPath, AttrResp, DataVersionFilter, EventFilter, EventPath, EventResp, ImClient,
    ReportDataResp, SubscribeOutcome, TxOutcome,
};
use rs_matter::Matter;

use crate::protocol::error::{ApiError, DeviceStatus};
use crate::protocol::model::{AttributesData, MatterNodeEvent};

use super::interaction::{
    collect_attributes, device_status, im_error, no_answer, node_events, open,
};

/// What to read or subscribe to. At least one path is needed, and a filter only
/// goes with paths of its kind.
#[derive(Clone, Debug, Default)]
pub struct ReadRequest {
    pub attributes: Vec<AttrPath>,
    pub events: Vec<EventPath>,
    /// Leaves out events with a lower number.
    pub event_min: Option<u64>,
    pub fabric_filtered: bool,
    /// Leaves out clusters that still have the given version.
    pub data_versions: Vec<DataVersionFilter>,
}

/// The device's answer to a [`ReadRequest`], or a later report.
#[derive(Clone, Debug, Default)]
pub struct Report {
    pub attributes: AttributesData,
    pub events: Vec<MatterNodeEvent>,
    /// The paths that the device declined, as it names them.
    pub attribute_status: BTreeMap<String, DeviceStatus>,
    pub event_status: BTreeMap<String, DeviceStatus>,
    /// By `endpoint/cluster`.
    pub data_versions: BTreeMap<String, u32>,
}

impl Report {
    /// Add one message of the answer.
    pub fn collect(&mut self, node_id: u64, response: &ReportDataResp<'_>) -> Result<(), ApiError> {
        collect_attributes(&mut self.attributes, response, &mut None)?;
        self.events.extend(node_events(node_id, response));
        for report in response.attr_reports.iter().flat_map(|list| list.iter()) {
            match report.map_err(|e| im_error("attribute report", e))? {
                AttrResp::Data(data) => {
                    if let (Some(endpoint), Some(cluster), Some(version)) =
                        (data.path.endpoint, data.path.cluster, data.data_ver)
                    {
                        self.data_versions
                            .insert(format!("{endpoint}/{cluster}"), version);
                    }
                }
                AttrResp::Status(status) => {
                    let path = &status.path;
                    self.attribute_status.insert(
                        any_path(path.endpoint, path.cluster, path.attr),
                        device_status(&status.status),
                    );
                }
            }
        }
        for report in response.event_reports.iter().flat_map(|list| list.iter()) {
            if let Ok(EventResp::Status(status)) = report {
                let path = &status.path;
                self.event_status.insert(
                    any_path(path.endpoint, path.cluster, path.event),
                    device_status(&status.status),
                );
            }
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.attributes.is_empty()
            && self.events.is_empty()
            && self.attribute_status.is_empty()
            && self.event_status.is_empty()
    }

    pub fn to_json(&self) -> Value {
        let mut wire = json!({ "attributes": self.attributes, "events": self.events });
        for (name, statuses) in [
            ("attribute_status", &self.attribute_status),
            ("event_status", &self.event_status),
        ] {
            if !statuses.is_empty() {
                let statuses = statuses
                    .iter()
                    .map(|(path, status)| (path.clone(), status.to_json()));
                wire[name] = Value::Object(Map::from_iter(statuses));
            }
        }
        if !self.data_versions.is_empty() {
            wire["data_versions"] = json!(self.data_versions);
        }
        wire
    }
}

/// A path in the form clients use, with `*` for what it leaves open.
fn any_path(endpoint: Option<u16>, cluster: Option<u32>, element: Option<u32>) -> String {
    let part = |id: Option<u32>| id.map_or("*".to_string(), |id| id.to_string());
    format!(
        "{}/{}/{}",
        part(endpoint.map(u32::from)),
        part(cluster),
        part(element)
    )
}

/// The part of a request that a read and a subscription have in common. A macro,
/// as the builders of the two are different types.
macro_rules! write_paths {
    ($builder:expr, $request:expr) => {{
        let request: &ReadRequest = $request;
        let filtered = request.fabric_filtered;
        let builder = if request.events.is_empty() {
            $builder
                .attr_requests_from(&request.attributes)?
                .fabric_filtered(filtered)?
        } else {
            let builder = if request.attributes.is_empty() {
                $builder.event_requests_from(&request.events)?
            } else {
                $builder
                    .attr_requests_from(&request.attributes)?
                    .event_requests_from(&request.events)?
            };
            match request.event_min {
                Some(event_min) => builder
                    .event_filters_from(&[EventFilter {
                        node: None,
                        event_min: Some(event_min),
                    }])?
                    .fabric_filtered(filtered)?,
                None => builder.fabric_filtered(filtered)?,
            }
        };
        if request.data_versions.is_empty() {
            builder.end()
        } else {
            builder.dataver_filters_from(&request.data_versions)?.end()
        }
    }};
}

pub async fn read<C: Crypto>(
    matter: &Matter<'_>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
    request: &ReadRequest,
) -> Result<Report, ApiError> {
    let exchange = open(matter, crypto, fabric_index, node_id).await?;
    let mut sender = exchange
        .read_sender()
        .await
        .map_err(|e| im_error("read exchange", e))?;
    let mut chunk = loop {
        match sender
            .tx()
            .await
            .map_err(|e| no_answer(node_id, "read request", e))?
        {
            TxOutcome::BuildRequest(builder) => {
                let build = || -> Result<_, Error> { write_paths!(builder, request) };
                sender = build().map_err(|e| im_error("read build", e))?;
            }
            TxOutcome::GotResponse(chunk) => break chunk,
        }
    };

    let mut report = Report::default();
    loop {
        let response = chunk.response().map_err(|e| im_error("read response", e))?;
        report.collect(node_id, &response)?;
        match chunk
            .complete()
            .await
            .map_err(|e| im_error("read completion", e))?
        {
            Some(next) => chunk = next,
            None => return Ok(report),
        }
    }
}

/// How often a device is to report, and whether to keep other subscriptions.
#[derive(Clone, Copy, Debug)]
pub struct Terms {
    pub min_interval_secs: u16,
    pub max_interval_secs: u16,
    pub keep_subscriptions: bool,
}

/// What a device confirmed when it accepted a subscription, plus the snapshot
/// it primed the subscription with.
///
/// The priming report is a full read of everything subscribed, so establishing
/// a subscription doubles as an interview — the caller gets the node's current
/// state without a second round-trip.
#[derive(Debug)]
pub struct Subscription {
    pub subscription_id: u32,
    /// The longest the device may stay silent before it owes a report. It
    /// chooses this, within the ceiling the request asked for.
    pub max_interval_secs: u16,
    pub priming: Report,
}

pub async fn subscribe<C: Crypto>(
    matter: &Matter<'_>,
    crypto: C,
    fabric_index: NonZeroU8,
    node_id: u64,
    request: &ReadRequest,
    terms: Terms,
) -> Result<Subscription, ApiError> {
    let exchange = open(matter, crypto, fabric_index, node_id).await?;
    let mut sender = exchange
        .subscribe_sender()
        .await
        .map_err(|e| im_error("subscribe exchange", e))?;
    let mut chunk = loop {
        match sender
            .tx()
            .await
            .map_err(|e| no_answer(node_id, "subscribe request", e))?
        {
            TxOutcome::BuildRequest(builder) => {
                let build = || -> Result<_, Error> {
                    let builder = builder
                        .keep_subs(terms.keep_subscriptions)?
                        .min_int_floor(terms.min_interval_secs)?
                        .max_int_ceil(terms.max_interval_secs)?;
                    write_paths!(builder, request)
                };
                sender = build().map_err(|e| im_error("subscribe build", e))?;
            }
            TxOutcome::GotResponse(chunk) => break chunk,
        }
    };

    // The priming report arrives before the subscription is confirmed, in as
    // many chunks as the node needs.
    let mut priming = Report::default();
    loop {
        let response = chunk
            .response()
            .map_err(|e| im_error("subscribe report", e))?;
        priming.collect(node_id, &response)?;
        match chunk
            .complete()
            .await
            .map_err(|e| im_error("subscribe priming", e))?
        {
            SubscribeOutcome::NextChunk(next) => chunk = next,
            SubscribeOutcome::Established(established) => {
                return Ok(Subscription {
                    subscription_id: established.subscription_id,
                    max_interval_secs: established.max_int,
                    priming,
                })
            }
        }
    }
}
