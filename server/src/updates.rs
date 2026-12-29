//! How a node's values change, and how clients hear of it.
//!
//! Reports, polls, interviews, reads and writes all end here, so a value is
//! never announced without being stored, or stored without being saved.

use crate::camera::watch;
use crate::protocol::error::ApiError;
use crate::protocol::events::Event;
use crate::protocol::model::{AttributesData, MatterNodeData, MatterNodeEvent};
use crate::protocol::now_iso;
use crate::state::ServerContext;
use crate::storage::nodes::Coverage;
use crate::storage::InterviewDiff;

/// Values a node reported, or was polled for.
pub fn reported(
    context: &ServerContext,
    node_id: u64,
    attributes: AttributesData,
    coverage: Coverage,
) {
    let Some(diff) = context
        .nodes
        .merge_attributes(node_id, attributes, coverage)
    else {
        return;
    };
    watch::note_changes(context, &diff, true);
    if diff.changed_attributes.is_empty()
        && diff.endpoints_added.is_empty()
        && diff.endpoints_removed.is_empty()
    {
        return;
    }
    announce(context, &diff);
    context.events.publish(Event::node_updated(&diff.node));
    context.nodes.save_soon();
}

/// Something that happened at a node.
pub fn event_reported(context: &ServerContext, event: MatterNodeEvent) {
    context.events.publish(Event::node_event(&event));
    context.record_node_event(event);
}

/// Values a client read or wrote. Returns whether any of them changed.
pub fn accessed(context: &ServerContext, node_id: u64, attributes: AttributesData) -> bool {
    let Some(diff) = context
        .nodes
        .merge_attributes(node_id, attributes, Coverage::Partial)
    else {
        return false;
    };
    if diff.changed_attributes.is_empty() {
        return false;
    }
    watch::note_changes(context, &diff, false);
    announce(context, &diff);
    context.nodes.save_soon();
    true
}

/// Everything a node has, read again.
pub fn interviewed(
    context: &ServerContext,
    node_id: u64,
    attributes: AttributesData,
) -> Result<MatterNodeData, ApiError> {
    let first = context.nodes.awaiting_first_interview(node_id);
    let diff = store_interview(context, node_id, attributes)?;
    // The reference client drops attribute updates for endpoints it does not
    // know, and it knows none of a node it was given without attributes.
    if !first {
        announce(context, &diff);
    }
    context.events.publish(Event::node_updated(&diff.node));
    Ok(diff.node)
}

/// Everything a node that has just been commissioned has.
pub fn commissioned(
    context: &ServerContext,
    node_id: u64,
    attributes: AttributesData,
) -> Result<MatterNodeData, ApiError> {
    let diff = store_interview(context, node_id, attributes)?;
    context.events.publish(Event::node_added(&diff.node));
    Ok(diff.node)
}

fn store_interview(
    context: &ServerContext,
    node_id: u64,
    attributes: AttributesData,
) -> Result<InterviewDiff, ApiError> {
    let diff = context
        .nodes
        .apply_interview(node_id, attributes, now_iso())
        .ok_or_else(|| ApiError::node_not_exists(node_id))?;
    watch::note_changes(context, &diff, true);
    if let Err(error) = context.nodes.save() {
        log::warn!("Could not persist node {}'s interview: {}", node_id, error);
    }
    Ok(diff)
}

fn announce(context: &ServerContext, diff: &InterviewDiff) {
    let node_id = diff.node.node_id;
    let events = &context.events;
    for endpoint in &diff.endpoints_added {
        events.publish(Event::endpoint_added(node_id, *endpoint));
    }
    for endpoint in &diff.endpoints_removed {
        events.publish(Event::endpoint_removed(node_id, *endpoint));
    }
    for (path, value) in &diff.changed_attributes {
        events.publish(Event::attribute_updated(node_id, path, value.clone()));
    }
}
