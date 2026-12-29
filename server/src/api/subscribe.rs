//! Subscriptions that clients open themselves, for a server that is told not to
//! subscribe on its own.

use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::matter::read::Terms;
use crate::protocol::error::{ApiError, ApiResult, ErrorCode};
use crate::protocol::message::Args;

use super::read::{note_values, read_request, require_device};
use super::CallContext;

/// How long `enable_auto_subscription` waits for the subscription. The
/// reference's own.
const ACTIVE_WITHIN: Duration = Duration::from_secs(255);

pub async fn subscribe(args: &Args, context: CallContext<'_>) -> ApiResult {
    require_mode(context)?;
    let node_id = require_device(args, context)?;
    let terms = terms(args)?;
    let mut request = read_request(args)?;
    let entries = args.array("event_paths")?.into_iter().flatten();
    for (path, entry) in request.events.iter_mut().zip(entries) {
        path.is_urgent = Args::new(entry.clone()).bool("is_urgent")?;
    }
    let refuse_auto = || match context.server.auto_subscribes(node_id) {
        true => Err(ApiError::invalid_args(format!(
            "The server has its own subscription to node {node_id}"
        ))),
        false => Ok(()),
    };
    refuse_auto()?;

    let fabric_filtered = request.fabric_filtered;
    let subscriptions = &context.server.client_subscriptions;
    let opening = subscriptions.opening(node_id);
    let subscription = context
        .server
        .matter
        .subscribe_to(node_id, request, terms)
        .await?;
    refuse_auto()?;
    if !terms.keep_subscriptions {
        for ended in subscriptions.end_node(node_id) {
            context.server.events.publish(ended);
        }
    }
    let id = subscription.subscription_id;
    let early = subscriptions
        .opened(
            (node_id, id),
            context.connection_id,
            Duration::from_secs(subscription.max_interval_secs.into()),
            fabric_filtered,
        )
        .ok_or_else(|| {
            ApiError::sdk(format!(
                "Node {node_id} gave the id {id}, which another subscription has"
            ))
        })?;
    drop(opening);
    let priming = subscription.priming;
    note_values(context, node_id, fabric_filtered, &priming.attributes);
    for event in early {
        context.server.events.publish(event);
    }
    let mut wire = priming.to_json();
    wire["subscription_id"] = id.into();
    Ok(wire)
}

fn terms(args: &Args) -> Result<Terms, ApiError> {
    let min_interval_secs = args.req_u16("min_interval")?;
    let max_interval_secs = args.req_u16("max_interval")?;
    if max_interval_secs < min_interval_secs {
        return Err(ApiError::invalid_args(
            "max_interval must not be below min_interval",
        ));
    }
    Ok(Terms {
        min_interval_secs,
        max_interval_secs,
        keep_subscriptions: args.bool_or("keep_subscriptions", false)?,
    })
}

/// Matter has no message for this: the device ends the subscription when its next
/// report is refused.
pub fn unsubscribe(args: &Args, context: CallContext<'_>) -> ApiResult {
    require_mode(context)?;
    let node_id = args.req_u64("node_id")?;
    let subscription_id = args.req_u32("subscription_id")?;
    let subscriptions = &context.server.client_subscriptions;
    if !subscriptions.close(context.connection_id, node_id, subscription_id) {
        return Err(ApiError::invalid_args(format!(
            "This connection has no subscription {subscription_id} to node {node_id}"
        )));
    }
    Ok(Value::Null)
}

/// Switch the server's own subscription to a node on, and wait until it is
/// active. It stays on if that fails.
pub async fn enable_auto_subscription(args: &Args, context: CallContext<'_>) -> ApiResult {
    require_mode(context)?;
    let node_id = require_device(args, context)?;
    let server = context.server;
    let available = || server.nodes.get(node_id).map(|node| node.available);
    let was_available = available().unwrap_or(false);
    let not_ready = |why: String| ApiError::new(ErrorCode::NodeNotReady, why);
    server.set_auto_subscribes(node_id, true);
    server.look_at(node_id);
    let give_up = Instant::now() + ACTIVE_WITHIN;
    loop {
        if server.subscriptions.is_live(node_id) {
            return Ok(Value::Null);
        }
        async_io::Timer::after(Duration::from_millis(50)).await;
        match available() {
            None => return Err(ApiError::node_not_exists(node_id)),
            // Only news counts: a node that was lost before may still answer.
            Some(false) if was_available => return Err(ApiError::node_not_resolving(node_id)),
            _ if !server.auto_subscribes(node_id) => {
                return Err(not_ready(format!(
                    "The subscription to node {node_id} was switched off again"
                )))
            }
            _ if Instant::now() >= give_up => {
                return Err(not_ready(format!(
                    "Node {node_id} was not subscribed within {} s",
                    ACTIVE_WITHIN.as_secs()
                )))
            }
            _ => {}
        }
    }
}

pub fn disable_auto_subscription(args: &Args, context: CallContext<'_>) -> ApiResult {
    require_mode(context)?;
    let node_id = require_device(args, context)?;
    context.server.set_auto_subscribes(node_id, false);
    Ok(json!(null))
}

fn require_mode(context: CallContext<'_>) -> Result<(), ApiError> {
    if context.server.runtime.auto_subscription_disabled {
        return Ok(());
    }
    Err(ApiError::invalid_args(
        "The server subscribes to every node itself, unless it runs with --disable-auto-subscription",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests_support::{call, test_context_with_device};
    use crate::matter::actor::{MatterOp, MatterOutcome};
    use crate::matter::read::{Report, Subscription};
    use crate::state::ServerContext;
    use futures_lite::future::{block_on, zip};

    fn context(disabled: bool) -> ServerContext {
        let mut context = test_context_with_device(|op| {
            let MatterOp::Subscribe { terms, request, .. } = op else {
                panic!("not a subscription");
            };
            assert_eq!(terms.max_interval_secs, 60);
            assert_eq!(request.events[0].is_urgent, Some(true));
            Ok(MatterOutcome::Subscribed(Subscription {
                subscription_id: 7,
                max_interval_secs: 60,
                priming: Report {
                    attributes: [("1/6/0".to_string(), json!(true))].into(),
                    ..Report::default()
                },
            }))
        });
        context.runtime.auto_subscription_disabled = disabled;
        context
    }

    fn request() -> Args {
        Args::new(json!({
            "node_id": 1,
            "attribute_paths": ["1/6/0"],
            "event_paths": [{ "path": "1/59/*", "is_urgent": true }],
            "min_interval": 0,
            "max_interval": 60,
        }))
    }

    #[test]
    fn a_subscription_belongs_to_the_connection_that_opens_it() {
        let context = context(true);
        let answer = block_on(subscribe(&request(), call(&context))).unwrap();
        assert_eq!(
            answer,
            json!({ "subscription_id": 7, "attributes": { "1/6/0": true }, "events": [] })
        );
        assert_eq!(context.nodes.attribute(1, "1/6/0"), Some(json!(true)));

        // The device gives a new one the same id, having dropped the first.
        let events = context.events.subscribe();
        assert!(block_on(subscribe(&request(), call(&context))).is_ok());
        assert_eq!(events.try_recv().unwrap().name(), "subscription_ended");

        let args = Args::new(json!({ "node_id": 1, "subscription_id": 7 }));
        let other = CallContext {
            connection_id: 2,
            ..call(&context)
        };
        assert_eq!(unsubscribe(&args, other).unwrap_err().code.as_i64(), 8);
        assert_eq!(unsubscribe(&args, call(&context)).unwrap(), Value::Null);
        assert_eq!(
            unsubscribe(&args, call(&context))
                .unwrap_err()
                .code
                .as_i64(),
            8
        );
    }

    #[test]
    fn a_client_subscribes_only_where_the_server_does_not() {
        let refused = |context: &ServerContext, args: &Args| {
            let error = block_on(subscribe(args, call(context))).unwrap_err();
            assert_eq!(error.code.as_i64(), 8);
        };
        refused(&context(false), &request());
        let context = context(true);
        context.set_auto_subscribes(1, true);
        refused(&context, &request());
        context.set_auto_subscribes(1, false);
        let mut backwards = request().raw().clone();
        backwards["min_interval"] = json!(61);
        refused(&context, &Args::new(backwards));
    }

    #[test]
    fn switching_the_servers_own_subscription_on_waits_for_it() {
        let context = context(true);
        let args = Args::new(json!({ "node_id": 1 }));
        let subscribed = async {
            assert_eq!(context.next_due().await, 1);
            context
                .subscriptions
                .established(1, 7, Duration::from_secs(60));
        };
        let enable = enable_auto_subscription(&args, call(&context));
        let (answer, ()) = block_on(zip(enable, subscribed));
        assert_eq!(answer.unwrap(), Value::Null);
        disable_auto_subscription(&args, call(&context)).unwrap();
        assert!(!context.subscriptions.holds(1));

        // It is switched off again before the device answers.
        let off = async {
            context.next_due().await;
            disable_auto_subscription(&args, call(&context)).unwrap();
        };
        let enable = enable_auto_subscription(&args, call(&context));
        let (answer, ()) = block_on(zip(enable, off));
        assert_eq!(answer.unwrap_err().code, ErrorCode::NodeNotReady);
    }
}
