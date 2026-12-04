//! The shipping workflow: book the courier, print the label, seed the
//! tracking code. The order workflow runs it as a child graph.

use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError, OnError,
};

use crate::domain::TrackingSeed;
use crate::tasks::shipping::{book_courier, print_label, tracking_seed};

/// The shipping workflow. Its inputs are the order, the courier and the
/// speed of one shipment; its result is the tracking code.
#[graph_workflow_builder("shipping")]
pub fn shipping(
    mut g: GraphWorkflowSpecBuilder,
    order_id: String,
    courier: String,
    express: bool,
) -> Result<GraphWorkflowSpec<TrackingSeed>, HorsiesError> {
    g.on_error(OnError::Fail);
    let book = g.task(
        book_courier::node()
            .node_id("book_courier")
            .set(book_courier::fields::order_id(), order_id.clone())?
            .set(book_courier::fields::courier(), courier)?
            .set(book_courier::fields::express(), express)?,
    )?;
    let label = g.task(
        print_label::node()
            .node_id("print_label")
            .set(print_label::fields::order_id(), order_id.clone())?
            .arg_from(print_label::fields::booking(), book),
    )?;
    let tracking = g.task(
        tracking_seed::node()
            .node_id("tracking_seed")
            .set(tracking_seed::fields::order_id(), order_id)?
            .arg_from(tracking_seed::fields::label(), label),
    )?;
    g.finish(tracking)
}

/// The check case of the shipping builder.
pub fn check_params() -> shipping::Input {
    shipping::Input {
        order_id: "CHECK-ORDER".to_owned(),
        courier: "fleetline".to_owned(),
        express: false,
    }
}
