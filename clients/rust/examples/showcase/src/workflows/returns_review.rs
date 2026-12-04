//! The returns workflow: receive the item, inspect it, then restock it or
//! write it off. A damaged item fails the inspection, which pauses the
//! workflow (`OnError::Pause`); the settle node takes failed dependencies,
//! so a resume writes the item off.

use horsies::{
    graph_workflow_builder, AllowFailed, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    OnError,
};

use crate::domain::RestockDecision;
use crate::tasks::returns::{inspect_item, receive_return, restock_or_writeoff};

/// The returns workflow. Its inputs are the return, the order, the SKU and
/// the quantity of one return; its result is the restock decision.
#[graph_workflow_builder("returns_review")]
pub fn returns_review(
    mut g: GraphWorkflowSpecBuilder,
    return_id: String,
    order_id: String,
    sku: String,
    quantity: i32,
) -> Result<GraphWorkflowSpec<RestockDecision>, HorsiesError> {
    g.on_error(OnError::Pause);
    let receive = g.task(
        receive_return::node()
            .node_id("receive_return")
            .set(receive_return::fields::return_id(), return_id.clone())?
            .set(receive_return::fields::order_id(), order_id)?
            .set(receive_return::fields::sku(), sku)?
            .set(receive_return::fields::quantity(), quantity)?,
    )?;
    let inspect = g.task(
        inspect_item::node()
            .node_id("inspect_item")
            .set(inspect_item::fields::return_id(), return_id.clone())?
            .waits_for(receive),
    )?;
    let settle = g.task(
        restock_or_writeoff::node()
            .node_id("restock_or_writeoff")
            .set(restock_or_writeoff::fields::return_id(), return_id)?
            .arg_from(restock_or_writeoff::fields::inspection(), inspect)
            .allow_failed_dependencies(AllowFailed::All),
    )?;
    g.finish(settle)
}

/// The check case of the returns builder.
pub fn check_params() -> returns_review::Input {
    returns_review::Input {
        return_id: "RET-CHECK".to_owned(),
        order_id: "ACME-CHECK-0001".to_owned(),
        sku: "ACME-SKU-0001".to_owned(),
        quantity: 1,
    }
}
