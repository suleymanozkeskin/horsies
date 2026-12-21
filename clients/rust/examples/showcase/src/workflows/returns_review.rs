//! The returns workflow: receive the item, inspect it, then restock it or
//! write it off. A damaged item fails the inspection; the settle node takes a
//! failed dependency, so it writes the item off.

use std::time::Duration;

use horsies::Task;
use horsies::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};
use serde::{Deserialize, Serialize};

use crate::domain::RestockDecision;
use crate::tasks::returns::{
    InspectItem, InspectItemInput, ReceiveReturn, ReceiveReturnInput, RestockOrWriteoff,
    RestockOrWriteoffInput,
};

/// The params of one return.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReturnsParams {
    pub return_id: String,
    pub order_id: String,
    pub sku: String,
    pub quantity: i32,
}

/// The returns workflow. Its output is the restock decision.
pub struct ReturnsReview;

#[horsies::workflow]
impl Graph for ReturnsReview {
    const NAME: &'static str = "returns_review";
    const VERSION: u16 = 1;
    type Input = ReturnsParams;
    type Output = RestockDecision;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            check_params(),
        )
    }

    fn build(g: &mut GraphBuilder, params: ReturnsParams) -> GraphEnd<RestockDecision> {
        let receive = g.task(
            "receive_return",
            ReceiveReturn::call(ReceiveReturnInput {
                return_id: params.return_id.clone(),
                order_id: params.order_id,
                sku: params.sku,
                quantity: params.quantity,
            }),
        );
        let inspect = g.task_after(
            "inspect_item",
            InspectItem::call(InspectItemInput {
                return_id: params.return_id.clone(),
            }),
            AllOf::new().completed(&receive),
        );
        let settle = g.task_after(
            "restock_or_writeoff",
            RestockOrWriteoff::call(RestockOrWriteoffInput {
                return_id: params.return_id,
                inspection: inspect.outcome(),
            }),
            AllOf::new().ended(&inspect),
        );
        g.end(&settle, AllOf::new().completed(&settle))
    }
}

/// The check case of the returns graph.
pub fn check_params() -> ReturnsParams {
    ReturnsParams {
        return_id: "RET-CHECK".to_owned(),
        order_id: "ACME-CHECK-0001".to_owned(),
        sku: "ACME-SKU-0001".to_owned(),
        quantity: 1,
    }
}
