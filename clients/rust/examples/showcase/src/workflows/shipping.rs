//! The shipping workflow: book the courier, print the label, seed the
//! tracking code. The order workflow runs it as a child workflow.

use std::time::Duration;

use perennial::Task;
use perennial::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};
use serde::{Deserialize, Serialize};

use crate::domain::TrackingSeed;
use crate::tasks::shipping::{
    BookCourier, BookCourierInput, PrintLabel, PrintLabelInput, TrackingSeedInput, TrackingSeedTask,
};

/// The params of one shipment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShippingParams {
    pub order_id: String,
    pub courier: String,
    pub express: bool,
}

/// The shipping workflow. Its output is the tracking code.
pub struct Shipping;

#[perennial::workflow]
impl Graph for Shipping {
    const NAME: &'static str = "shipping";
    const VERSION: u16 = 1;
    type Input = ShippingParams;
    type Output = TrackingSeed;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            check_params(),
        )
    }

    fn build(g: &mut GraphBuilder, params: ShippingParams) -> GraphEnd<TrackingSeed> {
        let book = g.task(
            "book_courier",
            BookCourier::node_call(BookCourierInput {
                order_id: params.order_id.clone(),
                courier: params.courier,
                express: params.express,
            }),
        );
        let label = g.task_after(
            "print_label",
            PrintLabel::node_call(PrintLabelInput {
                order_id: params.order_id.clone(),
                booking: book.outcome(),
            }),
            AllOf::new().completed(&book),
        );
        let tracking = g.task_after(
            "tracking_seed",
            TrackingSeedTask::node_call(TrackingSeedInput {
                order_id: params.order_id,
                label: label.outcome(),
            }),
            AllOf::new().completed(&label),
        );
        g.end(&tracking, AllOf::new().completed(&tracking))
    }
}

/// The check case of the shipping graph.
pub fn check_params() -> ShippingParams {
    ShippingParams {
        order_id: "CHECK-ORDER".to_owned(),
        courier: "fleetline".to_owned(),
        express: false,
    }
}
