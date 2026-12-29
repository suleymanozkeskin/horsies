//! The win-back workflow: sweep the abandoned carts, then send the
//! win-back segment to them.

use std::time::Duration;

use perennial::Task;
use perennial::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::MarketingBlast;
use crate::tasks::analytics::{AbandonedCartSweepInput, AbandonedCartSweepTask};
use crate::tasks::notify::{WinbackBlast, WinbackBlastInput};
use crate::tuning;

/// The segment that the graph sends to.
pub const SEGMENT: &str = "CHECK-SEGMENT";

/// The win-back workflow. Its output is the send.
pub struct CustomerWinback;

#[perennial::workflow]
impl Graph for CustomerWinback {
    const NAME: &'static str = "customer_winback";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = MarketingBlast;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<MarketingBlast> {
        let sweep = g.task(
            "abandoned_cart_sweep",
            AbandonedCartSweepTask::node_call(AbandonedCartSweepInput {
                older_than_minutes: tuning::ABANDONED_CART_AGE_MINUTES,
            }),
        );
        let blast = g.task_after(
            "winback_blast",
            WinbackBlast::node_call(WinbackBlastInput {
                segment: SEGMENT.to_owned(),
                sweep: sweep.outcome(),
            }),
            AllOf::new().completed(&sweep),
        );
        g.end(&blast, AllOf::new().completed(&blast))
    }
}
