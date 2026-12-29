//! The daily report: the sales rollup, then the abandoned-cart sweep, then
//! the win-back send to the swept carts.

use std::time::Duration;

use perennial::Task;
use perennial::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::AbandonedCartSweep;
use crate::tasks::analytics::{
    AbandonedCartSweepInput, AbandonedCartSweepTask, SalesRollupInput, SalesRollupTask,
};
use crate::tasks::notify::{WinbackBlast, WinbackBlastInput};
use crate::tuning;

/// The window that the graph reports.
pub const WINDOW: &str = "CHECK";

/// The daily report workflow. Its output is the sweep.
pub struct DailyReport;

#[perennial::workflow]
impl Graph for DailyReport {
    const NAME: &'static str = "daily_report";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = AbandonedCartSweep;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<AbandonedCartSweep> {
        let rollup = g.task(
            "sales_rollup",
            SalesRollupTask::node_call(SalesRollupInput {
                window: WINDOW.to_owned(),
            }),
        );
        let sweep = g.task_after(
            "abandoned_cart_sweep",
            AbandonedCartSweepTask::node_call(AbandonedCartSweepInput {
                older_than_minutes: tuning::ABANDONED_CART_AGE_MINUTES,
            }),
            AllOf::new().completed(&rollup),
        );
        let blast = g.task_after(
            "winback_blast",
            WinbackBlast::node_call(WinbackBlastInput {
                segment: format!("winback-{WINDOW}"),
                sweep: sweep.outcome(),
            }),
            AllOf::new().completed(&sweep),
        );
        g.end(&sweep, AllOf::new().completed(&sweep).completed(&blast))
    }
}
