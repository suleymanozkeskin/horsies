//! The seasonal markdown: mark each SKU down, then roll the sales of the
//! campaign up.

use std::time::Duration;

use perennial::Task;
use perennial::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::SalesRollup;
use crate::tasks::analytics::{SalesRollupInput, SalesRollupTask};
use crate::tasks::promotions::{UpdatePrice, UpdatePriceInput};

/// The campaign that the graph marks down.
pub const CAMPAIGN_ID: &str = "MARKDOWN-CHECK";
/// The SKUs that the graph marks down: `ACME-SKU-0001` to this one.
pub const LAST_SKU: usize = 6;

/// The seasonal markdown workflow. Its output is the rollup.
pub struct SeasonalMarkdown;

#[perennial::workflow]
impl Graph for SeasonalMarkdown {
    const NAME: &'static str = "seasonal_markdown";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = SalesRollup;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<SalesRollup> {
        let mut markdowns = Vec::new();
        for (index, sku_number) in (1..=LAST_SKU).enumerate() {
            markdowns.push(g.task(
                format!("update_price_{index:02}"),
                UpdatePrice::node_call(UpdatePriceInput {
                    sku: format!("ACME-SKU-{sku_number:04}"),
                    campaign_id: CAMPAIGN_ID.to_owned(),
                }),
            ));
        }
        let rollup = g.task_after(
            "sales_rollup",
            SalesRollupTask::node_call(SalesRollupInput {
                window: format!("markdown-{CAMPAIGN_ID}"),
            }),
            AllOf::new().all_completed(&markdowns),
        );
        g.end(&rollup, AllOf::new().completed(&rollup))
    }
}
