//! The warehouse transfer: pick the source warehouse, then put the units
//! back on the shelf at the destination.

use std::time::Duration;

use perennial::Task;
use perennial::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::StockRelease;
use crate::tasks::inventory::{ReleaseStock, ReleaseStockInput};
use crate::tasks::orders::{AllocateWarehouse, AllocateWarehouseInput};

/// The SKU that the graph transfers.
pub const SKU: &str = "ACME-SKU-0001";
/// The units that the graph transfers.
pub const QUANTITY: i32 = 5;

/// The warehouse transfer workflow. Its output is the release.
pub struct WarehouseTransfer;

#[perennial::workflow]
impl Graph for WarehouseTransfer {
    const NAME: &'static str = "warehouse_transfer";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = StockRelease;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<StockRelease> {
        let allocate = g.task(
            "allocate_warehouse",
            AllocateWarehouse::node_call(AllocateWarehouseInput {
                sku: SKU.to_owned(),
                quantity: QUANTITY,
            }),
        );
        let release = g.task_after(
            "release_stock",
            ReleaseStock::node_call(ReleaseStockInput {
                sku: SKU.to_owned(),
                quantity: QUANTITY,
            }),
            AllOf::new().completed(&allocate),
        );
        g.end(&release, AllOf::new().completed(&release))
    }
}
