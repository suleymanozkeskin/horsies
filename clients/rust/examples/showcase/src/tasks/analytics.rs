//! Reporting tasks that the schedules and the maintenance workflows send:
//! rollups, sweeps, audits, the catalog import and the export drill.

use perennial::{Attempt, AttemptStop, Execution, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::domain::{
    AbandonedCartSweep, AcmeCode, CatalogChunk, ExportManifest, RegionalRollup, RetentionAudit,
    SalesRollup,
};
use crate::{simulate, tuning};

use super::{crash_retry, export_retry, payload_len, QUEUE_ANALYTICS, SHARED_TASK_TIMEOUT};

/// A drawn count in `low..=high` for `parts`, as the `i32` of a payload.
fn drawn_count(low: i64, high: i64, parts: &[&str]) -> i32 {
    i32::try_from(simulate::integer(low, high, parts)).unwrap_or(i32::MAX)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SalesRollupInput {
    pub window: String,
}

/// Roll the sales of one window up.
pub struct SalesRollupTask;

#[perennial::task]
impl Task for SalesRollupTask {
    const NAME: &'static str = "sales_rollup";
    type Input = SalesRollupInput;
    type Output = SalesRollup;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: SalesRollupInput,
    ) -> Result<SalesRollup, AttemptStop<AcmeCode>> {
        let window = input.window;
        let orders_counted = drawn_count(20, 400, &[&window, "orders"]);
        let gross_cents = orders_counted * drawn_count(2_000, 9_000, &[&window, "basket"]);
        Ok(SalesRollup {
            orders_counted,
            gross_cents,
            captured_cents: gross_cents / 10 * 9,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AbandonedCartSweepInput {
    pub older_than_minutes: i32,
}

/// Count the carts that were left longer than `older_than_minutes`.
pub struct AbandonedCartSweepTask;

#[perennial::task]
impl Task for AbandonedCartSweepTask {
    const NAME: &'static str = "abandoned_cart_sweep";
    type Input = AbandonedCartSweepInput;
    type Output = AbandonedCartSweep;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: AbandonedCartSweepInput,
    ) -> Result<AbandonedCartSweep, AttemptStop<AcmeCode>> {
        let window = input.older_than_minutes.to_string();
        let swept = drawn_count(0, 12, &[&window, "swept"]);
        let oldest_order_id = match swept {
            0 => None,
            _ => Some(format!(
                "ACME-{:05}",
                drawn_count(1, 99_999, &[&window, "oldest"])
            )),
        };
        Ok(AbandonedCartSweep {
            swept,
            oldest_order_id,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegionalRollupInput {
    pub region: String,
}

/// Roll the sales of one region up.
pub struct RegionalRollupTask;

#[perennial::task]
impl Task for RegionalRollupTask {
    const NAME: &'static str = "regional_rollup";
    type Input = RegionalRollupInput;
    type Output = RegionalRollup;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: RegionalRollupInput,
    ) -> Result<RegionalRollup, AttemptStop<AcmeCode>> {
        let region = input.region;
        let orders_counted = drawn_count(5, 120, &[&region, "orders"]);
        let gross_cents = orders_counted * drawn_count(2_000, 9_000, &[&region, "basket"]);
        Ok(RegionalRollup {
            region,
            orders_counted,
            gross_cents,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionAuditInput {
    pub older_than_days: i32,
}

/// Count the rows that retention can prune after `older_than_days`.
pub struct RetentionAuditTask;

#[perennial::task]
impl Task for RetentionAuditTask {
    const NAME: &'static str = "retention_audit";
    type Input = RetentionAuditInput;
    type Output = RetentionAudit;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: RetentionAuditInput,
    ) -> Result<RetentionAudit, AttemptStop<AcmeCode>> {
        let window = input.older_than_days.to_string();
        let orders_examined = drawn_count(100, 5_000, &[&window, "examined"]);
        Ok(RetentionAudit {
            older_than_days: input.older_than_days,
            orders_examined,
            rows_prunable: orders_examined / 4,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogImportChunkInput {
    pub import_id: String,
    pub chunk_index: i32,
}

/// Import one chunk of a catalog import.
pub struct CatalogImportChunk;

#[perennial::task]
impl Task for CatalogImportChunk {
    const NAME: &'static str = "catalog_import_chunk";
    type Input = CatalogImportChunkInput;
    type Output = CatalogChunk;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: CatalogImportChunkInput,
    ) -> Result<CatalogChunk, AttemptStop<AcmeCode>> {
        let chunk = input.chunk_index.to_string();
        let checksum = simulate::integer(
            0,
            i64::from(u32::MAX),
            &[&input.import_id, &chunk, "checksum"],
        );
        Ok(CatalogChunk {
            chunk_index: input.chunk_index,
            rows: payload_len(tuning::CATALOG_IMPORT_ROWS_PER_CHUNK),
            checksum: format!("{checksum:08x}"),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlakyExportInput {
    pub export_id: String,
}

/// Write one export. `chaos` sends these while an operator restarts the
/// worker: a run that the restart ends is retried by its
/// process loss codes.
pub struct FlakyExport;

#[perennial::task]
impl Task for FlakyExport {
    const NAME: &'static str = "flaky_export";
    type Input = FlakyExportInput;
    type Output = ExportManifest;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(export_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: FlakyExportInput,
    ) -> Result<ExportManifest, AttemptStop<AcmeCode>> {
        let rows = drawn_count(1_000, 50_000, &[&input.export_id, "rows"]);
        Ok(ExportManifest {
            export_id: input.export_id,
            rows,
        })
    }
}
