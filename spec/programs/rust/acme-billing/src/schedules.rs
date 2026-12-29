//! Code schedules (registered with the definitions) and a data schedule made at run time.

use std::time::Duration;

use chrono_tz::Tz;
use perennial::{Client, Graph, Schedule, ScheduleCreateOutcome, SchedulePattern, Task};

use crate::shared::{DunningSweepInput, ReconcileInput};
use crate::tasks::payments::SweepOverdueInvoices;
use crate::workflows::nightly_reconcile::NightlyReconcile;

pub fn daily_reconcile() -> Schedule {
    let platform = ReconcileInput {
        tenant_id: "platform".to_string(),
        account_ids: vec![
            "acct-us".to_string(),
            "acct-eu".to_string(),
            "acct-apac".to_string(),
        ],
    };
    Schedule::new(
        "daily_reconcile_platform",
        NightlyReconcile::call(platform),
        SchedulePattern::daily(2, 0),
        Tz::UTC,
        1,
    )
}

pub fn hourly_dunning_sweep() -> Schedule {
    Schedule::new(
        "hourly_dunning_sweep",
        SweepOverdueInvoices::call(DunningSweepInput { lookback_hours: 24 }),
        SchedulePattern::interval(Duration::from_hours(1)),
        Tz::UTC,
        2,
    )
}

/// Creates the nightly reconciliation schedule of one tenant (owned by data). The caller matches
/// the outcome.
pub async fn enable_tenant_reconcile(
    app: &Client,
    tenant_id: &str,
    account_ids: Vec<String>,
) -> ScheduleCreateOutcome {
    // A data schedule is the same Schedule value as a code schedule, and create takes it with a
    // reason. The name acts as the key of the call: the same create again gives
    // ScheduleAlreadyCreated, and a name with another definition gives ScheduleNameTaken.
    let input = ReconcileInput {
        tenant_id: tenant_id.to_string(),
        account_ids,
    };
    let schedule = Schedule::new(
        format!("tenant_{tenant_id}_reconcile"),
        NightlyReconcile::call(input),
        SchedulePattern::daily(3, 30),
        Tz::UTC,
        1,
    );
    let reason = format!("enabled nightly reconciliation for tenant {tenant_id}");
    app.schedules().create(schedule, &reason).await
}
