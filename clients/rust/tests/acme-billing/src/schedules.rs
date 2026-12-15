//! Code schedules (registered from the registry) and a data schedule made at run time.

use std::time::Duration;

use chrono_tz::Tz;
use horsies::{
    Client, Graph, Retention, Schedule, ScheduleCreateError, ScheduleCreated, SchedulePattern, Task,
};

use crate::domain::{DunningSweepInput, ReconcileInput};
use crate::shared::HOUR;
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
    .retention(Retention::days(30))
}

pub fn hourly_dunning_sweep() -> Schedule {
    let sweep = SweepOverdueInvoices::call(DunningSweepInput { lookback_hours: 24 });
    Schedule::new(
        "hourly_dunning_sweep",
        sweep,
        SchedulePattern::interval(Duration::from_secs(HOUR)),
        Tz::UTC,
        2,
    )
    .retention(Retention::days(7))
}

/// Creates the nightly reconciliation schedule of one tenant (owned by data). The caller matches the result.
pub async fn enable_tenant_reconcile(
    app: &Client,
    tenant_id: &str,
    account_ids: Vec<String>,
) -> Result<ScheduleCreated, ScheduleCreateError> {
    let input = ReconcileInput {
        tenant_id: tenant_id.to_string(),
        account_ids,
    };
    let reason = format!("enabled nightly reconciliation for tenant {tenant_id}");
    app.schedules()
        .create(
            &format!("tenant_{tenant_id}_reconcile"),
            NightlyReconcile::call(input),
            SchedulePattern::daily(3, 30),
            Tz::UTC,
            1,
            Some(Retention::days(30)),
            None,
            None,
            &reason,
        )
        .await
}
