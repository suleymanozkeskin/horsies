//! Failure and recovery scenario.

use crate::tasks::analytics::{FlakyExport, FlakyExportInput};
use crate::tuning;

use super::{bullet, heading, prepare_database, register_runtime, say, send_task, ScenarioResult};
use perennial::Task;

pub async fn run() -> ScenarioResult<()> {
    heading("Acme Clothing — chaos");
    let (settings, store) = prepare_database().await?;
    let app = register_runtime(settings.sqlx_url())?;
    for index in 0..tuning::CHAOS_EXPORT_COUNT {
        let _export = send_task(
            &app,
            FlakyExport::call(FlakyExportInput {
                export_id: format!("chaos-export-{index}"),
            }),
        )
        .await?;
    }
    bullet(format!(
        "submitted {} deterministic export drills",
        tuning::CHAOS_EXPORT_COUNT
    ));
    say("restart the worker during this bounded run to exercise recovery");
    store.close().await;
    app.close().await;
    Ok(())
}
