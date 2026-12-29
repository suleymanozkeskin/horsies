//! High-volume order scenario.

use std::time::Duration;

use super::{
    bullet, heading, load_catalog, next_order, prepare_database, register_runtime, say,
    send_standalone, start_order, ScenarioResult,
};
use crate::tuning;

pub async fn run() -> ScenarioResult<()> {
    heading("Acme Clothing — rush");
    let (settings, store) = prepare_database().await?;
    let catalog = load_catalog(&store).await?;
    let app = register_runtime(settings.sqlx_url())?;
    bullet(format!(
        "placing {} orders over {} seconds",
        tuning::RUSH_ORDER_COUNT,
        tuning::RUSH_WINDOW_SECONDS
    ));
    for _ in 0..tuning::RUSH_ORDER_COUNT {
        let order = next_order(&store, &catalog).await?;
        let _workflow = start_order(&app, order.clone()).await?;
        send_standalone(&app, &order).await?;
        tokio::time::sleep(Duration::from_secs_f64(
            tuning::RUSH_WINDOW_SECONDS as f64 / tuning::RUSH_ORDER_COUNT as f64,
        ))
        .await;
    }
    say("rush orders submitted");
    store.close().await;
    app.close().await;
    Ok(())
}
