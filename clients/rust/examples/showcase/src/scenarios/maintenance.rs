//! Maintenance workflow scenario.

use crate::workflows::customer_winback::CustomerWinback;
use crate::workflows::fraud_review::FraudReview;
use crate::workflows::price_sync::PriceSync;
use crate::workflows::seasonal_markdown::SeasonalMarkdown;
use crate::workflows::warehouse_transfer::WarehouseTransfer;

use super::{
    bullet, heading, prepare_database, register_runtime, say, start_workflow, ScenarioResult,
};
use perennial::{DurableFunction, Graph};

pub async fn run() -> ScenarioResult<()> {
    heading("Acme Clothing — maintenance");
    let (settings, store) = prepare_database().await?;
    let app = register_runtime(settings.sqlx_url())?;
    let price_sync = start_workflow(&app, PriceSync::call(())).await?;
    bullet(format!("price_sync: {price_sync}"));
    let customer_winback = start_workflow(&app, CustomerWinback::call(())).await?;
    bullet(format!("customer_winback: {customer_winback}"));
    let warehouse_transfer = start_workflow(&app, WarehouseTransfer::call(())).await?;
    bullet(format!("warehouse_transfer: {warehouse_transfer}"));
    let seasonal_markdown = start_workflow(&app, SeasonalMarkdown::call(())).await?;
    bullet(format!("seasonal_markdown: {seasonal_markdown}"));
    let fraud_review = start_workflow(&app, FraudReview::call(())).await?;
    bullet(format!("fraud_review: {fraud_review}"));
    say("maintenance workflows submitted");
    store.close().await;
    app.close().await;
    Ok(())
}
