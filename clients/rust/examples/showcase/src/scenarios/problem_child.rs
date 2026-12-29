//! Deliberate business failures, and returns of which some wait for a person.

use crate::settings::resolve_database_settings;
use crate::store::Store;
use crate::{simulate, tuning};

use super::{
    bullet, heading, is_damaged, load_catalog, register_runtime, reserve_order_id, run_url,
    start_order, start_return, store_order, ScenarioResult,
};

pub async fn run() -> ScenarioResult<()> {
    heading("Acme Clothing — problem child");
    let settings = resolve_database_settings().map_err(|error| error.to_string())?;
    let store = Store::connect(&settings)
        .await
        .map_err(|error| error.to_string())?;
    let catalog = load_catalog(&store).await?;
    let app = register_runtime(settings.sqlx_url())?;
    for index in 0..tuning::PROBLEM_CHILD_DECLINES {
        let declined = reserve_order_id(&store, |id| {
            simulate::draw(tuning::CARD_DECLINE_RATE, &[id, "card"])
        })
        .await?
        .ok_or_else(|| "no card-decline identity found".to_owned())?;
        let order = store_order(&store, &declined, &catalog).await?;
        let _declined = start_order(&app, order).await?;
        bullet(format!(
            "declined order {}/{}: {declined}",
            index + 1,
            tuning::PROBLEM_CHILD_DECLINES
        ));
    }
    let shortfall = reserve_order_id(&store, |id| {
        simulate::draw(tuning::STOCK_SHORTFALL_RATE, &[id, "shortfall"])
    })
    .await?
    .ok_or_else(|| "no stock-shortfall identity found".to_owned())?;
    let order = store_order(&store, &shortfall, &catalog).await?;
    let _short = start_order(&app, order).await?;
    bullet(format!("stock-shortfall order: {shortfall}"));
    let returns = store
        .list_returnable_orders(tuning::PROBLEM_CHILD_RETURNS as i64)
        .await
        .map_err(|error| error.to_string())?;
    if returns.is_empty() {
        bullet("no captured orders available for returns; run steady first");
    }
    for (order_id, sku, quantity) in returns {
        let started = start_return(&app, &store, order_id.clone(), sku, quantity).await?;
        let condition = if is_damaged(&started.return_id) {
            "damaged: it waits for a person, see decide-returns"
        } else {
            "resellable"
        };
        bullet(format!(
            "return {} of {order_id} ({condition})  ->  {}",
            started.return_id,
            run_url(&started.run_id)
        ));
    }
    store.close().await;
    app.close().await;
    Ok(())
}
