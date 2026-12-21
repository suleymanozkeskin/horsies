//! Flash-sale campaign scenario.

use chrono::{Duration, SubsecRound, Utc};
use horsies::Deadline;

use crate::tasks::promotions::{UpdatePrice, UpdatePriceInput};
use crate::tuning;
use crate::workflows::flash_sale::FlashSale;

use super::{
    bullet, heading, load_catalog, prepare_database, register_runtime, say, send_task,
    start_workflow, ScenarioResult,
};
use horsies::{Graph, Task};

/// The campaign of the expiring price updates.
const PRICE_CAMPAIGN: &str = "flash-sale";

pub async fn run() -> ScenarioResult<()> {
    heading("Acme Clothing — flash sale");
    let (settings, store) = prepare_database().await?;
    let catalog = load_catalog(&store).await?;
    let app = register_runtime(settings.sqlx_url())?;
    for campaign in ["flash-a", "flash-b"] {
        let workflow_id = start_workflow(&app, FlashSale::call(())).await?;
        bullet(format!("{campaign}: {workflow_id}"));
    }
    let good_until =
        (Utc::now() + Duration::seconds(tuning::PRICE_GOOD_UNTIL_SECONDS)).trunc_subsecs(6);
    for index in 0..tuning::EXPIRING_PRICE_SENDS {
        let entry = &catalog[index % catalog.len()];
        let call = UpdatePrice::call(UpdatePriceInput {
            sku: entry.product.sku.clone(),
            campaign_id: PRICE_CAMPAIGN.to_owned(),
        })
        .deadline(Deadline::first_attempt_start_by(good_until));
        let _update = send_task(&app, call).await?;
    }
    say(format!(
        "submitted {} expiring price updates",
        tuning::EXPIRING_PRICE_SENDS
    ));
    store.close().await;
    app.close().await;
    Ok(())
}
