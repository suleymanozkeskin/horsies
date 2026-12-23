//! Order flow used by the demo and by the bounded end-to-end gate.

use std::time::Duration;

use horsies::Client;

use super::{
    bullet, heading, load_catalog, next_order, prepare_database, register_runtime,
    reserve_order_id, run_url, say, send_standalone, send_task, start_order, start_return,
    start_workflow, store_order, web_base_url, ScenarioResult,
};
use crate::domain::{CatalogEntry, Order};
use crate::store::Store;
use crate::tasks::promotions::{
    ApplyPromotions, ApplyPromotionsInput, ComputeLoyaltyPoints, ComputeLoyaltyPointsInput,
};
use crate::workflows::restock::Restock;
use crate::{simulate, tuning};
use horsies::{Graph, Task};

pub fn start_fulfillment_hint(order: &Order) {
    say(format!(
        "{}  {} line(s), {:.2} EUR",
        order.order_id,
        order.lines.len(),
        order.total_cents as f64 / 100.0
    ));
}

async fn place_and_start(
    app: &Client,
    store: &Store,
    catalog: &[CatalogEntry],
) -> ScenarioResult<Order> {
    let order = next_order(store, catalog).await?;
    start_fulfillment_hint(&order);
    let workflow_id = start_order(app, order.clone()).await?;
    say(format!("  workflow: {}", run_url(&workflow_id)));
    send_standalone(app, &order).await?;
    Ok(order)
}

async fn spawn_return(app: &Client, store: &Store, order: &Order) -> ScenarioResult<()> {
    let line = order
        .lines
        .first()
        .ok_or_else(|| format!("order {} has no returnable line", order.order_id))?;
    let started = start_return(
        app,
        store,
        order.order_id.clone(),
        line.sku.clone(),
        line.quantity,
    )
    .await?;
    say(format!(
        "  return {}  ->  {}",
        started.return_id,
        run_url(&started.run_id)
    ));
    Ok(())
}

async fn spawn_restock(app: &Client) -> ScenarioResult<()> {
    let workflow_id = start_workflow(app, Restock::call(())).await?;
    say(format!("  restock  ->  {}", run_url(&workflow_id)));
    Ok(())
}

fn what_to_watch() {
    heading("what to watch");
    bullet("PSP_UNAVAILABLE: a payment task that is retried");
    bullet("CARD_DECLINED and INSUFFICIENT_STOCK: an order that fails and releases its stock");
    bullet("UNHANDLED_EXCEPTION: the panic of the bundle pricing, kept as data");
    bullet("DATA_CORRUPTION and LOYALTY_ENGINE_BUG: errors that a task declares");
    bullet("DAMAGED_ITEM: a return that waits for a person, see decide-returns");
    say("");
    bullet("Ctrl-C stops placing orders; the orders that started go on");
}

fn id_for_draw(rate: f64, label: &str, predicate: impl Fn(&str) -> bool) -> Option<String> {
    (0..100_000)
        .map(|index| format!("S4-{label}-{index:05}"))
        .find(|id| simulate::draw(rate, &[id, label]) && predicate(id))
}

async fn cover_failure_table(
    app: &Client,
    store: &Store,
    catalog: &[CatalogEntry],
) -> ScenarioResult<()> {
    let bundle = id_for_draw(tuning::PROMOTION_BUNDLE_BUG_RATE, "bundle-bug", |_| true)
        .ok_or_else(|| "could not find a bundle-bug identity".to_owned())?;
    let _bundle = send_task(
        app,
        ApplyPromotions::call(ApplyPromotionsInput { order_id: bundle }),
    )
    .await?;

    let size = id_for_draw(tuning::PROMOTION_SIZE_CODE_BUG_RATE, "size-code", |id| {
        !simulate::draw(tuning::PROMOTION_BUNDLE_BUG_RATE, &[id, "bundle-bug"])
    })
    .ok_or_else(|| "could not find a size-code identity".to_owned())?;
    let _size = send_task(
        app,
        ApplyPromotions::call(ApplyPromotionsInput { order_id: size }),
    )
    .await?;

    let loyalty = id_for_draw(tuning::LOYALTY_ENGINE_BUG_RATE, "lifetime-bug", |_| true)
        .ok_or_else(|| "could not find a loyalty identity".to_owned())?;
    let _loyalty = send_task(
        app,
        ComputeLoyaltyPoints::call(ComputeLoyaltyPointsInput {
            customer_id: loyalty,
            order_id: "S4-LOYALTY".to_owned(),
        }),
    )
    .await?;

    let card_id = reserve_order_id(store, |id| {
        simulate::draw(tuning::CARD_DECLINE_RATE, &[id, "card"])
            && !simulate::draw(tuning::STOCK_SHORTFALL_RATE, &[id, "shortfall"])
    })
    .await?
    .ok_or_else(|| "could not find a card-decline identity".to_owned())?;
    let card_order = store_order(store, &card_id, catalog).await?;
    let _card = start_order(app, card_order)
        .await
        .map_err(|error| format!("card-decline workflow: {error}"))?;

    let stock_id = reserve_order_id(store, |id| {
        simulate::draw(tuning::STOCK_SHORTFALL_RATE, &[id, "shortfall"])
    })
    .await?
    .ok_or_else(|| "could not find a stock-shortfall identity".to_owned())?;
    let stock_order = store_order(store, &stock_id, catalog).await?;
    let _stock = start_order(app, stock_order).await?;

    let psp_id = reserve_order_id(store, |id| {
        simulate::draw(tuning::PSP_UNAVAILABLE_RATE, &[id, "psp"])
            && !simulate::draw(tuning::CARD_DECLINE_RATE, &[id, "card"])
            && !simulate::draw(tuning::STOCK_SHORTFALL_RATE, &[id, "shortfall"])
    })
    .await?
    .ok_or_else(|| "could not find a PSP-unavailable identity".to_owned())?;
    let psp_order = store_order(store, &psp_id, catalog).await?;
    let _psp = start_order(app, psp_order).await?;

    let courier_id = reserve_order_id(store, |id| {
        simulate::draw(tuning::COURIER_FLAKE_RATE, &[id, "courier"])
            && !simulate::draw(tuning::CARD_DECLINE_RATE, &[id, "card"])
            && !simulate::draw(tuning::STOCK_SHORTFALL_RATE, &[id, "shortfall"])
    })
    .await?
    .ok_or_else(|| "could not find a courier-flake identity".to_owned())?;
    let courier_order = store_order(store, &courier_id, catalog).await?;
    let _courier = start_order(app, courier_order).await?;
    Ok(())
}

pub async fn run(max_orders: Option<usize>, cover_errors: bool, pace: f64) -> ScenarioResult<()> {
    heading("Acme Clothing — steady");
    let (settings, store) = prepare_database().await?;
    let catalog = load_catalog(&store).await?;
    let app = register_runtime(settings.sqlx_url())?;
    say(format!(
        "database: {} (resolved from {})",
        settings.database_name, settings.source
    ));
    bullet(format!("the links name a web UI at {}", web_base_url()));
    bullet(format!(
        "placing {}",
        max_orders
            .map(|count| format!("{count} bounded orders"))
            .unwrap_or_else(|| "orders until Ctrl-C".to_owned())
    ));
    what_to_watch();
    if cover_errors {
        cover_failure_table(&app, &store, &catalog).await?;
    }

    let mut placed = 0usize;
    let mut interrupted = false;
    loop {
        if max_orders.is_some_and(|limit| placed >= limit) {
            break;
        }
        let order = place_and_start(&app, &store, &catalog).await?;
        placed += 1;
        if placed.is_multiple_of(tuning::RETURN_SPAWN_EVERY) {
            spawn_return(&app, &store, &order).await?;
        }
        if placed.is_multiple_of(tuning::RESTOCK_SPAWN_EVERY) {
            spawn_restock(&app).await?;
        }
        if max_orders.is_none() {
            let delay = simulate::integer(
                tuning::STEADY_MIN_INTERARRIVAL_SECONDS as i64,
                tuning::STEADY_MAX_INTERARRIVAL_SECONDS as i64,
                &[&order.order_id, "interarrival"],
            ) as f64
                / simulate::demand_factor(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_err(|error| error.to_string())?
                        .as_secs_f64(),
                );
            let pace = if pace.is_finite() && pace >= 1.0 {
                pace
            } else {
                1.0
            };
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs_f64(delay / pace)) => {}
                signal = tokio::signal::ctrl_c() => {
                    signal.map_err(|error| error.to_string())?;
                    interrupted = true;
                    break;
                }
            }
        }
    }
    if interrupted {
        say(format!("\nstopped after placing {placed} orders"));
    } else {
        say(format!("placed {placed} orders"));
    }
    store.close().await;
    app.close().await;
    Ok(())
}
