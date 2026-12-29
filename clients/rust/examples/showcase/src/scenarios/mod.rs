//! Seed and order scenarios of the Acme showcase.

use chrono::Utc;
use perennial::{
    Client, DurableFunction, Graph, PerennialError, RunRef, SendOutcome, StartCall, StartOutcome,
    Task, TaskCall, TaskRunRef, Value, WaitAnswer,
};

use crate::app::build_app_for_url;
use crate::domain::{CatalogEntry, Order, OrderLine, Product, StockLevel};
use crate::settings::{resolve_database_settings, DatabaseSettings};
use crate::store::{ensure_database, Store};
use crate::workflows::order_fulfillment::OrderFulfillment;
use crate::workflows::returns_review::{ReturnsParams, ReturnsReview};
use crate::{simulate, tuning};

pub mod bulk_import;
pub mod chaos;
pub mod decide_returns;
pub mod flash_sale;
pub mod maintenance;
pub mod problem_child;
pub mod rush;
pub mod seed;
pub mod steady;

/// The address of the web UI that the printed links name. Set `ACME_WEB_URL`
/// for another one.
pub const WEB_BASE_URL: &str = "http://127.0.0.1:8600";

pub type ScenarioResult<T> = Result<T, String>;

pub fn web_base_url() -> String {
    std::env::var("ACME_WEB_URL").unwrap_or_else(|_unset| WEB_BASE_URL.to_owned())
}

/// The page of one run in the web UI.
pub fn run_url(run_id: &str) -> String {
    format!("{}/runs/{run_id}", web_base_url())
}

pub fn say(text: impl AsRef<str>) {
    println!("{}", text.as_ref());
}

pub fn heading(text: impl AsRef<str>) {
    println!("\n== {} ==", text.as_ref());
}

pub fn bullet(text: impl AsRef<str>) {
    println!("  - {}", text.as_ref());
}

pub fn product(index: usize) -> Product {
    let sku = format!("ACME-SKU-{index:04}");
    Product {
        name: format!(
            "{} {}",
            simulate::choice(tuning::PRODUCT_COLOURS, &[&sku, "colour"]),
            simulate::choice(tuning::PRODUCT_LINES, &[&sku, "line"])
        ),
        category: simulate::choice(tuning::PRODUCT_CATEGORIES, &[&sku, "category"]).to_owned(),
        price_cents: simulate::integer(
            tuning::MIN_PRICE_CENTS as i64,
            tuning::MAX_PRICE_CENTS as i64,
            &[&sku, "price"],
        ) as i32,
        sku,
    }
}

pub fn catalog_seed() -> (Vec<Product>, Vec<StockLevel>) {
    let products = (1..=tuning::CATALOG_SIZE).map(product).collect::<Vec<_>>();
    let first_discontinued = tuning::CATALOG_SIZE - tuning::DISCONTINUED_SKU_COUNT;
    let stock = products
        .iter()
        .enumerate()
        .map(|(position, product)| StockLevel {
            sku: product.sku.clone(),
            on_hand: if position >= first_discontinued {
                0
            } else {
                tuning::CATALOG_STOCK_PER_SKU
            },
            reserved: 0,
        })
        .collect();
    (products, stock)
}

pub async fn prepare_database() -> ScenarioResult<(DatabaseSettings, Store)> {
    let settings = resolve_database_settings().map_err(|error| error.to_string())?;
    ensure_database(&settings)
        .await
        .map_err(|error| error.to_string())?;
    let store = Store::connect(&settings)
        .await
        .map_err(|error| error.to_string())?;
    store
        .ensure_schema()
        .await
        .map_err(|error| error.to_string())?;
    Ok((settings, store))
}

pub fn register_runtime(url: &str) -> ScenarioResult<Client> {
    build_app_for_url(url)
        .map(|showcase| showcase.app)
        .map_err(|error| error.to_string())
}

pub async fn load_catalog(store: &Store) -> ScenarioResult<Vec<CatalogEntry>> {
    store
        .list_catalog()
        .await
        .map_err(|error| error.to_string())
}

pub async fn load_seed_catalog(store: &Store) -> ScenarioResult<usize> {
    let (products, stock) = catalog_seed();
    store
        .load_catalog(&products, &stock)
        .await
        .map_err(|error| error.to_string())
}

pub fn build_order(order_id: &str, catalog: &[CatalogEntry]) -> ScenarioResult<Order> {
    let in_stock = catalog
        .iter()
        .filter(|entry| entry.stock.available() > 0)
        .collect::<Vec<_>>();
    let Some(first) = in_stock.first() else {
        return Err("catalog has no sellable stock".to_owned());
    };
    let entry = simulate::choice(&in_stock, &[order_id, "sku"]);
    let _ = first;
    let quantity = simulate::integer(
        tuning::MIN_QTY_PER_LINE as i64,
        tuning::MAX_QTY_PER_LINE as i64,
        &[order_id, "qty"],
    ) as i32;
    let size_code = simulate::choice(tuning::SIZE_CODES, &[order_id, "size"]).to_owned();
    let lines = vec![OrderLine {
        line_no: 1,
        sku: entry.product.sku.clone(),
        size_code,
        quantity,
        unit_price_cents: entry.product.price_cents,
    }];
    let total_cents = lines.iter().map(OrderLine::line_total_cents).sum();
    Ok(Order {
        order_id: order_id.to_owned(),
        customer_id: format!(
            "CUS-{:04}",
            simulate::integer(1, 400, &[order_id, "customer"])
        ),
        status: "placed".to_owned(),
        total_cents,
        lines,
        created_at: Utc::now(),
    })
}

pub async fn next_order(store: &Store, catalog: &[CatalogEntry]) -> ScenarioResult<Order> {
    let number = store
        .next_order_number()
        .await
        .map_err(|error| error.to_string())?;
    let order = build_order(&format!("ACME-{number:05}"), catalog)?;
    store
        .insert_order(&order)
        .await
        .map_err(|error| error.to_string())?;
    Ok(order)
}

pub async fn store_order(
    store: &Store,
    order_id: &str,
    catalog: &[CatalogEntry],
) -> ScenarioResult<Order> {
    let order = build_order(order_id, catalog)?;
    store
        .insert_order(&order)
        .await
        .map_err(|error| error.to_string())?;
    Ok(order)
}

pub async fn reserve_order_id(
    store: &Store,
    predicate: impl Fn(&str) -> bool,
) -> ScenarioResult<Option<String>> {
    for index in 0..100_000_u64 {
        let candidate = format!("S4-{index:05}");
        if !predicate(&candidate) {
            continue;
        }
        let existing = store
            .get_order(&candidate)
            .await
            .map_err(|error| error.to_string())?;
        if existing.is_none() {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

pub async fn send_task<In: Value, T: Value, E: PerennialError>(
    app: &Client,
    call: TaskCall<In, T, E>,
) -> ScenarioResult<TaskRunRef<In, T, E>> {
    match app.send(call).await {
        SendOutcome::Sent(sent) => Ok(sent.run),
        SendOutcome::NotSent(reason) => Err(format!("not sent: {reason:?}")),
        SendOutcome::MaybeSent(maybe) => Err(format!("maybe sent: {maybe:?}")),
    }
}

pub async fn start_workflow<S: StartCall>(app: &Client, call: S) -> ScenarioResult<String> {
    match app.start(call).await {
        StartOutcome::Started(started) => Ok(started.run.id().to_string()),
        StartOutcome::NotStarted(reason) => Err(format!("not started: {reason:?}")),
        StartOutcome::MaybeStarted(maybe) => Err(format!("maybe started: {maybe:?}")),
    }
}

pub async fn start_order(app: &Client, order: Order) -> ScenarioResult<String> {
    start_workflow(app, OrderFulfillment::call(order)).await
}

/// A return and the run that settles it.
pub struct StartedReturn {
    pub return_id: String,
    pub run_id: String,
}

/// Takes a return id and starts a `returns_review` run for one order line.
pub async fn start_return(
    app: &Client,
    store: &Store,
    order_id: String,
    sku: String,
    quantity: i32,
) -> ScenarioResult<StartedReturn> {
    let number = store
        .next_return_number()
        .await
        .map_err(|error| error.to_string())?;
    let return_id = format!("RET-{number:05}");
    let run_id = start_workflow(
        app,
        ReturnsReview::call(ReturnsParams {
            return_id: return_id.clone(),
            order_id,
            sku,
            quantity,
        }),
    )
    .await?;
    Ok(StartedReturn { return_id, run_id })
}

/// Whether the inspection of this return finds damage. The draw is a stable
/// hash of the return id, so it is known before the run.
pub fn is_damaged(return_id: &str) -> bool {
    simulate::draw(tuning::RETURN_DAMAGE_RATE, &[return_id, "damage"])
}

pub async fn send_standalone(app: &Client, order: &Order) -> ScenarioResult<()> {
    use crate::tasks::promotions::{
        ApplyPromotions, ApplyPromotionsInput, ComputeLoyaltyPoints, ComputeLoyaltyPointsInput,
    };
    let _promotions = send_task(
        app,
        ApplyPromotions::call(ApplyPromotionsInput {
            order_id: order.order_id.clone(),
        }),
    )
    .await?;
    let _loyalty = send_task(
        app,
        ComputeLoyaltyPoints::call(ComputeLoyaltyPointsInput {
            customer_id: order.customer_id.clone(),
            order_id: order.order_id.clone(),
        }),
    )
    .await?;
    Ok(())
}

pub async fn demo_order(app: &Client) -> ScenarioResult<()> {
    let settings = resolve_database_settings().map_err(|error| error.to_string())?;
    let store = Store::connect(&settings)
        .await
        .map_err(|error| error.to_string())?;
    store
        .ensure_schema()
        .await
        .map_err(|error| error.to_string())?;
    let catalog = store
        .list_catalog()
        .await
        .map_err(|error| error.to_string())?;
    if catalog.is_empty() {
        return Err("the catalog is empty; run acme seed first".to_owned());
    }
    let number = store
        .next_order_number()
        .await
        .map_err(|error| error.to_string())?;
    let order = build_order(&format!("ACME-{number:05}"), &catalog)?;
    store
        .insert_order(&order)
        .await
        .map_err(|error| error.to_string())?;
    store.close().await;
    say(format!(
        "order {} of {} cents",
        order.order_id, order.total_cents
    ));
    let order_id = order.order_id.clone();
    let run = match app.start(OrderFulfillment::call(order)).await {
        StartOutcome::Started(started) => started.run,
        StartOutcome::NotStarted(reason) => {
            return Err(format!("not started: {reason:?}"));
        }
        StartOutcome::MaybeStarted(maybe) => {
            return Err(format!("maybe started: {maybe:?}"));
        }
    };
    match app.wait(&run, std::time::Duration::from_secs(60)).await {
        Ok(WaitAnswer::Completed(receipt)) => {
            say(format!(
                "order {order_id}: the customer got the email {}",
                receipt.template
            ));
            Ok(())
        }
        Ok(WaitAnswer::StillOpen(_)) => {
            Err(format!("order {order_id}: the workflow is still open"))
        }
        Err(error) => Err(format!(
            "order {order_id}: no result of the workflow: {error}"
        )),
    }
}
