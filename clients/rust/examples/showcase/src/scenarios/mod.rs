//! Seed and order scenarios of the Acme showcase.

use chrono::Utc;
use horsies::{Client, Graph, StartOutcome, WaitAnswer};

use crate::app::OrderFulfillment;
use crate::domain::{CatalogEntry, Order, OrderLine, Product, StockLevel};
use crate::settings::resolve_database_settings;
use crate::store::{ensure_database, Store};
use crate::{simulate, tuning};

pub const WEB_BASE_URL: &str = "http://127.0.0.1:8600";

pub type ScenarioResult<T> = Result<T, String>;

pub fn say(text: impl AsRef<str>) {
    println!("{}", text.as_ref());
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

pub async fn seed() -> ScenarioResult<()> {
    say("Acme Clothing - seed");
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
    let (products, stock) = catalog_seed();
    store
        .load_catalog(&products, &stock)
        .await
        .map_err(|error| error.to_string())?;
    say(format!(
        "database {}: loaded {} products",
        settings.database_name,
        products.len()
    ));
    store.close().await;
    Ok(())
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
    let run = match app
        .start(OrderFulfillment::call(order.order_id.clone()))
        .await
    {
        StartOutcome::Started(started) => started.run,
        StartOutcome::NotStarted(reason) => {
            return Err(format!("not started: {reason:?}"));
        }
        StartOutcome::MaybeStarted(maybe) => {
            return Err(format!("maybe started: {maybe:?}"));
        }
    };
    match app.wait(&run, std::time::Duration::from_secs(60)).await {
        Ok(WaitAnswer::Completed(report)) => say(report),
        Ok(WaitAnswer::StillOpen(_)) => say("the workflow is still open"),
        Err(error) => say(format!("the workflow failed: {error}")),
    }
    Ok(())
}
