//! Promotion, loyalty and price tasks, including the three-code error story:
//!
//! - a bundle pricing bug panics, and the worker child records the panic as
//!   `UNHANDLED_EXCEPTION`;
//! - a corrupt size code maps to `DATA_CORRUPTION` in the task's own code;
//! - the loyalty engine panics inside a `catch_unwind` that the task owns,
//!   which returns `LOYALTY_ENGINE_BUG`.

use std::panic::{catch_unwind, AssertUnwindSafe};

use perennial::{Attempt, AttemptStop, Execution, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::domain::{
    AcmeCode, CacheWarm, LoyaltyPoints, OrderLine, PricePush, PriceUpdate, PromotionOutcome,
    SearchPrewarm,
};
use crate::{simulate, tuning};

use super::{
    crash_retry, runtime, task_store, ISOLATED_TASK_TIMEOUT, QUEUE_ANALYTICS, QUEUE_FULFILLMENT,
    SHARED_TASK_TIMEOUT,
};

/// The task error of a size code that no size has.
pub fn map_size_code_error(size_code: &str) -> AcmeCode {
    let _ = size_code;
    AcmeCode::DataCorruption
}

/// The price multiplier of a size code, in percent.
fn size_multiplier(size_code: &str) -> Result<i32, AcmeCode> {
    match size_code {
        "XS" => Ok(90),
        "S" => Ok(95),
        "M" => Ok(100),
        "L" => Ok(105),
        "XL" => Ok(110),
        other => Err(map_size_code_error(other)),
    }
}

/// Compute the bundle discount from order lines.
///
/// A bundled order whose lines are all below the price floor has no earning
/// units. The final division is the demo's pricing bug: it panics on a zero
/// divisor, and the worker child records the panic as `UNHANDLED_EXCEPTION`.
pub fn bundle_discount_cents(lines: &[OrderLine]) -> i32 {
    let bundled = lines
        .iter()
        .filter(|line| line.quantity >= tuning::BUNDLE_MIN_QUANTITY)
        .collect::<Vec<_>>();
    if bundled.is_empty() {
        return 0;
    }
    let pot_cents = bundled
        .iter()
        .map(|line| line.line_total_cents())
        .sum::<i32>()
        / tuning::BUNDLE_POT_DIVISOR;
    let earning_units = bundled
        .iter()
        .filter(|line| line.unit_price_cents >= tuning::BUNDLE_PRICE_FLOOR_CENTS)
        .map(|line| line.quantity)
        .sum::<i32>();
    pot_cents / earning_units
}

/// Price a clearance bundle for the orders that the bug rate draws: the
/// division of [`bundle_discount_cents`] panics for them.
fn bundle_pricing_bug(order_id: &str) {
    if simulate::draw(tuning::PROMOTION_BUNDLE_BUG_RATE, &[order_id, "bundle-bug"]) {
        let lines = [OrderLine {
            line_no: 1,
            sku: "clearance-bundle".to_owned(),
            size_code: "M".to_owned(),
            quantity: tuning::BUNDLE_MIN_QUANTITY,
            unit_price_cents: tuning::CLEARANCE_PRICE_CENTS,
        }];
        let _discount = bundle_discount_cents(&lines);
    }
}

/// The promotions of `order_id`.
///
/// Errors: `DATA_CORRUPTION` for the orders that the size-code bug rate
/// draws. Panics for the orders that the bundle bug rate draws.
pub fn promotion_outcome(order_id: &str) -> Result<PromotionOutcome, AcmeCode> {
    bundle_pricing_bug(order_id);
    if simulate::draw(
        tuning::PROMOTION_SIZE_CODE_BUG_RATE,
        &[order_id, "size-code"],
    ) {
        return Err(match size_multiplier(tuning::CORRUPT_SIZE_CODE) {
            Err(error) => error,
            Ok(_multiplier) => map_size_code_error(tuning::CORRUPT_SIZE_CODE),
        });
    }
    Ok(PromotionOutcome {
        order_id: order_id.to_owned(),
        discount_cents: 0,
        applied_codes: vec![tuning::PROMOTION_CODES[0].to_owned()],
    })
}

/// The loyalty points that `order_id` earns `customer_id`.
///
/// Errors: `LOYALTY_ENGINE_BUG` for the customers that the engine bug rate
/// draws: the engine panics, and this function catches the panic.
pub fn loyalty_points(customer_id: &str, order_id: &str) -> Result<LoyaltyPoints, AcmeCode> {
    let computation = catch_unwind(AssertUnwindSafe(|| {
        if simulate::draw(
            tuning::LOYALTY_ENGINE_BUG_RATE,
            &[customer_id, "lifetime-bug"],
        ) {
            panic!("loyalty tier row is a bare label");
        }
        let lifetime = simulate::integer(
            0,
            i64::from(tuning::LOYALTY_LIFETIME_MAX),
            &[customer_id, "lifetime"],
        );
        LoyaltyPoints {
            customer_id: customer_id.to_owned(),
            order_id: order_id.to_owned(),
            points: i32::try_from(lifetime).unwrap_or(i32::MAX) * tuning::LOYALTY_POINTS_PER_EURO,
            tier: "standard".to_owned(),
        }
    }));
    computation.map_err(|_panic| AcmeCode::LoyaltyEngineBug)
}

/// The list price of `sku` in the demo catalog's range.
fn list_price_cents(sku: &str) -> i32 {
    let price = simulate::integer(
        i64::from(tuning::MIN_PRICE_CENTS),
        i64::from(tuning::MAX_PRICE_CENTS),
        &[sku, "price"],
    );
    i32::try_from(price).unwrap_or(tuning::MAX_PRICE_CENTS)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApplyPromotionsInput {
    pub order_id: String,
}

/// Apply the promotions of an order. A refused promotion fails the order
/// and releases its reservations.
pub struct ApplyPromotions;

#[perennial::task]
impl Task for ApplyPromotions {
    const NAME: &'static str = "apply_promotions";
    type Input = ApplyPromotionsInput;
    type Output = PromotionOutcome;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: ApplyPromotionsInput,
    ) -> Result<PromotionOutcome, AttemptStop<AcmeCode>> {
        let refused = match promotion_outcome(&input.order_id) {
            Ok(outcome) => return Ok(outcome),
            Err(refused) => refused,
        };
        match task_store().await {
            Ok(store) => runtime::compensate_failed_order(&store, &input.order_id).await,
            Err(unavailable) => {
                eprintln!(
                    "order {} was not compensated: {unavailable:?}",
                    input.order_id
                );
            }
        }
        Err(refused.into())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeLoyaltyPointsInput {
    pub customer_id: String,
    pub order_id: String,
}

/// Compute the loyalty points of an order.
pub struct ComputeLoyaltyPoints;

#[perennial::task]
impl Task for ComputeLoyaltyPoints {
    const NAME: &'static str = "compute_loyalty_points";
    type Input = ComputeLoyaltyPointsInput;
    type Output = LoyaltyPoints;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: ComputeLoyaltyPointsInput,
    ) -> Result<LoyaltyPoints, AttemptStop<AcmeCode>> {
        Ok(loyalty_points(&input.customer_id, &input.order_id)?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishCdnInput {
    pub campaign_id: String,
    pub sku: String,
}

/// Push a campaign price to the CDN.
pub struct PublishCdn;

#[perennial::task]
impl Task for PublishCdn {
    const NAME: &'static str = "publish_cdn";
    type Input = PublishCdnInput;
    type Output = PricePush;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: PublishCdnInput,
    ) -> Result<PricePush, AttemptStop<AcmeCode>> {
        Ok(PricePush {
            price_cents: list_price_cents(&input.sku),
            sku: input.sku,
            target: format!("cdn:{}", input.campaign_id),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishOriginInput {
    pub campaign_id: String,
    pub sku: String,
}

/// Push a campaign price to the origin.
pub struct PublishOrigin;

#[perennial::task]
impl Task for PublishOrigin {
    const NAME: &'static str = "publish_origin";
    type Input = PublishOriginInput;
    type Output = PricePush;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: PublishOriginInput,
    ) -> Result<PricePush, AttemptStop<AcmeCode>> {
        Ok(PricePush {
            price_cents: list_price_cents(&input.sku),
            sku: input.sku,
            target: format!("origin:{}", input.campaign_id),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrewarmSearchInput {
    pub campaign_id: String,
}

/// Warm the search index of a campaign.
pub struct PrewarmSearch;

#[perennial::task]
impl Task for PrewarmSearch {
    const NAME: &'static str = "prewarm_search";
    type Input = PrewarmSearchInput;
    type Output = SearchPrewarm;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: PrewarmSearchInput,
    ) -> Result<SearchPrewarm, AttemptStop<AcmeCode>> {
        let documents = simulate::integer(100, 5_000, &[&input.campaign_id, "documents"]);
        Ok(SearchPrewarm {
            documents: i32::try_from(documents).unwrap_or(i32::MAX),
            index_name: format!("products-{}", input.campaign_id),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WarmCacheEdgeInput {
    pub campaign_id: String,
}

/// Warm the edge cache of a campaign.
pub struct WarmCacheEdge;

#[perennial::task]
impl Task for WarmCacheEdge {
    const NAME: &'static str = "warm_cache_edge";
    type Input = WarmCacheEdgeInput;
    type Output = CacheWarm;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: WarmCacheEdgeInput,
    ) -> Result<CacheWarm, AttemptStop<AcmeCode>> {
        let keys_warmed = simulate::integer(50, 2_000, &[&input.campaign_id, "keys"]);
        Ok(CacheWarm {
            target: input.campaign_id,
            keys_warmed: i32::try_from(keys_warmed).unwrap_or(i32::MAX),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdatePriceInput {
    pub sku: String,
    pub campaign_id: String,
}

/// Mark a SKU down by the flash-sale discount.
pub struct UpdatePrice;

#[perennial::task]
impl Task for UpdatePrice {
    const NAME: &'static str = "update_price";
    type Input = UpdatePriceInput;
    type Output = PriceUpdate;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_ANALYTICS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: UpdatePriceInput,
    ) -> Result<PriceUpdate, AttemptStop<AcmeCode>> {
        let was_cents = list_price_cents(&input.sku);
        let discount = match input.campaign_id.is_empty() {
            true => 0,
            false => tuning::FLASH_SALE_DISCOUNT_PERCENT,
        };
        Ok(PriceUpdate {
            sku: input.sku,
            was_cents,
            now_cents: was_cents * (100 - discount) / 100,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id_for(rate: f64, label: &str) -> String {
        (0..100_000)
            .map(|index| format!("s2-{index}"))
            .find(|id| simulate::draw(rate, &[id, label]))
            .expect("seeded population contains a draw")
    }

    #[test]
    fn size_mapping_is_data_corruption() {
        assert_eq!(map_size_code_error("XXL"), AcmeCode::DataCorruption);
    }

    #[test]
    fn promotion_size_draw_returns_data_corruption() {
        let order_id = (0..100_000)
            .map(|index| format!("s2-size-{index}"))
            .find(|id| {
                simulate::draw(tuning::PROMOTION_SIZE_CODE_BUG_RATE, &[id, "size-code"])
                    && !simulate::draw(tuning::PROMOTION_BUNDLE_BUG_RATE, &[id, "bundle-bug"])
            })
            .expect("seeded population contains a non-panicking size-code draw");
        let error = promotion_outcome(&order_id).expect_err("size-code draw");
        assert_eq!(error, AcmeCode::DataCorruption);
    }

    #[test]
    fn loyalty_panic_is_task_owned_loyalty_code() {
        let customer_id = id_for(tuning::LOYALTY_ENGINE_BUG_RATE, "lifetime-bug");
        let error = loyalty_points(&customer_id, "order").expect_err("bug draw");
        assert_eq!(error, AcmeCode::LoyaltyEngineBug);
    }

    #[test]
    fn bundle_bug_is_a_real_panic() {
        let id = id_for(tuning::PROMOTION_BUNDLE_BUG_RATE, "bundle-bug");
        let panic = std::panic::catch_unwind(|| bundle_pricing_bug(&id));
        assert!(panic.is_err());
    }

    #[test]
    fn bundle_discount_panics_only_when_no_units_earn_a_share() {
        let safe = [OrderLine {
            line_no: 1,
            sku: "sku".into(),
            size_code: "M".into(),
            quantity: 2,
            unit_price_cents: tuning::BUNDLE_PRICE_FLOOR_CENTS,
        }];
        assert_eq!(
            bundle_discount_cents(&safe),
            2 * tuning::BUNDLE_PRICE_FLOOR_CENTS / 10 / 2
        );
        let bug = [OrderLine {
            unit_price_cents: tuning::CLEARANCE_PRICE_CENTS,
            ..safe[0].clone()
        }];
        assert!(std::panic::catch_unwind(|| bundle_discount_cents(&bug)).is_err());
    }
}
