# clients/python/examples/acme/tuning.py
"""Every rate and duration the showcase uses, in one file.

Nothing outside this module hard-codes a probability, an interval, or a
sleep. Re-balancing the demo (faster orders, rarer declines, longer
picking) is an edit here and nowhere else.

Failure rates are the fraction of *domain identifiers* that draw a given
fault, not a per-execution coin flip: `simulate` hashes the id, so the same
order always draws the same faults.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

from .simulate import WorkEnvelope

# --- Catalog and orders -------------------------------------------------

CATALOG_SIZE: Final[int] = 60
"""Products the `seed` scenario loads."""

CATALOG_STOCK_PER_SKU: Final[int] = 500
"""Units stocked per product: deep enough that a 10-minute run never drains it."""

DISCONTINUED_SKU_COUNT: Final[int] = 4
"""Products seeded with zero stock; the shortfall draw routes orders to them."""

MIN_LINES_PER_ORDER: Final[int] = 1
MAX_LINES_PER_ORDER: Final[int] = 3
MIN_QTY_PER_LINE: Final[int] = 1
MAX_QTY_PER_LINE: Final[int] = 4

MIN_PRICE_CENTS: Final[int] = 1_290
MAX_PRICE_CENTS: Final[int] = 14_900

# --- Scenario pacing ----------------------------------------------------

STEADY_MIN_INTERARRIVAL_SECONDS: Final[int] = 4
STEADY_MAX_INTERARRIVAL_SECONDS: Final[int] = 8
"""Pace at the daily demand peak. Off-peak the draw is divided by the
demand factor below, so orders arrive further apart."""

STEADY_TIMEZONE: Final[str] = 'Europe/Berlin'
"""Shop-local clock for the demand curve: warehouses and couriers are EU."""

STEADY_HOURLY_DEMAND: Final[list[float]] = [
    0.25, 0.18, 0.14, 0.12, 0.12, 0.15,  # 00-05  night trough
    0.25, 0.40, 0.55, 0.65, 0.70, 0.75,  # 06-11  morning ramp
    0.85, 0.80, 0.70, 0.65, 0.70, 0.80,  # 12-17  lunch bump, afternoon dip
    0.90, 1.00, 1.00, 0.90, 0.65, 0.40,  # 18-23  evening peak, wind-down
]
"""Demand factor per shop-local hour, linearly interpolated between hours.
1.0 runs at the peak pace; 0.12 stretches inter-arrival ~8x. The curve is a
retail day: quiet nights, a lunch bump, and an evening peak, so the
load on the capped queues follows a day."""

STEADY_RIPPLE_PERIOD_MINUTES: Final[int] = 45
STEADY_RIPPLE_AMPLITUDE: Final[float] = 0.20
"""A +-20% wave on top of the hourly curve so a short visit still sees the
order rate move rather than a locally flat line."""

# --- Failure rates ------------------------------------------------------

PSP_UNAVAILABLE_RATE: Final[float] = 0.20
"""Orders whose first authorization attempts hit an unreachable payment provider."""

PSP_FAILING_ATTEMPTS: Final[int] = 2
"""How many authorization attempts a PSP outage survives before it clears:
the retry policy below must allow at least this many."""

CARD_DECLINE_RATE: Final[float] = 0.08
"""Orders the issuer declines. Permanent: each attempt declines."""

STOCK_SHORTFALL_RATE: Final[float] = 0.05
"""Orders that include a discontinued SKU, so the reservation genuinely fails."""

INVOICE_HANG_RATE: Final[float] = 0.03
"""Orders whose invoice render stalls past `INVOICE_TIMEOUT`."""

COURIER_FLAKE_RATE: Final[float] = 0.10
"""Orders whose first courier booking attempt hits a flaking carrier API."""

COURIER_FAILING_ATTEMPTS: Final[int] = 1

PROMOTION_BUNDLE_BUG_RATE: Final[float] = 0.04
"""Orders that reach the bundle-pricing division bug: a ZeroDivisionError
that the task does not catch, recorded as UNHANDLED_EXCEPTION."""

PROMOTION_SIZE_CODE_BUG_RATE: Final[float] = 0.04
"""Orders whose size code is missing. The task returns DATA_CORRUPTION."""

LOYALTY_ENGINE_BUG_RATE: Final[float] = 0.02
"""Customers that reach the loyalty tier bug. The task returns
LOYALTY_ENGINE_BUG."""

SUPPLIER_TIMEOUT_RATE: Final[float] = 0.25
"""Supplier feed pulls that time out. The retry policy starts them again."""

STOCKTAKE_CEILING_UNITS: Final[int] = 5_000
"""Nightly stocktake caps `on_hand` here: supplier restocks only ever add,
so without a ceiling the supplier-covered SKUs grow without bound."""

REPLENISH_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)

# --- Retry policies -----------------------------------------------------

PSP_RETRY_BASE_SECONDS: Final[int] = 5
PSP_MAX_RETRIES: Final[int] = 4

COURIER_RETRY_BASE_SECONDS: Final[int] = 3
COURIER_MAX_RETRIES: Final[int] = 3

SUPPLIER_RETRY_INTERVALS_SECONDS: Final[list[int]] = [10, 30, 60]

CRASH_RETRY_INTERVALS_SECONDS: Final[list[int]] = [3, 10]
"""Delays for a task that lost its process through no fault of its own
(`PROCESS_LOSS_CODES`). Each task that writes is safe to run again."""

# --- Work envelopes -----------------------------------------------------
# 2-6 s per node: long enough that a run is visible while it is RUNNING.

VALIDATE_ORDER_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_500)
RESERVE_STOCK_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)
RELEASE_STOCK_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=1_500, high_ms=3_000)
ALLOCATE_WAREHOUSE_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)
AUTHORIZE_PAYMENT_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_500, high_ms=5_000)
CAPTURE_PAYMENT_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)
REFUND_PAYMENT_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)
PICK_PACK_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=3_000, high_ms=6_000)
GENERATE_INVOICE_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=5_000)
BOOK_COURIER_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_500, high_ms=5_000)
PRINT_LABEL_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_500)
TRACKING_SEED_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_000)
SEND_ORDER_EMAIL_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_500)
APPLY_PROMOTIONS_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)
LOYALTY_POINTS_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_500)
SUPPLIER_FEED_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=3_000, high_ms=6_000)
UPDATE_STOCK_LEVELS_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)

INVOICE_TIMEOUT: Final[timedelta] = timedelta(seconds=8)
"""`timeout` of generate_invoice. A render that runs past it is stopped."""

INVOICE_HANG_MS: Final[int] = 20_000
"""How long a stuck render sleeps. Longer than the timeout and its grace."""

# --- Returns ------------------------------------------------------------

RETURN_SPAWN_EVERY: Final[int] = 6
"""Steady mode opens a return for one order in this many."""

RETURN_DAMAGE_RATE: Final[float] = 0.30
"""Returns whose inspection finds damage. The run of each one waits for a person."""

RECEIVE_RETURN_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_500)
INSPECT_ITEM_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_500, high_ms=5_000)
RESTOCK_OR_WRITEOFF_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)

HUMAN_DECISION_TIMEOUT: Final[timedelta] = timedelta(minutes=30)
"""How long `returns_review` and `fraud_review` wait for the decision of a
person. A demo value. A longer wait gives the person more time. It must stay
below the run deadline (`WORKFLOW_DEADLINE`, one hour) with room for the steps,
or the deadline ends the run before the wait does."""

# --- Restock (quorum) ---------------------------------------------------

RESTOCK_SPAWN_EVERY: Final[int] = 20
"""Steady mode starts a `restock` run every this many orders, so the quorum
join is exercised without a scenario of its own."""

RESTOCK_MIN_SUCCESSFUL_FEEDS: Final[int] = 2
"""Quorum of the stock update node: two of three suppliers is enough."""

RESTOCK_UNITS_PER_SUPPLIER: Final[int] = 40
RESTOCK_SKUS_PER_SUPPLIER: Final[int] = 5

# --- Flash sale ---------------------------------------------------------

FLASH_SALE_SKUS: Final[int] = 6
FLASH_SALE_DISCOUNT_PERCENT: Final[int] = 30

CDN_REJECT_RATE: Final[float] = 0.35
ORIGIN_REJECT_RATE: Final[float] = 0.35
"""Publish targets fail independently. One success is enough for a sale."""

SEARCH_PREWARM_FAIL_RATE: Final[float] = 0.50
"""The sale only waits for `prewarm_search` to end, so this rate never changes
the result of the sale."""

EXPIRING_PRICE_SENDS: Final[int] = 80
PRICE_GOOD_UNTIL_SECONDS: Final[int] = 45
"""`update_price` is sent with a deadline for its first attempt. Sends that
the queue does not start in time end with `DeadlinePassed`."""

PUBLISH_CDN_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_500, high_ms=4_500)
PUBLISH_ORIGIN_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_500, high_ms=4_500)
PREWARM_SEARCH_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=3_000, high_ms=5_000)
WARM_CACHE_EDGE_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_500)
UPDATE_PRICE_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_000)

# --- Catalog import -----------------------------------------------------

CATALOG_IMPORT_CHUNKS: Final[int] = 40
CATALOG_IMPORT_CHUNK_WORK: Final[WorkEnvelope] = WorkEnvelope(
    low_ms=7_000, high_ms=9_000,
)
"""The chunks share the capped `analytics` queue, so the run lasts long enough
to cancel it while chunks wait."""

CATALOG_IMPORT_ROWS_PER_CHUNK: Final[int] = 500

# --- Analytics ----------------------------------------------------------

SALES_ROLLUP_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=3_000, high_ms=5_000)
ABANDONED_CART_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_500, high_ms=4_000)
RECONCILE_PAYMENTS_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=3_000, high_ms=5_000)
FLAKY_EXPORT_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=4_000)

ABANDONED_CART_AGE_MINUTES: Final[int] = 15

CHAOS_EXPORT_CRASH_RATE: Final[float] = 0.50
"""`flaky_export` calls os._exit(1) in its child for this share of export ids.
The attempt ends ATTEMPT_CRASHED_ITS_CHILD_PROCESS and the retry policy starts
a new one. The draw hashes the export id, so each attempt crashes."""

CHAOS_EXPORT_SPACING_SECONDS: Final[int] = 30
CHAOS_EXPORT_RETRY_INTERVALS_SECONDS: Final[list[int]] = [30, 60]
"""The exports are spaced out so that each crash is easy to watch.

A child that kills itself costs only its own task, and the worker starts a new
child in that slot. The spacing and the longer retry backoff are for the viewer:
the worker does not need them."""

# --- Notifications ------------------------------------------------------

SEND_SHIPPING_SMS_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=2_000, high_ms=3_000)
MARKETING_BLAST_WORK: Final[WorkEnvelope] = WorkEnvelope(low_ms=4_000, high_ms=7_000)

MARKETING_BLAST_SEGMENTS: Final[int] = 40
"""Sends of one marketing burst onto the capped `notifications` queue."""

MARKETING_SEGMENT_SIZE: Final[int] = 2_500

# --- Scenario volumes ---------------------------------------------------

RUSH_ORDER_COUNT: Final[int] = 50
RUSH_WINDOW_SECONDS: Final[int] = 30

PROBLEM_CHILD_RETURNS: Final[int] = 10
PROBLEM_CHILD_DECLINES: Final[int] = 8

CHAOS_EXPORT_COUNT: Final[int] = 4

# --- Schedules ----------------------------------------------------------

SUPPLIER_FEED_INTERVAL_SECONDS: Final[int] = 90
ABANDONED_CART_MINUTE: Final[int] = 5
"""Hourly schedule: every hour at :05."""

SALES_ROLLUP_HOUR: Final[int] = 3
"""Daily schedule at 03:00."""

RECONCILE_HOUR_STEP: Final[int] = 4
RECONCILE_MINUTE: Final[int] = 15
"""Cron schedule: every 4 hours at :15."""

REGIONS: Final[list[str]] = ['eu-central', 'uk', 'turkiye', 'nordics']
"""Regions with their own rollup and cache-warm schedules."""

CACHE_WARM_INTERVAL_MINUTES: Final[int] = 5
SEARCH_PREWARM_INTERVAL_MINUTES: Final[int] = 10
RETENTION_AUDIT_DAYS: Final[int] = 30
PRICE_SYNC_MINUTE_STEP: Final[int] = 15

# --- Simulated fixtures -------------------------------------------------

COURIERS: Final[list[str]] = ['fleetline', 'northgate', 'palermo-express']
EXPRESS_RATE: Final[float] = 0.30
"""Orders shipped express: changes the input of the child graph."""

WAREHOUSES: Final[list[str]] = ['LEI-1', 'ROT-2', 'IST-3']
PICK_STATIONS: Final[list[str]] = ['A1', 'A2', 'B1', 'B2', 'C1']
SUPPLIERS: Final[list[str]] = ['atlas-textiles', 'brera-knitwear', 'coastline-denim']

PRODUCT_LINES: Final[list[str]] = [
    'Oversized Tee',
    'Cropped Hoodie',
    'Wide-Leg Jean',
    'Ribbed Knit',
    'Poplin Shirt',
    'Cargo Skirt',
    'Puffer Vest',
    'Slip Dress',
]
PRODUCT_COLOURS: Final[list[str]] = [
    'Bone',
    'Ink',
    'Sage',
    'Rust',
    'Cobalt',
    'Ecru',
]
PRODUCT_CATEGORIES: Final[list[str]] = ['tops', 'bottoms', 'outerwear', 'dresses']
SIZE_CODES: Final[list[str]] = ['XS', 'S', 'M', 'L', 'XL']

CORRUPT_SIZE_CODE: Final[str] = 'XXL'
"""Size code the promotions engine has no multiplier for. Orders drawn by
`PROMOTION_SIZE_CODE_BUG_RATE` genuinely carry it, so the KeyError is a
property of the data, not a scripted raise."""

PROMOTION_CODES: Final[list[str]] = ['SPRING10', 'BUNDLE3', 'LOYAL15', 'FREESHIP']

BUNDLE_MIN_QUANTITY: Final[int] = 2
"""Units on one line before it counts toward a bundle."""

BUNDLE_PRICE_FLOOR_CENTS: Final[int] = 1_000
"""Bundled lines below this price earn no share of the bundle pot. An order
whose every bundled line is under the floor divides the pot by zero: the
bundle-pricing bug. `MIN_PRICE_CENTS` sits above the floor, so only the
clearance-priced orders below reach it."""

BUNDLE_POT_DIVISOR: Final[int] = 10

CLEARANCE_PRICE_CENTS: Final[int] = 690
"""Markdown price written onto the lines of orders drawn by
`PROMOTION_BUNDLE_BUG_RATE`."""

LOYALTY_POINTS_PER_EURO: Final[int] = 2
LOYALTY_LIFETIME_MAX: Final[int] = 9_000
"""Lifetime points a normal customer draws: below the platinum threshold."""

LOYALTY_LIFETIME_BUG_MIN: Final[int] = 10_000
LOYALTY_LIFETIME_BUG_MAX: Final[int] = 40_000
"""Range drawn by customers who reach platinum, the one tier whose table row
is a bare label instead of a tier object."""
