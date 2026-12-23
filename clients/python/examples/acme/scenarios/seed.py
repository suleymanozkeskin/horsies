# clients/python/examples/acme/scenarios/seed.py
"""Create the demo database, the `acme_*` tables, and the catalog.

Run it once before the worker:

    uv run python -m examples.acme.scenarios seed

The catalog is the same each time: SKUs, names, prices, and stock. The last few
SKUs have zero stock. The shortfall draw sends orders to them, so an
`INSUFFICIENT_STOCK` failure comes from the database.
"""

from __future__ import annotations

from horsies import Err, Ok

from .. import simulate, store, tuning
from ..domain import Product, StockLevel
from ..settings import DATABASE
from . import WEB_BASE_URL, bullet, heading, say


def _product(index: int) -> Product:
    """One catalog item, derived from its SKU."""
    sku = f'ACME-SKU-{index:04d}'
    return Product(
        sku=sku,
        name=(
            f'{simulate.choice(tuning.PRODUCT_COLOURS, sku, "colour")} '
            f'{simulate.choice(tuning.PRODUCT_LINES, sku, "line")}'
        ),
        category=simulate.choice(tuning.PRODUCT_CATEGORIES, sku, 'category'),
        price_cents=simulate.integer(
            tuning.MIN_PRICE_CENTS, tuning.MAX_PRICE_CENTS, sku, 'price',
        ),
    )


def _catalog() -> tuple[list[Product], list[StockLevel]]:
    """The full catalog and its opening stock levels."""
    products = [_product(index) for index in range(1, tuning.CATALOG_SIZE + 1)]
    first_discontinued = tuning.CATALOG_SIZE - tuning.DISCONTINUED_SKU_COUNT
    stock = [
        StockLevel(
            sku=product.sku,
            on_hand=0 if position >= first_discontinued else tuning.CATALOG_STOCK_PER_SKU,
            reserved=0,
        )
        for position, product in enumerate(products)
    ]
    return products, stock


def run() -> int:
    """Prepare the database. Returns a process exit code."""
    heading('Acme Clothing: seed')
    say(f'database: {DATABASE.database_name}  (resolved from {DATABASE.source})')

    match store.ensure_database():
        case Err(error):
            say(f'cannot reach PostgreSQL: {error.operation}: {error.message}')
            return 1
        case Ok(created):
            say(
                f'created database {DATABASE.database_name}'
                if created
                else f'database {DATABASE.database_name} already exists'
            )

    match store.ensure_schema():
        case Err(error):
            say(f'cannot create the acme tables: {error.message}')
            return 1
        case Ok(_):
            say('acme_* tables ready')

    products, stock = _catalog()
    match store.load_catalog(products, stock):
        case Err(error):
            say(f'cannot load the catalog: {error.message}')
            return 1
        case Ok(loaded):
            say(
                f'loaded {loaded} products, '
                f'{tuning.DISCONTINUED_SKU_COUNT} of them discontinued '
                f'(zero stock), {tuning.CATALOG_STOCK_PER_SKU} units each'
            )

    heading('next, from clients/python')
    bullet('uv run horsies worker examples.acme.app:app')
    bullet('uv run --extra web uvicorn examples.acme.web:site --host 127.0.0.1 --port 8600')
    bullet('uv run python -m examples.acme.scenarios pause-disabled')
    bullet('uv run python -m examples.acme.scenarios steady')
    bullet(f'then open {WEB_BASE_URL}')
    return 0
