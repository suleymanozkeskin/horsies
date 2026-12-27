# Shared Realistic Benchmark Corpus (`bench_corpus`)

One deterministic corpus of real-app typed values shared across Python,
TypeScript, and Rust so all three clients decode and encode the exact same
canonical stored UTF-8 JSON bytes.

## Domain Models

1. **`OrderBatch`** — 6-level deeply nested e-commerce batch:
   - `OrderBatch`: `batch_id: UUID`, `generated_at: Instant`, `region: Region` (str enum), `orders: list[Order]`
   - `Order` (level 2):
     - `order_id: int64` (includes big integers `> 2^53`, e.g. `9007199254740993 + i`)
     - `external_ref: UUID`
     - `status: OrderStatus` (`PENDING | CONFIRMED | SHIPPED | DELIVERED | CANCELLED`)
     - `priority: Priority` (int enum `1 | 2 | 3`)
     - `created_at: Instant`, `updated_at: Instant | None`, `delivery_date: PlainDate | None`
     - `sla_window: Duration` (integer microseconds)
     - `customer: Customer` (level 3: `customer_id: int64`, `email: str`, `display_name: str` with Unicode/escapes, `tier: CustomerTier`, `billing_address: Address` [level 4], `shipping_address: Address | None` [level 4], `tags: list[str]`)
     - `line_items: list[LineItem]` (level 3: `sku: str`, `quantity: int`, `unit_price: Decimal`, `discount_rate: float`, `product: Product` [level 4: `product_id: str`, `title: str`, `variant: ProductVariant` [level 5: `color: str`, `size: str | None`, `weight_grams: int`, `attributes: dict[str, str]` [level 6]]], `tax_lines: list[TaxLine]` [level 4: `jurisdiction: str`, `rate: Decimal`, `amount: Decimal`, `inclusive: bool`])
     - `payment: CardPayment | BankTransferPayment | WalletPayment` (closed record union discriminated by literal `kind` + distinct fields)
     - `attachment: bytes | None` (RFC 4648 base64 binary payload)
     - `metadata: dict[str, str]` (Unicode, escapes, and occasional array-index keys after string keys to exercise `INDEX_KEY_ORDER`)
     - `notes: str | None`
2. **`Document`** — recursive sections tree (4–10 levels deep):
   - `Document`: `doc_id: UUID`, `title: str`, `created_at: Instant`, `root: Section`
   - `Section`: `id: UUID`, `heading: str`, `body: str`, `updated_at: Instant | None`, `labels: list[str]`, `meta: dict[str, str]`, `children: list[Section]`
3. **`EventBatch`** — mixed record union batch:
   - `EventBatch`: `batch_seq: int64`, `events: list[OrderPlacedEvent | PaymentSettledEvent | ShipmentUpdatedEvent | RefundIssuedEvent]`
4. **`FlatRecords`** — plain-JSON floor (`list[FlatRecord]` with 4 scalar fields, 800,000 records ~39.4 MiB, plus 8 MiB and 256 MiB).

## Sizes and Seed

- Deterministic PRNG: SplitMix64, seed `20261226`.
- Sizes: `1kb`, `100kb`, `8mib`, `256mib` (generated on demand — never commit large fixture files to git).

```bash
python3 crossclient/bench_corpus/generate.py --out /path/to/output --sizes 1kb,100kb,8mib
python3 crossclient/bench_corpus/generate.py --out /path/to/output --sizes 256mib --datasets order_batch,document,event_batch
```

The generator also writes `schemas.json` containing the canonical core
`TypePlanDesc` JSON for each dataset so `CompiledTypePlan::from_json` and
TypeScript `NativeTypePlan.compile` validate the exact same schemas.
