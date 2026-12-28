#!/usr/bin/env python3
"""Deterministic seeded generator for the shared realistic benchmark corpus.

Writes canonical compact UTF-8 JSON bytes (`separators=(',', ':')`,
`ensure_ascii=False`) for:
- `order_batch` (6-level nested e-commerce orders with decimals, tax lines,
  payment record union, enums, optionals, instants, dates, durations, maps,
  base64 bytes, big int64 IDs, Unicode & escaped strings)
- `document` (recursive `Section` tree, 4-10 levels deep)
- `event_batch` (mixed 4-variant record union)
- `flat_records` (plain-JSON floor: 4-field flat records)

Also writes `schemas.json` containing the canonical `perennial-core`
`TypePlanDesc` JSON for every dataset.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
from pathlib import Path

DEFAULT_SEED = 20261226

TARGET_SIZES: dict[str, int] = {
    '1kb': 1024,
    '100kb': 100 * 1024,
    '8mib': 8 * 1024 * 1024,
    '256mib': 256 * 1024 * 1024,
}


class SplitMix64:
    """Deterministic 64-bit PRNG identical across platforms."""

    __slots__ = ('_state',)

    def __init__(self, seed: int) -> None:
        self._state = seed & 0xFFFFFFFFFFFFFFFF

    def next_u64(self) -> int:
        self._state = (self._state + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
        z = self._state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
        return (z ^ (z >> 31)) & 0xFFFFFFFFFFFFFFFF

    def next_int(self, lo: int, hi: int) -> int:
        return lo + (self.next_u64() % (hi - lo + 1))

    def choice[T](self, items: tuple[T, ...]) -> T:
        return items[self.next_u64() % len(items)]

    def next_uuid_str(self) -> str:
        hi = self.next_u64()
        lo = self.next_u64()
        # Set version 4 and RFC 4122 variant bits for valid canonical UUIDs.
        hi = (hi & 0xFFFFFFFFFFFF0FFF) | 0x0000000000004000
        lo = (lo & 0x3FFFFFFFFFFFFFFF) | 0x8000000000000000
        hx = f'{hi:016x}{lo:016x}'
        return f'{hx[0:8]}-{hx[8:12]}-{hx[12:16]}-{hx[16:20]}-{hx[20:32]}'


_REGIONS = ('EU_CENTRAL', 'US_EAST', 'AP_NORTHEAST')
_STATUSES = ('PENDING', 'CONFIRMED', 'SHIPPED', 'DELIVERED', 'CANCELLED')
_PRIORITIES = (1, 2, 3)
_TIERS = ('STANDARD', 'PLUS', 'ENTERPRISE')
_COLORS = ('obsidian', 'ivory', 'cobalt', 'amber', 'sage')
_SIZES = ('XS', 'S', 'M', 'L', 'XL', None)
_BRANDS = ('visa', 'mastercard', 'amex')
_WALLETS = ('apple_pay', 'google_pay', 'paypal')
_COUNTRIES = ('DE', 'TR', 'JP', 'US', 'NL')
_CITIES = ('Berlin', 'İstanbul', '東京', 'Austin', 'Utrecht')
_NAMES = (
    'İbrahim Kaya',
    '山田 太郎',
    'Aylin Öztürk "VIP"',
    'Søren Lindqvist',
    'Elena García 🚀',
)
_TITLES = (
    'Precision Espresso Grinder',
    'Ergonomic Split Keyboard — "Pro" Edition',
    'Çelik Termos 750ml',
    '高耐久ケーブル 2m',
    'Merino Wool Crewneck',
)
_JURISDICTIONS = ('DE-VAT', 'TR-KDV', 'US-TX', 'JP-CT', 'NL-BTW')


def _fmt_iso_utc(rng: SplitMix64, idx: int) -> str:
    day = 1 + (idx % 28)
    hour = rng.next_int(0, 23)
    minute = rng.next_int(0, 59)
    sec = rng.next_int(0, 59)
    us = rng.next_int(0, 999_999) if (idx % 3 != 0) else 0
    if us:
        return f'2026-12-{day:02d}T{hour:02d}:{minute:02d}:{sec:02d}.{us:06d}+00:00'
    return f'2026-12-{day:02d}T{hour:02d}:{minute:02d}:{sec:02d}+00:00'


def _make_address(rng: SplitMix64, idx: int) -> dict[str, object]:
    c_idx = idx % len(_COUNTRIES)
    return {
        'line1': f'{10 + (idx % 990)} Main St',
        'line2': f'Suite {idx % 40}' if idx % 3 == 0 else None,
        'city': _CITIES[c_idx],
        'postal_code': f'{10000 + (idx * 37) % 89999}',
        'country': _COUNTRIES[c_idx],
    }


def _make_order(rng: SplitMix64, idx: int, *, compact: bool) -> dict[str, object]:
    big_id = (9_007_199_254_740_993 + idx) if (idx % 4 == 0) else (100_000 + idx)
    item_count = 1 if compact else rng.next_int(2, 4)
    items: list[dict[str, object]] = []
    for li in range(item_count):
        price_cents = rng.next_int(499, 149_999)
        unit_price = f'{price_cents // 100}.{price_cents % 100:02d}'
        tax_count = 1 if compact else rng.next_int(1, 2)
        tax_lines = [
            {
                'jurisdiction': _JURISDICTIONS[(idx + li + ti) % len(_JURISDICTIONS)],
                'rate': '0.19' if ti == 0 else '0.025',
                'amount': f'{(price_cents * 19 // 10000)}.{(price_cents * 19 // 100) % 100:02d}',
                'inclusive': (ti == 0),
            }
            for ti in range(tax_count)
        ]
        items.append(
            {
                'sku': f'SKU-{idx % 997:03d}-{li:02d}',
                'quantity': rng.next_int(1, 5),
                'unit_price': unit_price,
                'discount_rate': round(rng.next_int(0, 25) * 0.01, 2),
                'product': {
                    'product_id': f'prod_{idx % 5000}_{li}',
                    'title': _TITLES[(idx + li) % len(_TITLES)],
                    'variant': {
                        'color': rng.choice(_COLORS),
                        'size': rng.choice(_SIZES),
                        'weight_grams': rng.next_int(120, 4500),
                        'attributes': {
                            'material': 'steel' if li % 2 == 0 else 'cotton',
                            'origin': _COUNTRIES[(idx + li) % len(_COUNTRIES)],
                        },
                    },
                },
                'tax_lines': tax_lines,
            }
        )

    pay_kind = idx % 3
    if pay_kind == 0:
        payment: dict[str, object] = {
            'kind': 'card',
            'brand': rng.choice(_BRANDS),
            'last4': f'{(1000 + idx * 17) % 10000:04d}',
            'auth_code': f'AUTH-{idx:06d}',
        }
    elif pay_kind == 1:
        payment = {
            'kind': 'bank_transfer',
            'iban_suffix': f'DE{(10 + idx) % 90:02d}',
            'reference': f'SEPA-{idx:08d}',
            'settled': (idx % 2 == 0),
        }
    else:
        payment = {
            'kind': 'wallet',
            'provider': rng.choice(_WALLETS),
            'account_hint': f'acct_{idx % 1000}',
        }

    attachment: str | None = None
    if not compact and idx % 5 == 0:
        raw_att = bytes((idx + b) & 0xFF for b in range(48))
        attachment = base64.b64encode(raw_att).decode('ascii')

    metadata: dict[str, str] = {
        'source': 'checkout-web',
        'trace': f'tr-{idx:08x}',
    }
    if not compact and idx % 10 == 0:
        # Deliberate array-index key after a non-index key (tests JS INDEX_KEY_ORDER).
        metadata['1'] = f'slot-{idx}'

    return {
        'order_id': big_id,
        'external_ref': rng.next_uuid_str(),
        'status': _STATUSES[idx % len(_STATUSES)],
        'priority': _PRIORITIES[idx % len(_PRIORITIES)],
        'created_at': _fmt_iso_utc(rng, idx),
        'updated_at': _fmt_iso_utc(rng, idx + 1) if (idx % 2 == 0) else None,
        'delivery_date': f'2026-12-{1 + (idx % 28):02d}' if (idx % 3 != 0) else None,
        'sla_window': (rng.next_int(1, 72) * 3_600_000_000),
        'customer': {
            'customer_id': 9_007_199_254_741_000 + (idx % 500) if (idx % 7 == 0) else (50_000 + idx % 500),
            'email': f'user{idx % 5000}@example.test',
            'display_name': _NAMES[idx % len(_NAMES)],
            'tier': _TIERS[idx % len(_TIERS)],
            'billing_address': _make_address(rng, idx),
            'shipping_address': _make_address(rng, idx + 3) if (idx % 2 == 0) else None,
            'tags': ['vip', 'repeat'] if (idx % 2 == 0) else ['new'],
        },
        'line_items': items,
        'payment': payment,
        'attachment': attachment,
        'metadata': metadata,
        'notes': f'Leave at reception — order #{idx}' if (idx % 4 == 0) else None,
    }


def _dump(obj: object) -> bytes:
    return json.dumps(obj, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode('utf-8')


def generate_order_batch(target_bytes: int, seed: int) -> bytes:
    rng = SplitMix64(seed ^ 0x1111)
    compact = target_bytes <= 2048
    header = (
        f'{{"batch_id":"{rng.next_uuid_str()}","generated_at":"2026-12-26T00:00:00+00:00",'
        f'"region":"EU_CENTRAL","orders":['
    ).encode('utf-8')
    footer = b']}'
    chunks: list[bytes] = [header]
    total = len(header) + len(footer)
    idx = 0
    while True:
        piece = _dump(_make_order(rng, idx, compact=compact))
        comma = b',' if idx > 0 else b''
        if idx > 0 and total + len(comma) + len(piece) > target_bytes:
            break
        if comma:
            chunks.append(comma)
            total += 1
        chunks.append(piece)
        total += len(piece)
        idx += 1
        if total >= target_bytes:
            break
    chunks.append(footer)
    return b''.join(chunks)


def _make_section(rng: SplitMix64, node_num: int, depth: int, max_depth: int, branch: int) -> dict[str, object]:
    children: list[dict[str, object]] = []
    if depth < max_depth:
        for b in range(branch):
            children.append(_make_section(rng, node_num * 10 + b + 1, depth + 1, max_depth, branch))
    return {
        'id': rng.next_uuid_str(),
        'heading': f'Section {depth}.{node_num} — {_NAMES[node_num % len(_NAMES)]}',
        'body': f'Paragraph text for section {node_num} at depth {depth} with Unicode: café 日本語.',
        'updated_at': _fmt_iso_utc(rng, node_num) if (node_num % 2 == 0) else None,
        'labels': [f'd{depth}', 'spec'] if depth % 2 == 0 else [f'd{depth}'],
        'meta': {'author': f'u{node_num % 50}', 'lang': 'en'},
        'children': children,
    }


def generate_document(target_bytes: int, seed: int) -> bytes:
    rng = SplitMix64(seed ^ 0x2222)
    doc_id = rng.next_uuid_str()
    if target_bytes <= 2048:
        root = _make_section(rng, 1, 1, 3, 1)
        return _dump(
            {
                'doc_id': doc_id,
                'title': 'Architecture Spec — v1',
                'created_at': '2026-12-26T00:00:00+00:00',
                'root': root,
            }
        )
    # Build top-level recursive subtrees (depth 5, branch 2 => 31 sections/subtree ~6.5 KB)
    # until target size is reached, keeping memory bounded even at 256 MiB.
    header = (
        f'{{"doc_id":"{doc_id}","title":"Large Recursive Manual — 設計書",'
        f'"created_at":"2026-12-26T00:00:00+00:00","root":{{"id":"{rng.next_uuid_str()}",'
        f'"heading":"Root","body":"Top-level handbook","updated_at":null,'
        f'"labels":["root"],"meta":{{"version":"1"}},"children":['
    ).encode('utf-8')
    footer = b']}}'
    chunks: list[bytes] = [header]
    total = len(header) + len(footer)
    sub_depth = 4 if target_bytes <= 200_000 else 6
    idx = 0
    while True:
        subtree = _make_section(rng, idx + 1, 2, sub_depth, 2)
        piece = _dump(subtree)
        comma = b',' if idx > 0 else b''
        if idx > 0 and total + len(comma) + len(piece) > target_bytes:
            break
        if comma:
            chunks.append(comma)
            total += 1
        chunks.append(piece)
        total += len(piece)
        idx += 1
        if total >= target_bytes:
            break
    chunks.append(footer)
    return b''.join(chunks)


def _make_event(rng: SplitMix64, idx: int) -> dict[str, object]:
    ts = _fmt_iso_utc(rng, idx)
    k = idx % 4
    if k == 0:
        return {
            'kind': 'order_placed',
            'event_id': rng.next_uuid_str(),
            'at': ts,
            'order_id': 9_007_199_254_740_993 + idx if idx % 5 == 0 else idx + 1,
            'total': f'{rng.next_int(10, 9999)}.{rng.next_int(0, 99):02d}',
            'currency': 'EUR',
        }
    if k == 1:
        return {
            'kind': 'payment_settled',
            'event_id': rng.next_uuid_str(),
            'at': ts,
            'payment_ref': f'pay_{idx:08d}',
            'amount': f'{rng.next_int(10, 9999)}.{rng.next_int(0, 99):02d}',
            'fee': f'0.{rng.next_int(10, 99):02d}',
            'provider': rng.choice(_WALLETS),
        }
    if k == 2:
        return {
            'kind': 'shipment_updated',
            'event_id': rng.next_uuid_str(),
            'at': ts,
            'tracking': f'TRK-{idx:09d}',
            'carrier': 'DHL',
            'city': _CITIES[idx % len(_CITIES)],
            'delivered': (idx % 3 == 0),
        }
    return {
        'kind': 'refund_issued',
        'event_id': rng.next_uuid_str(),
        'at': ts,
        'order_id': idx + 1,
        'refund_amount': f'{rng.next_int(1, 500)}.00',
        'reason': 'customer_request' if idx % 2 == 0 else 'damaged_item',
        'metadata': {'agent': f'ops-{idx % 20}'},
    }


def generate_event_batch(target_bytes: int, seed: int) -> bytes:
    rng = SplitMix64(seed ^ 0x3333)
    header = f'{{"batch_seq":{9_007_199_254_740_995},"events":['.encode('utf-8')
    footer = b']}'
    chunks: list[bytes] = [header]
    total = len(header) + len(footer)
    idx = 0
    while True:
        piece = _dump(_make_event(rng, idx))
        comma = b',' if idx > 0 else b''
        if idx > 0 and total + len(comma) + len(piece) > target_bytes:
            break
        if comma:
            chunks.append(comma)
            total += 1
        chunks.append(piece)
        total += len(piece)
        idx += 1
        if total >= target_bytes:
            break
    chunks.append(footer)
    return b''.join(chunks)


def generate_flat_records(count: int) -> bytes:
    """Plain-JSON floor: 4-field flat records matching the original 800k benchmark."""
    parts = [b'[']
    for i in range(count):
        if i > 0:
            parts.append(b',')
        parts.append(
            f'{{"id":{i},"name":"rec-{i}","score":{i % 1000}.5,"active":{"true" if i % 2 == 0 else "false"}}}'.encode(
                'ascii'
            )
        )
    parts.append(b']')
    return b''.join(parts)


def build_core_schemas() -> dict[str, object]:
    """Canonical `perennial-core` `TypePlanDesc` JSON for all corpus datasets."""
    return {
        'order_batch': {
            'root': 0,
            'nodes': [
                # 0: OrderBatch
                {
                    'kind': 'record',
                    'name': 'OrderBatch',
                    'fields': [
                        {'name': 'batch_id', 'node': 1, 'required': True},
                        {'name': 'generated_at', 'node': 2, 'required': True},
                        {'name': 'region', 'node': 3, 'required': True},
                        {'name': 'orders', 'node': 4, 'required': True},
                    ],
                },
                {'kind': 'uuid'},  # 1
                {'kind': 'datetime'},  # 2
                {
                    'kind': 'enum',
                    'name': 'Region',
                    'values': [{'kind': 'str', 'value': r} for r in _REGIONS],
                },  # 3
                {'kind': 'array', 'item': 5},  # 4
                # 5: Order
                {
                    'kind': 'record',
                    'name': 'Order',
                    'fields': [
                        {'name': 'order_id', 'node': 6, 'required': True},
                        {'name': 'external_ref', 'node': 1, 'required': True},
                        {'name': 'status', 'node': 7, 'required': True},
                        {'name': 'priority', 'node': 8, 'required': True},
                        {'name': 'created_at', 'node': 2, 'required': True},
                        {'name': 'updated_at', 'node': 9, 'required': True},
                        {'name': 'delivery_date', 'node': 10, 'required': True},
                        {'name': 'sla_window', 'node': 11, 'required': True},
                        {'name': 'customer', 'node': 12, 'required': True},
                        {'name': 'line_items', 'node': 13, 'required': True},
                        {'name': 'payment', 'node': 14, 'required': True},
                        {'name': 'attachment', 'node': 15, 'required': True},
                        {'name': 'metadata', 'node': 16, 'required': True},
                        {'name': 'notes', 'node': 17, 'required': True},
                    ],
                },
                {'kind': 'int', 'range': 'i64'},  # 6
                {
                    'kind': 'enum',
                    'name': 'OrderStatus',
                    'values': [{'kind': 'str', 'value': s} for s in _STATUSES],
                },  # 7
                {
                    'kind': 'enum',
                    'name': 'Priority',
                    'values': [{'kind': 'int', 'value': str(p)} for p in _PRIORITIES],
                },  # 8
                {'kind': 'optional', 'inner': 2},  # 9: datetime | None
                {'kind': 'optional', 'inner': 18},  # 10: date | None
                {'kind': 'duration'},  # 11
                # 12: Customer
                {
                    'kind': 'record',
                    'name': 'Customer',
                    'fields': [
                        {'name': 'customer_id', 'node': 6, 'required': True},
                        {'name': 'email', 'node': 19, 'required': True},
                        {'name': 'display_name', 'node': 19, 'required': True},
                        {'name': 'tier', 'node': 20, 'required': True},
                        {'name': 'billing_address', 'node': 21, 'required': True},
                        {'name': 'shipping_address', 'node': 22, 'required': True},
                        {'name': 'tags', 'node': 23, 'required': True},
                    ],
                },
                {'kind': 'array', 'item': 24},  # 13: list[LineItem]
                # 14: Payment record union
                {
                    'kind': 'record_union',
                    'members': [
                        {
                            'node': 25,
                            'name': 'CardPayment',
                            'fields': ['kind', 'brand', 'last4', 'auth_code'],
                            'required': ['kind', 'brand', 'last4', 'auth_code'],
                            'literals': [{'name': 'kind', 'values': [{'kind': 'str', 'value': 'card'}]}],
                        },
                        {
                            'node': 26,
                            'name': 'BankTransferPayment',
                            'fields': ['kind', 'iban_suffix', 'reference', 'settled'],
                            'required': ['kind', 'iban_suffix', 'reference', 'settled'],
                            'literals': [{'name': 'kind', 'values': [{'kind': 'str', 'value': 'bank_transfer'}]}],
                        },
                        {
                            'node': 27,
                            'name': 'WalletPayment',
                            'fields': ['kind', 'provider', 'account_hint'],
                            'required': ['kind', 'provider', 'account_hint'],
                            'literals': [{'name': 'kind', 'values': [{'kind': 'str', 'value': 'wallet'}]}],
                        },
                    ],
                },
                {'kind': 'optional', 'inner': 28},  # 15: bytes | None
                {'kind': 'map', 'key': 19, 'value': 19, 'key_is_plain_str': True},  # 16: dict[str, str]
                {'kind': 'optional', 'inner': 19},  # 17: str | None
                {'kind': 'date'},  # 18
                {'kind': 'str'},  # 19
                {
                    'kind': 'enum',
                    'name': 'CustomerTier',
                    'values': [{'kind': 'str', 'value': t} for t in _TIERS],
                },  # 20
                # 21: Address
                {
                    'kind': 'record',
                    'name': 'Address',
                    'fields': [
                        {'name': 'line1', 'node': 19, 'required': True},
                        {'name': 'line2', 'node': 17, 'required': True},
                        {'name': 'city', 'node': 19, 'required': True},
                        {'name': 'postal_code', 'node': 19, 'required': True},
                        {'name': 'country', 'node': 19, 'required': True},
                    ],
                },
                {'kind': 'optional', 'inner': 21},  # 22: Address | None
                {'kind': 'array', 'item': 19},  # 23: list[str]
                # 24: LineItem
                {
                    'kind': 'record',
                    'name': 'LineItem',
                    'fields': [
                        {'name': 'sku', 'node': 19, 'required': True},
                        {'name': 'quantity', 'node': 29, 'required': True},
                        {'name': 'unit_price', 'node': 30, 'required': True},
                        {'name': 'discount_rate', 'node': 31, 'required': True},
                        {'name': 'product', 'node': 32, 'required': True},
                        {'name': 'tax_lines', 'node': 33, 'required': True},
                    ],
                },
                # 25: CardPayment
                {
                    'kind': 'record',
                    'name': 'CardPayment',
                    'fields': [
                        {'name': 'kind', 'node': 34, 'required': True, 'is_literal': True},
                        {'name': 'brand', 'node': 19, 'required': True},
                        {'name': 'last4', 'node': 19, 'required': True},
                        {'name': 'auth_code', 'node': 19, 'required': True},
                    ],
                },
                # 26: BankTransferPayment
                {
                    'kind': 'record',
                    'name': 'BankTransferPayment',
                    'fields': [
                        {'name': 'kind', 'node': 35, 'required': True, 'is_literal': True},
                        {'name': 'iban_suffix', 'node': 19, 'required': True},
                        {'name': 'reference', 'node': 19, 'required': True},
                        {'name': 'settled', 'node': 36, 'required': True},
                    ],
                },
                # 27: WalletPayment
                {
                    'kind': 'record',
                    'name': 'WalletPayment',
                    'fields': [
                        {'name': 'kind', 'node': 37, 'required': True, 'is_literal': True},
                        {'name': 'provider', 'node': 19, 'required': True},
                        {'name': 'account_hint', 'node': 19, 'required': True},
                    ],
                },
                {'kind': 'bytes'},  # 28
                {'kind': 'int', 'range': 'safe_i53'},  # 29
                {'kind': 'decimal'},  # 30
                {'kind': 'float'},  # 31
                # 32: Product
                {
                    'kind': 'record',
                    'name': 'Product',
                    'fields': [
                        {'name': 'product_id', 'node': 19, 'required': True},
                        {'name': 'title', 'node': 19, 'required': True},
                        {'name': 'variant', 'node': 38, 'required': True},
                    ],
                },
                {'kind': 'array', 'item': 39},  # 33: list[TaxLine]
                {'kind': 'literal', 'values': [{'kind': 'str', 'value': 'card'}]},  # 34
                {'kind': 'literal', 'values': [{'kind': 'str', 'value': 'bank_transfer'}]},  # 35
                {'kind': 'bool'},  # 36
                {'kind': 'literal', 'values': [{'kind': 'str', 'value': 'wallet'}]},  # 37
                # 38: ProductVariant
                {
                    'kind': 'record',
                    'name': 'ProductVariant',
                    'fields': [
                        {'name': 'color', 'node': 19, 'required': True},
                        {'name': 'size', 'node': 17, 'required': True},
                        {'name': 'weight_grams', 'node': 29, 'required': True},
                        {'name': 'attributes', 'node': 16, 'required': True},
                    ],
                },
                # 39: TaxLine
                {
                    'kind': 'record',
                    'name': 'TaxLine',
                    'fields': [
                        {'name': 'jurisdiction', 'node': 19, 'required': True},
                        {'name': 'rate', 'node': 30, 'required': True},
                        {'name': 'amount', 'node': 30, 'required': True},
                        {'name': 'inclusive', 'node': 36, 'required': True},
                    ],
                },
            ],
        },
        'document': {
            'root': 0,
            'nodes': [
                # 0: Document
                {
                    'kind': 'record',
                    'name': 'Document',
                    'fields': [
                        {'name': 'doc_id', 'node': 1, 'required': True},
                        {'name': 'title', 'node': 2, 'required': True},
                        {'name': 'created_at', 'node': 3, 'required': True},
                        {'name': 'root', 'node': 4, 'required': True},
                    ],
                },
                {'kind': 'uuid'},  # 1
                {'kind': 'str'},  # 2
                {'kind': 'datetime'},  # 3
                # 4: Section (recursive!)
                {
                    'kind': 'record',
                    'name': 'Section',
                    'fields': [
                        {'name': 'id', 'node': 1, 'required': True},
                        {'name': 'heading', 'node': 2, 'required': True},
                        {'name': 'body', 'node': 2, 'required': True},
                        {'name': 'updated_at', 'node': 5, 'required': True},
                        {'name': 'labels', 'node': 6, 'required': True},
                        {'name': 'meta', 'node': 7, 'required': True},
                        {'name': 'children', 'node': 8, 'required': True},
                    ],
                },
                {'kind': 'optional', 'inner': 3},  # 5
                {'kind': 'array', 'item': 2},  # 6
                {'kind': 'map', 'key': 2, 'value': 2, 'key_is_plain_str': True},  # 7
                {'kind': 'array', 'item': 4},  # 8: list[Section] (recursive reference!)
            ],
        },
        'event_batch': {
            'root': 0,
            'nodes': [
                # 0: EventBatch
                {
                    'kind': 'record',
                    'name': 'EventBatch',
                    'fields': [
                        {'name': 'batch_seq', 'node': 1, 'required': True},
                        {'name': 'events', 'node': 2, 'required': True},
                    ],
                },
                {'kind': 'int', 'range': 'i64'},  # 1
                {'kind': 'array', 'item': 3},  # 2
                # 3: Event union
                {
                    'kind': 'record_union',
                    'members': [
                        {
                            'node': 4,
                            'name': 'OrderPlacedEvent',
                            'fields': ['kind', 'event_id', 'at', 'order_id', 'total', 'currency'],
                            'required': ['kind', 'event_id', 'at', 'order_id', 'total', 'currency'],
                            'literals': [{'name': 'kind', 'values': [{'kind': 'str', 'value': 'order_placed'}]}],
                        },
                        {
                            'node': 5,
                            'name': 'PaymentSettledEvent',
                            'fields': ['kind', 'event_id', 'at', 'payment_ref', 'amount', 'fee', 'provider'],
                            'required': ['kind', 'event_id', 'at', 'payment_ref', 'amount', 'fee', 'provider'],
                            'literals': [{'name': 'kind', 'values': [{'kind': 'str', 'value': 'payment_settled'}]}],
                        },
                        {
                            'node': 6,
                            'name': 'ShipmentUpdatedEvent',
                            'fields': ['kind', 'event_id', 'at', 'tracking', 'carrier', 'city', 'delivered'],
                            'required': ['kind', 'event_id', 'at', 'tracking', 'carrier', 'city', 'delivered'],
                            'literals': [{'name': 'kind', 'values': [{'kind': 'str', 'value': 'shipment_updated'}]}],
                        },
                        {
                            'node': 7,
                            'name': 'RefundIssuedEvent',
                            'fields': ['kind', 'event_id', 'at', 'order_id', 'refund_amount', 'reason', 'metadata'],
                            'required': ['kind', 'event_id', 'at', 'order_id', 'refund_amount', 'reason', 'metadata'],
                            'literals': [{'name': 'kind', 'values': [{'kind': 'str', 'value': 'refund_issued'}]}],
                        },
                    ],
                },
                # 4: OrderPlacedEvent
                {
                    'kind': 'record',
                    'name': 'OrderPlacedEvent',
                    'fields': [
                        {'name': 'kind', 'node': 8, 'required': True, 'is_literal': True},
                        {'name': 'event_id', 'node': 12, 'required': True},
                        {'name': 'at', 'node': 13, 'required': True},
                        {'name': 'order_id', 'node': 1, 'required': True},
                        {'name': 'total', 'node': 14, 'required': True},
                        {'name': 'currency', 'node': 15, 'required': True},
                    ],
                },
                # 5: PaymentSettledEvent
                {
                    'kind': 'record',
                    'name': 'PaymentSettledEvent',
                    'fields': [
                        {'name': 'kind', 'node': 9, 'required': True, 'is_literal': True},
                        {'name': 'event_id', 'node': 12, 'required': True},
                        {'name': 'at', 'node': 13, 'required': True},
                        {'name': 'payment_ref', 'node': 15, 'required': True},
                        {'name': 'amount', 'node': 14, 'required': True},
                        {'name': 'fee', 'node': 14, 'required': True},
                        {'name': 'provider', 'node': 15, 'required': True},
                    ],
                },
                # 6: ShipmentUpdatedEvent
                {
                    'kind': 'record',
                    'name': 'ShipmentUpdatedEvent',
                    'fields': [
                        {'name': 'kind', 'node': 10, 'required': True, 'is_literal': True},
                        {'name': 'event_id', 'node': 12, 'required': True},
                        {'name': 'at', 'node': 13, 'required': True},
                        {'name': 'tracking', 'node': 15, 'required': True},
                        {'name': 'carrier', 'node': 15, 'required': True},
                        {'name': 'city', 'node': 15, 'required': True},
                        {'name': 'delivered', 'node': 16, 'required': True},
                    ],
                },
                # 7: RefundIssuedEvent
                {
                    'kind': 'record',
                    'name': 'RefundIssuedEvent',
                    'fields': [
                        {'name': 'kind', 'node': 11, 'required': True, 'is_literal': True},
                        {'name': 'event_id', 'node': 12, 'required': True},
                        {'name': 'at', 'node': 13, 'required': True},
                        {'name': 'order_id', 'node': 1, 'required': True},
                        {'name': 'refund_amount', 'node': 14, 'required': True},
                        {'name': 'reason', 'node': 15, 'required': True},
                        {'name': 'metadata', 'node': 17, 'required': True},
                    ],
                },
                {'kind': 'literal', 'values': [{'kind': 'str', 'value': 'order_placed'}]},  # 8
                {'kind': 'literal', 'values': [{'kind': 'str', 'value': 'payment_settled'}]},  # 9
                {'kind': 'literal', 'values': [{'kind': 'str', 'value': 'shipment_updated'}]},  # 10
                {'kind': 'literal', 'values': [{'kind': 'str', 'value': 'refund_issued'}]},  # 11
                {'kind': 'uuid'},  # 12
                {'kind': 'datetime'},  # 13
                {'kind': 'decimal'},  # 14
                {'kind': 'str'},  # 15
                {'kind': 'bool'},  # 16
                {'kind': 'map', 'key': 15, 'value': 15, 'key_is_plain_str': True},  # 17
            ],
        },
        'flat_records': {
            'root': 0,
            'nodes': [
                {'kind': 'array', 'item': 1},
                {
                    'kind': 'record',
                    'name': 'FlatRecord',
                    'fields': [
                        {'name': 'id', 'node': 2, 'required': True},
                        {'name': 'name', 'node': 3, 'required': True},
                        {'name': 'score', 'node': 4, 'required': True},
                        {'name': 'active', 'node': 5, 'required': True},
                    ],
                },
                {'kind': 'int', 'range': 'safe_i53'},
                {'kind': 'str'},
                {'kind': 'float'},
                {'kind': 'bool'},
            ],
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description='Generate shared realistic benchmark corpus.')
    parser.add_argument('--out', type=Path, required=True, help='Output directory for corpus JSON files')
    parser.add_argument('--seed', type=int, default=DEFAULT_SEED)
    parser.add_argument('--sizes', default='1kb,100kb,8mib', help='Comma-separated sizes (1kb,100kb,8mib,256mib)')
    parser.add_argument('--datasets', default='order_batch,document,event_batch', help='Comma-separated datasets')
    args = parser.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    schemas_path = args.out / 'schemas.json'
    schemas_path.write_text(json.dumps(build_core_schemas(), indent=2) + '\n', encoding='utf-8')

    sizes = [s.strip() for s in args.sizes.split(',') if s.strip()]
    datasets = [d.strip() for d in args.datasets.split(',') if d.strip()]

    for dataset in datasets:
        for size_name in sizes:
            target = TARGET_SIZES[size_name]
            if dataset == 'order_batch':
                data = generate_order_batch(target, args.seed)
            elif dataset == 'document':
                data = generate_document(target, args.seed)
            elif dataset == 'event_batch':
                data = generate_event_batch(target, args.seed)
            else:
                raise ValueError(f'unknown dataset {dataset!r}')
            out_file = args.out / f'{dataset}_{size_name}.json'
            out_file.write_bytes(data)
            digest = hashlib.sha256(data).hexdigest()[:16]
            print(f'{out_file.name:28s} {len(data):>12,d} bytes  sha256={digest}')


if __name__ == '__main__':
    main()
