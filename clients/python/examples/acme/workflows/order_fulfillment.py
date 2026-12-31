# clients/python/examples/acme/workflows/order_fulfillment.py
"""The order graph: one order is validated, reserved, paid, packed, and shipped.

    validate_order
      |- reserve_stock_1..n            (one node per line, in parallel)
      `- authorize_payment             (waits for every reservation)
             |- pick_pack
             |- generate_invoice
             `- child graph: shipping
                    `- capture_payment     (reads the authorization outcome)
                           `- send_order_email  (waits for the capture to end)

An order with three lines has three reservations, and the order id decides the
courier and the express flag.

Failures:

  * a line that cannot be reserved, a declined card, or an invoice that runs
    past its timeout skips the nodes that need that node to complete;
  * `send_order_email` waits for `capture_payment` to end in any state, so it
    runs and sends the apology. The end needs only the email, so the run goes on
    after a failure and completes with the receipt. The template of the receipt
    says how the order went.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd

from .. import simulate, tuning
from ..domain import EmailReceipt, Order, OrderLine
from ..tasks.inventory import ReserveStockInput, reserve_stock
from ..tasks.notify import OrderEmailInput, send_order_email
from ..tasks.orders import OrderInput, generate_invoice, pick_pack, validate_order
from ..tasks.payments import (
    CapturePaymentInput,
    PaymentInput,
    authorize_payment,
    capture_payment,
)
from . import WORKFLOW_DEADLINE
from .shipping import ShippingParams, shipping

_CHECK_ORDER: Final[Order] = Order(
    order_id='ACME-CHECK-0001',
    customer_id='CUS-CHECK',
    status='placed',
    total_cents=9_900,
    lines=[
        OrderLine(
            line_no=line_no,
            sku=f'ACME-SKU-{line_no:04d}',
            size_code=tuning.SIZE_CODES[0],
            quantity=1,
            unit_price_cents=3_300,
        )
        for line_no in range(1, tuning.MAX_LINES_PER_ORDER + 1)
    ],
    created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
)
"""An order with the most lines, for `perennial check`."""


@perennial.graph(
    'order_fulfillment',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_ORDER,),
)
def order_fulfillment(g: GraphBuilder, order: Order) -> GraphEnd[EmailReceipt]:
    """Fulfil one order. The output is the receipt of the email that tells the customer how it went."""
    order_id = order.order_id
    validate = g.task('validate_order', validate_order, OrderInput(order_id=order_id))
    reservations = [
        g.task(
            f'reserve_stock_{line.line_no}',
            reserve_stock,
            ReserveStockInput(
                order_id=order_id,
                line_no=line.line_no,
                sku=line.sku,
                quantity=line.quantity,
            ),
            waits_for=AllOf(validate),
        )
        for line in order.lines
    ]
    authorize = g.task(
        'authorize_payment',
        authorize_payment,
        PaymentInput(order_id=order_id, amount_cents=order.total_cents),
        waits_for=AllOf(*reservations) if reservations else AllOf(validate),
    )
    pick = g.task(
        'pick_pack',
        pick_pack,
        OrderInput(order_id=order_id),
        waits_for=AllOf(authorize),
    )
    invoice = g.task(
        'generate_invoice',
        generate_invoice,
        OrderInput(order_id=order_id),
        waits_for=AllOf(authorize),
    )
    shipment = g.child(
        'shipping',
        shipping,
        ShippingParams(
            order_id=order_id,
            courier=simulate.choice(tuning.COURIERS, order_id, 'courier'),
            express=simulate.draw(tuning.EXPRESS_RATE, order_id, 'express'),
        ),
        waits_for=AllOf(pick, invoice),
    )
    capture = g.task(
        'capture_payment',
        capture_payment,
        CapturePaymentInput(order_id=order_id, authorization=authorize.outcome()),
        waits_for=AllOf(authorize.ended(), shipment),
    )
    email = g.task(
        'send_order_email',
        send_order_email,
        OrderEmailInput(order_id=order_id, capture=capture.outcome()),
        waits_for=AllOf(capture.ended()),
    )
    return g.end(output=email, completes_when=AllOf(email))
