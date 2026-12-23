# clients/python/examples/acme/tasks/shipping.py
"""Courier booking, label printing, and tracking: the child workflow's tasks.

The three run in order inside the `shipping` graph, and each reads the outcome
of the node before it. A share of orders reach a courier API that fails once;
the retry policy of `book_courier` starts it again.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

import horsies
from horsies import (
    Attempt,
    Completed,
    Err,
    Error,
    Execution,
    NodeNotEnded,
    NodeOutcome,
    NotCompleted,
    Ok,
    TaskResult,
)

from .. import simulate, store, tuning
from ..domain import (
    BookingError,
    CourierBooking,
    CourierUnavailable,
    DependencyNotCompleted,
    LabelError,
    ShipmentNotFound,
    ShippingLabel,
    TrackingSeed,
)
from ..queues import QUEUE_FULFILLMENT
from . import (
    CRASH_RETRY,
    ISOLATED_TASK_TIMEOUT,
    doubling_retry_on,
    store_failure,
)


@dataclass(frozen=True)
class BookCourierInput:
    order_id: str
    courier: str
    express: bool


@horsies.task(
    'book_courier',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=doubling_retry_on(
        tuning.COURIER_RETRY_BASE_SECONDS,
        tuning.COURIER_MAX_RETRIES,
        CourierUnavailable,
    ),
)
def book_courier(
    attempt: Attempt,
    input: BookCourierInput,
) -> TaskResult[CourierBooking, BookingError]:
    """Reserve a courier slot. The shipment row counts the attempts."""
    order_id, courier = input.order_id, input.courier
    match store.count_courier_attempt(order_id, courier, input.express):
        case Err(error):
            return store_failure(error)
        case Ok(shipment):
            if shipment.booking_reference is not None:
                return Ok(
                    CourierBooking(
                        order_id=order_id,
                        courier=courier,
                        express=input.express,
                        booking_reference=shipment.booking_reference,
                        attempt=shipment.attempt,
                        replayed=True,
                    ),
                )
            number = shipment.attempt

    simulate.perform(tuning.BOOK_COURIER_WORK, order_id, courier, 'book')

    flaking = simulate.draw(tuning.COURIER_FLAKE_RATE, order_id, 'courier')
    if flaking and number <= tuning.COURIER_FAILING_ATTEMPTS:
        return Err(
            CourierUnavailable(order_id=order_id, courier=courier, attempt=number),
        )

    booking_reference = f'{courier[:3].upper()}-{uuid.uuid4().hex[:10]}'
    match store.set_booking_reference(order_id, booking_reference):
        case Err(error):
            return store_failure(error)
        case Ok(stored):
            if not stored:
                return Err(ShipmentNotFound(order_id=order_id))
            return Ok(
                CourierBooking(
                    order_id=order_id,
                    courier=courier,
                    express=input.express,
                    booking_reference=booking_reference,
                    attempt=number,
                    replayed=False,
                ),
            )


@dataclass(frozen=True)
class PrintLabelInput:
    order_id: str
    booking: NodeOutcome[CourierBooking, BookingError]


@horsies.task(
    'print_label',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def print_label(
    attempt: Attempt,
    input: PrintLabelInput,
) -> TaskResult[ShippingLabel, LabelError]:
    """Print the courier label of a booked shipment."""
    match input.booking:
        case Completed(booking):
            booked = booking
        case NotCompleted() | NodeNotEnded():
            return Err(DependencyNotCompleted(node='book_courier'))
        case Error() as declared:
            return Err(declared)

    simulate.perform(tuning.PRINT_LABEL_WORK, input.order_id, 'label')

    label_url = f'https://labels.acme.invalid/{booked.booking_reference}.pdf'
    match store.set_label_url(input.order_id, label_url):
        case Err(error):
            return store_failure(error)
        case Ok(stored):
            if not stored:
                return Err(ShipmentNotFound(order_id=input.order_id))
            return Ok(
                ShippingLabel(
                    order_id=input.order_id,
                    label_url=label_url,
                    label_format='A6' if booked.express else 'A5',
                ),
            )


@dataclass(frozen=True)
class TrackingSeedInput:
    order_id: str
    label: NodeOutcome[ShippingLabel, LabelError]


@horsies.task(
    'tracking_seed',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def tracking_seed(
    attempt: Attempt,
    input: TrackingSeedInput,
) -> TaskResult[TrackingSeed, LabelError]:
    """Give the customer a tracking code: the output of the child workflow."""
    match input.label:
        case Completed(_):
            pass
        case NotCompleted() | NodeNotEnded():
            return Err(DependencyNotCompleted(node='print_label'))
        case Error() as declared:
            return Err(declared)

    order_id = input.order_id
    simulate.perform(tuning.TRACKING_SEED_WORK, order_id, 'tracking')

    match store.get_shipment(order_id):
        case Err(error):
            return store_failure(error)
        case Ok(shipment):
            if shipment is None:
                return Err(ShipmentNotFound(order_id=order_id))
            booked = shipment

    tracking_code = f'ACME{simulate.integer(10_000_000, 99_999_999, order_id, "track")}'
    match store.set_tracking_code(order_id, tracking_code):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            pass

    match store.set_order_status(order_id, 'shipped'):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            return Ok(
                TrackingSeed(
                    order_id=order_id,
                    courier=booked.courier,
                    tracking_code=tracking_code,
                    tracking_url=(
                        f'https://track.{booked.courier}.invalid/{tracking_code}'
                    ),
                ),
            )
