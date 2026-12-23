# clients/python/examples/acme/tasks/returns.py
"""The returns desk: receive, inspect, and then restock or write off.

`inspect_item` returns `DamagedItem` when it finds damage.
`restock_or_writeoff` waits for the inspection to end, not to complete, so it
also runs after a failed inspection and writes the item off.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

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
    DamagedItem,
    Inspection,
    InspectionError,
    RestockDecision,
    ReturnCase,
    ReturnNotFound,
    ReturnReceipt,
    StoreUnavailable,
)
from ..queues import QUEUE_FULFILLMENT
from . import CRASH_RETRY, ISOLATED_TASK_TIMEOUT, store_failure


@dataclass(frozen=True)
class ReceiveReturnInput:
    return_id: str
    order_id: str
    sku: str
    quantity: int


@horsies.task(
    'receive_return',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def receive_return(
    attempt: Attempt,
    input: ReceiveReturnInput,
) -> TaskResult[ReturnReceipt, StoreUnavailable]:
    """Book a returned item in. A second run finds its own row."""
    simulate.perform(tuning.RECEIVE_RETURN_WORK, input.return_id, 'receive')

    case_row = ReturnCase(
        return_id=input.return_id,
        order_id=input.order_id,
        sku=input.sku,
        quantity=input.quantity,
        status='received',
        condition=None,
        created_at=datetime.now(timezone.utc),
    )
    match store.open_return(case_row):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            return Ok(
                ReturnReceipt(
                    return_id=input.return_id,
                    order_id=input.order_id,
                    sku=input.sku,
                    quantity=input.quantity,
                ),
            )


@dataclass(frozen=True)
class InspectItemInput:
    return_id: str


@horsies.task(
    'inspect_item',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def inspect_item(
    attempt: Attempt,
    input: InspectItemInput,
) -> TaskResult[Inspection, InspectionError]:
    """Inspect the returned item.

    The condition is recorded in both cases. A damaged item is an error, and
    it is not retried: a second inspection finds the same damage.
    """
    return_id = input.return_id
    simulate.perform(tuning.INSPECT_ITEM_WORK, return_id, 'inspect')

    match store.get_return(return_id):
        case Err(error):
            return store_failure(error)
        case Ok(found):
            if found is None:
                return Err(ReturnNotFound(return_id=return_id))
            inspected = found

    damaged = simulate.draw(tuning.RETURN_DAMAGE_RATE, return_id, 'damage')
    match store.record_inspection(return_id, 'damaged' if damaged else 'resellable'):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            pass

    if damaged:
        return Err(
            DamagedItem(
                return_id=return_id,
                sku=inspected.sku,
                quantity=inspected.quantity,
            ),
        )
    return Ok(
        Inspection(
            return_id=return_id,
            sku=inspected.sku,
            condition='resellable',
            notes='no visible wear, tags intact',
        ),
    )


@dataclass(frozen=True)
class RestockOrWriteoffInput:
    return_id: str
    inspection: NodeOutcome[Inspection, InspectionError]


@horsies.task(
    'restock_or_writeoff',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def restock_or_writeoff(
    attempt: Attempt,
    input: RestockOrWriteoffInput,
) -> TaskResult[RestockDecision, ReturnNotFound | StoreUnavailable]:
    """Restock a resellable item, or write off any other one."""
    match store.get_return(input.return_id):
        case Err(error):
            return store_failure(error)
        case Ok(found):
            if found is None:
                return Err(ReturnNotFound(return_id=input.return_id))
            settling = found

    simulate.perform(tuning.RESTOCK_OR_WRITEOFF_WORK, input.return_id, 'settle')

    match input.inspection:
        case Completed(_):
            return _restock(settling)
        case Error() | NotCompleted() | NodeNotEnded():
            return _write_off(settling)


def _write_off(case_row: ReturnCase) -> TaskResult[RestockDecision, StoreUnavailable]:
    """Take a damaged item out of circulation."""
    match store.close_return(case_row.return_id, 'written_off'):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            return Ok(
                RestockDecision(
                    return_id=case_row.return_id,
                    sku=case_row.sku,
                    quantity=case_row.quantity,
                    outcome='written_off',
                    available_after=None,
                ),
            )


def _restock(case_row: ReturnCase) -> TaskResult[RestockDecision, StoreUnavailable]:
    """Put a resellable item back on the shelf."""
    match store.adjust_stock(case_row.sku, case_row.quantity):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            pass

    match store.close_return(case_row.return_id, 'restocked'):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            return Ok(
                RestockDecision(
                    return_id=case_row.return_id,
                    sku=case_row.sku,
                    quantity=case_row.quantity,
                    outcome='restocked',
                    available_after=None,
                ),
            )
