# clients/python/examples/acme/workflows/returns_review.py
"""The returns workflow: a durable function that can wait for a person.

    receive_return -> inspect_item
        resellable  -> restock_or_writeoff (restock)
        damaged     -> wait for `ReturnDecision`
                         write off   -> restock_or_writeoff (write off)
                         keep open   -> ends with `ReturnKeptOpen`
                         no decision -> ends with `ReturnDecisionExpired`

Only damage stops the run. Each other failure of a step ends the run with that
failure. While the run waits it holds no worker seat.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

import horsies
from horsies import (
    Completed,
    Err,
    Execution,
    First,
    NotCompleted,
    Ok,
    Signal,
    SignalReceived,
    TimeReached,
    WorkflowContext,
    WorkflowResult,
)

from .. import tuning
from ..domain import (
    DamagedItem,
    RestockDecision,
    ReturnDecisionExpired,
    ReturnKeptOpen,
    ReturnNotFound,
    ReturnsReviewError,
    SettleAction,
    StoreUnavailable,
)
from ..tasks.returns import (
    InspectItemInput,
    ReceiveReturnInput,
    RestockOrWriteoffInput,
    inspect_item,
    receive_return,
    restock_or_writeoff,
)
from . import REVIEW_STAGE, WORKFLOW_DEADLINE, ReviewStage


@dataclass(frozen=True)
class ReturnsParams:
    return_id: str
    order_id: str
    sku: str
    quantity: int


class ReturnChoice(Enum):
    """What a person does with a damaged item."""

    WRITE_OFF = 'write_off'
    KEEP_OPEN = 'keep_open'


@horsies.signal('return_decision', buffer_limit=1)
@dataclass(frozen=True)
class ReturnDecision(Signal):
    """The decision about one damaged item. A run takes one."""

    choice: ReturnChoice


@horsies.durable_function(
    'returns_review',
    version=1,
    execution=Execution.SHARED,
    deadline=WORKFLOW_DEADLINE,
    signals=(ReturnDecision,),
    published=(REVIEW_STAGE,),
)
def returns_review(
    ctx: WorkflowContext,
    params: ReturnsParams,
) -> WorkflowResult[RestockDecision, ReturnsReviewError]:
    """Settle one return. The output says where the item went."""
    return_id = params.return_id
    received = ctx.run_step(
        receive_return,
        ReceiveReturnInput(
            return_id=return_id,
            order_id=params.order_id,
            sku=params.sku,
            quantity=params.quantity,
        ),
    )
    match received:
        case Completed():
            pass
        case NotCompleted() as failure:
            return failure
        case StoreUnavailable() as declared:
            return Err(declared)

    match ctx.run_step(inspect_item, InspectItemInput(return_id=return_id)):
        case Completed():
            action = SettleAction.RESTOCK
        case NotCompleted() as failure:
            return failure
        case ReturnNotFound() | StoreUnavailable() as declared:
            return Err(declared)
        case DamagedItem():
            ctx.publish(REVIEW_STAGE, ReviewStage.WAITING_FOR_PERSON)
            match ctx.wait_first(
                ReturnDecision.arrival(), until=tuning.HUMAN_DECISION_TIMEOUT,
            ):
                case First(SignalReceived(payload=ReturnDecision(choice=choice))):
                    ctx.publish(REVIEW_STAGE, ReviewStage.DECIDED)
                    match choice:
                        case ReturnChoice.WRITE_OFF:
                            action = SettleAction.WRITE_OFF
                        case ReturnChoice.KEEP_OPEN:
                            return Err(ReturnKeptOpen(return_id=return_id))
                case TimeReached():
                    return Err(ReturnDecisionExpired(return_id=return_id))

    settle = RestockOrWriteoffInput(return_id=return_id, action=action)
    match ctx.run_step(restock_or_writeoff, settle):
        case Completed(decision):
            return Ok(decision)
        case NotCompleted() as failure:
            return failure
        case ReturnNotFound() | StoreUnavailable() as declared:
            return Err(declared)
