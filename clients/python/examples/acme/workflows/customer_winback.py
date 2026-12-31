# clients/python/examples/acme/workflows/customer_winback.py
"""Find the abandoned carts, then mail the people who left them.

    abandoned_cart_sweep -> winback_blast

The blast reads the outcome of the sweep, so the number of recipients is the
number of carts that the sweep found.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd

from .. import tuning
from ..domain import MarketingBlast
from ..tasks.analytics import CartSweepInput, abandoned_cart_sweep
from ..tasks.notify import WinbackBlastInput, winback_blast
from . import WORKFLOW_DEADLINE


@dataclass(frozen=True)
class WinbackParams:
    segment: str
    older_than_minutes: int


_CHECK_PARAMS: Final[WinbackParams] = WinbackParams(
    segment='winback-check', older_than_minutes=tuning.ABANDONED_CART_AGE_MINUTES,
)


@perennial.graph(
    'customer_winback',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def customer_winback(
    g: GraphBuilder,
    params: WinbackParams,
) -> GraphEnd[MarketingBlast]:
    """Run one win-back campaign."""
    sweep = g.task(
        'abandoned_cart_sweep',
        abandoned_cart_sweep,
        CartSweepInput(older_than_minutes=params.older_than_minutes),
    )
    blast = g.task(
        'winback_blast',
        winback_blast,
        WinbackBlastInput(segment=params.segment, sweep=sweep.outcome()),
        waits_for=AllOf(sweep),
    )
    return g.end(output=blast, completes_when=AllOf(blast))
