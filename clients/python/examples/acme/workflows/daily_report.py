# clients/python/examples/acme/workflows/daily_report.py
"""Roll up the day, sweep the abandoned carts, then mail the win-back segment.

    sales_rollup -> abandoned_cart_sweep -> winback_blast

The report window and the sweep age are the input of the run. The output is
the sweep.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd

from .. import tuning
from ..domain import AbandonedCartSweep
from ..tasks.analytics import (
    CartSweepInput,
    SalesRollupInput,
    abandoned_cart_sweep,
    sales_rollup,
)
from ..tasks.notify import WinbackBlastInput, winback_blast
from . import WORKFLOW_DEADLINE


@dataclass(frozen=True)
class DailyReportParams:
    window: str
    older_than_minutes: int


_CHECK_PARAMS: Final[DailyReportParams] = DailyReportParams(
    window='CHECK', older_than_minutes=tuning.ABANDONED_CART_AGE_MINUTES,
)


@perennial.graph(
    'daily_report',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def daily_report(
    g: GraphBuilder,
    params: DailyReportParams,
) -> GraphEnd[AbandonedCartSweep]:
    """Build the report of one window."""
    rollup = g.task(
        'sales_rollup', sales_rollup, SalesRollupInput(window=params.window),
    )
    sweep = g.task(
        'abandoned_cart_sweep',
        abandoned_cart_sweep,
        CartSweepInput(older_than_minutes=params.older_than_minutes),
        waits_for=AllOf(rollup),
    )
    blast = g.task(
        'winback_blast',
        winback_blast,
        WinbackBlastInput(segment=f'winback-{params.window}', sweep=sweep.outcome()),
        waits_for=AllOf(sweep),
    )
    return g.end(output=sweep, completes_when=AllOf(sweep, blast))
