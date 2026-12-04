# clients/python/examples/acme/workflows/customer_winback.py
"""Find the abandoned carts, then mail the people who left them.

    abandoned_cart_sweep -> marketing_blast

Two nodes, and the reason it exists as its own graph rather than a branch
of `daily_report` is the `args_from` edge: the blast's recipient count comes
from what the sweep actually found, not from a fixed segment size. The same
`marketing_blast` task runs unparameterised on its daily schedule, which is why
its `sweep` argument carries a default.
"""

from __future__ import annotations

from typing import Final

from horsies import (
    OnError,
    TaskNode,
    GraphWorkflowSpec,
)

from .. import tuning
from ..app import app
from ..domain import MarketingBlast
from ..tasks.analytics import abandoned_cart_sweep
from ..tasks.notify import winback_blast


_CHECK_SEGMENT: Final[str] = 'winback-check'


@app.graph_workflow_builder('customer_winback')
def build_customer_winback(
    *,
    segment: str,
    older_than_minutes: int,
) -> GraphWorkflowSpec[MarketingBlast]:
    """Sweep abandoned carts and mail the segment they imply."""
    sweep = TaskNode(
        function=abandoned_cart_sweep,
        kwargs={'older_than_minutes': older_than_minutes},
        node_id='abandoned_cart_sweep',
    )
    blast = TaskNode(
        function=winback_blast,
        kwargs={'segment': segment},
        waits_for=[sweep],
        args_from={'sweep': sweep},
        node_id='winback_blast',
    )
    return app.graph_workflow(
        nodes=[sweep, blast],
        on_error=OnError.FAIL,
        output=blast,
    )


build_customer_winback.add_check_case(
    segment=_CHECK_SEGMENT,
    older_than_minutes=tuning.ABANDONED_CART_AGE_MINUTES,
)
