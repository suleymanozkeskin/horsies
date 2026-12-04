# clients/python/examples/acme/workflows/daily_report.py
"""The same DAG idea in the other style: `.node()()` with `from_node`.

Every other workflow here spells its nodes as `TaskNode(...)`. This one uses
`.node()()`, because the two styles are worth seeing side by side:

  * `.node(...)` takes the *workflow* options and returns a factory; calling
    the factory takes the *task* kwargs, type-checked against the task
    signature. Two calls, two different kinds of argument.
  * `from_node(upstream)` used as a kwarg value does two things at once — it
    registers the upstream node in `args_from` under that kwarg, and adds it to
    `waits_for` if it is not already there. It is the ergonomic form of what
    the other workflows spell out as `args_from={'rollup': rollup}`.

The `.node()()` form is the better fit when node kwargs depend on runtime
values, which is the case here: the report's window and the sweep's age
threshold are parameters of the report being built.

`abandoned_cart_sweep` is the same task the HourlySchedule runs. Its `rollup`
parameter defaults to `None`, so it works standalone; inside this workflow
`from_node` injects the rollup's `TaskOutcome` and the sweep reports against it.
"""

from __future__ import annotations

from horsies import OnError, GraphWorkflowSpec, from_node

from .. import tuning
from ..app import app
from ..domain import AbandonedCartSweep
from ..tasks.analytics import abandoned_cart_sweep, sales_rollup
from ..tasks.notify import winback_blast

@app.graph_workflow_builder('daily_report')
def build_daily_report(
    *,
    window: str,
    older_than_minutes: int,
) -> GraphWorkflowSpec[AbandonedCartSweep]:
    """Roll up the day, sweep abandoned carts against it, then mail the segment."""
    rollup = sales_rollup.node()(window=window)
    sweep = abandoned_cart_sweep.node(waits_for=[rollup])(
        older_than_minutes=older_than_minutes,
    )
    blast = winback_blast.node()(
        segment=f'winback-{window}',
        sweep=from_node(sweep),
    )

    return app.graph_workflow(
        nodes=[rollup, sweep, blast],
        on_error=OnError.FAIL,
        output=sweep,
    )


build_daily_report.add_check_case(
    window='CHECK',
    older_than_minutes=tuning.ABANDONED_CART_AGE_MINUTES,
)
