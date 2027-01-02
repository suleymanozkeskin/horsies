"""The blocking twins of the async app classes.

The classes are written by tools/gen_app_calls.py in perennial/_blocking_calls.py from the stubs of the blocking surface
and the same bodies as the async classes. This module gives them their public home.
"""

from __future__ import annotations

from perennial.core.caller_tx import StepConnection as StepConnection
from perennial._blocking_calls import (
    CallerTransaction as CallerTransaction,
    CallsAfterCommit as CallsAfterCommit,
    CallsNow as CallsNow,
    DbConnection as DbConnection,
    Feed as Feed,
    Perennial as Perennial,
    Limits as Limits,
    NoWaitApp as NoWaitApp,
    Ops as Ops,
    OutboxCallsAfterCommit as OutboxCallsAfterCommit,
    OutboxTransaction as OutboxTransaction,
    Queues as Queues,
    Tasks as Tasks,
    Schedules as Schedules,
)
from perennial._context_calls import (  # noqa: E402
    Attempt as Attempt,
    OutputWriter as OutputWriter,
    WorkflowContext as WorkflowContext,
)
