"""Type pin: ``app.graph_workflow`` and ``builder.build`` carry the output type.

pyright checks this file through ``pyrightconfig.clean.json``. pytest does
not collect it (no ``test_`` prefix), and nothing imports it. The output node
of ``app.graph_workflow`` sets the ``T`` of ``GraphWorkflowSpec[T]``, and
``builder.build`` returns the spec of the declared ``T``. The config makes an
unneeded ignore comment an error, so the last line, which passes a value that
is not an ``OnError``, must keep its ignore.
"""

from __future__ import annotations

from typing import assert_type

from horsies import (
    GraphWorkflowBuilder,
    GraphWorkflowSpec,
    Horsies,
    NoGraphOutput,
    OnError,
    TaskNode,
)
from horsies.core.task_decorator import TaskFunction


def define(app: Horsies, produce: TaskFunction[[], int]) -> None:
    node = TaskNode(function=produce)

    assert_type(
        app.graph_workflow(nodes=[node], output=node, on_error=OnError.FAIL),
        GraphWorkflowSpec[int],
    )
    assert_type(app.graph_workflow(nodes=[node]), GraphWorkflowSpec[NoGraphOutput])

    @app.graph_workflow_builder('typing_pin_typed')
    def typed() -> GraphWorkflowSpec[int]:
        step = TaskNode(function=produce)
        return app.graph_workflow(nodes=[step], output=step)

    assert_type(typed, GraphWorkflowBuilder[[], int])
    assert_type(typed.build(), GraphWorkflowSpec[int])

    app.graph_workflow(nodes=[node], on_error='fail')  # pyright: ignore[reportArgumentType]
