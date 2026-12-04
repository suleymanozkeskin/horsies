"""Type pin: ``SuccessCase.required`` and ``SuccessPolicy.optional`` take any node.

pyright checks this file through ``pyrightconfig.clean.json``. pytest does
not collect it (no ``test_`` prefix), and nothing imports it. A
``GraphWorkflowNode`` goes into both fields with no cast and no ignore
comment. The config makes an unneeded ignore comment an error, so the last
line, which passes a value that is not a node, must keep its ignore.
"""

from __future__ import annotations

from horsies import (
    GraphWorkflowSpec,
    Horsies,
    SuccessCase,
    SuccessPolicy,
    TaskNode,
)
from horsies.core.task_decorator import TaskFunction


def define(app: Horsies, produce: TaskFunction[[], int]) -> None:
    @app.graph_workflow_builder('typing_pin_success_child')
    def child() -> GraphWorkflowSpec[int]:
        step = TaskNode(function=produce)
        return app.graph_workflow(nodes=[step], output=step)

    task_node = TaskNode(function=produce)
    sub_node = child.node()()

    SuccessCase(required=[sub_node])
    SuccessCase(required=[task_node, sub_node])
    SuccessPolicy(cases=[SuccessCase(required=[task_node])], optional=[sub_node])
    SuccessCase(required=['not a node'])  # pyright: ignore[reportArgumentType]
