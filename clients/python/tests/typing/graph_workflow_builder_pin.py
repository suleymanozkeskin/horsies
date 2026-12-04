"""Type pin: a graph workflow builder carries the parameters and the output
type of its function.

pyright checks this file through ``pyrightconfig.clean.json``. pytest does
not collect it. Each call of ``build``, ``node(...)(...)``, ``call`` and
``add_check_case`` is checked against the keyword-only parameters of the
builder function. A builder that a factory function registers keeps the same
types. If a parameter or the output type is lost (for example ``...`` or
``Any``), an ignore comment below is unneeded and the check fails; if a
correct call is refused, the check fails too.
"""

from __future__ import annotations

from horsies import Horsies, from_node
from horsies.core.models.outcome import TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import (
    GraphWorkflowBuilder,
    GraphWorkflowCall,
    GraphWorkflowNode,
    GraphWorkflowSpec,
    NoGraphOutput,
)
from horsies.core.types.result import Ok, Result


def builder_inputs_and_output_are_typed(app: Horsies) -> None:
    @app.task('measure')
    def measure(*, region: str) -> Result[int, TaskError]:
        return Ok(len(region))

    @app.graph_workflow_builder('report')
    def report(*, region: str, days: int = 7) -> GraphWorkflowSpec[int]:
        node = measure.node(node_id='measure')(region=region)
        return app.graph_workflow(nodes=[node], output=node)

    spec: GraphWorkflowSpec[int] = report.build(region='eu')
    child: GraphWorkflowNode[int] = report.node(node_id='child')(region='eu', days=1)
    call: GraphWorkflowCall[int] = report.call(region='eu')
    report.add_check_case(region='eu')
    _ = (spec, child, call)

    report.build(region=1)  # pyright: ignore[reportArgumentType]
    report.build()  # pyright: ignore[reportCallIssue]
    report.call(region='eu', week=1)  # pyright: ignore[reportCallIssue]
    report.node()('eu')  # pyright: ignore[reportCallIssue]
    report.add_check_case(days='1', region='eu')  # pyright: ignore[reportArgumentType]
    wrong_output: GraphWorkflowSpec[str] = report.build(region='eu')  # pyright: ignore[reportAssignmentType]
    _ = wrong_output


def graph_without_output_is_typed(app: Horsies) -> None:
    @app.task('ping')
    def ping(*, host: str) -> Result[int, TaskError]:
        return Ok(len(host))

    @app.graph_workflow_builder('ping_all')
    def ping_all(*, host: str) -> GraphWorkflowSpec[NoGraphOutput]:
        return app.graph_workflow(nodes=[ping.node()(host=host)])

    spec: GraphWorkflowSpec[NoGraphOutput] = ping_all.build(host='a')
    _ = spec


def child_output_flows_into_a_task_input(app: Horsies) -> None:
    @app.task('total')
    def total(*, count: TaskOutcome[int, TaskError]) -> Result[int, TaskError]:
        return Ok(1)

    @app.task('measure')
    def measure(*, region: str) -> Result[int, TaskError]:
        return Ok(len(region))

    @app.graph_workflow_builder('regional')
    def regional(*, region: str) -> GraphWorkflowSpec[int]:
        node = measure.node()(region=region)
        return app.graph_workflow(nodes=[node], output=node)

    @app.graph_workflow_builder('summary')
    def summary() -> GraphWorkflowSpec[int]:
        child = regional.node(node_id='eu')(region='eu')
        sum_node = total.node(node_id='total')(count=from_node(child))
        return app.graph_workflow(nodes=[child, sum_node], output=sum_node)

    _ = summary


def register_chain(app: Horsies, name: str) -> GraphWorkflowBuilder[[], int]:
    """A factory function: one builder per call, under ``name``."""

    @app.task(f'{name}_step')
    def step() -> Result[int, TaskError]:
        return Ok(1)

    @app.graph_workflow_builder(name)
    def chain() -> GraphWorkflowSpec[int]:
        node = step.node()()
        return app.graph_workflow(nodes=[node], output=node)

    return chain


def factory_builders_are_typed(app: Horsies) -> None:
    nightly = register_chain(app, 'nightly')
    spec: GraphWorkflowSpec[int] = nightly.build()
    child: GraphWorkflowNode[int] = nightly.node(node_id='nightly')()
    nightly.build(day=1)  # pyright: ignore[reportCallIssue]
    _ = (spec, child)
