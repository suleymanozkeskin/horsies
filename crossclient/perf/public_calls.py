"""Public operations of the library, called as an application calls them.

Each call here is public API of horsies 0.7.0 and of the current release, with
the same signature in both: ``Horsies``, ``AppConfig``, ``PostgresConfig``,
``app.task``, ``send``, ``TaskNode``, ``app.workflow``, ``GraphWorkflowSpec.start``,
``PostgresBroker.close``. The one difference is that the current ``AppConfig``
requires ``database_outage_tolerance``, which the v0.7.0 harness leaves out. The harness of each release makes the same calls
(``crossclient/perf/releases/README.md``), so a comparison of two releases
measures the same call through the product of each release. With a telemetry
level, the app of the call is built by ``telemetry_apps.py`` with its tracing
setting; only such a level imports that module.

A call writes new rows with ids that the library mints. The rows of a scenario
carry a task name or a workflow name that only that scenario uses; its cleanup
deletes them by that name.
"""

from __future__ import annotations
from datetime import timedelta

from typing import Final, assert_never

from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.engine import Connection

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies import (
    AppConfig,
    Err,
    GraphWorkflowSpec,
    Horsies,
    Ok,
    PostgresConfig,
    Result,
    TaskError,
    TaskNode,
)
from crossclient.perf.telemetry_levels import AppTelemetry

INPUT_TEXT_BYTES: Final = 200
"""The length of the one text argument that each call sends."""

SEND_TASK_NAME: Final = 'perf.public.send'
"""The task of the send scenario. No other code sends it."""

WORKFLOW_NAME: Final = 'perf.public.workflow'
"""The workflow of the start scenario. No other code starts it."""

WORKFLOW_TASK_NAME: Final = 'perf.public.workflow-node'
"""The task of the one node of the started workflow."""

_DELETE_TASKS_BY_NAME_SQL = text("""
    DELETE FROM horsies_tasks WHERE task_name = :task_name
""")

# The delete of a workflow row cascades to its node rows (ON DELETE CASCADE).
_DELETE_WORKFLOWS_BY_NAME_SQL = text("""
    DELETE FROM horsies_runs WHERE name = :workflow_name
""")


def public_call_broker(dsn: str) -> PostgresConfig:
    """The broker config of the app of a public call. Pure."""
    return PostgresConfig(database_url=SecretStr(dsn))


def public_call_app(dsn: str, app_telemetry: AppTelemetry) -> Horsies:
    """An app whose broker connects to ``dsn``, with the telemetry of
    ``app_telemetry``. No I/O."""
    match app_telemetry:
        case AppTelemetry.NONE:
            return Horsies(AppConfig(database_outage_tolerance=OutageTolerance.none(), idempotency_key_horizon=timedelta(days=1), database=public_call_broker(dsn)))
        case (
            AppTelemetry.TRACING
            | AppTelemetry.TRACING_AND_HANDLER
            | AppTelemetry.TRACING_HANDLER_AND_WORKER_ENDED_SPANS
        ):
            # Imported here, not at the top: a build of the library without
            # telemetry has no tracing setting, and runs the level `off` only.
            from crossclient.perf.telemetry_apps import telemetry_public_app

            return telemetry_public_app(dsn, app_telemetry)
        case _ as unreachable:
            assert_never(unreachable)


class SendCall:
    """One call is ``send`` of one task with one text argument, as a producer
    sends it. Each call writes one PENDING task row; no worker runs it."""

    def __init__(self, dsn: str, app_telemetry: AppTelemetry) -> None:
        """Define the task on a new app of ``dsn`` with ``app_telemetry``.
        No I/O: the broker connects at the first call."""
        app = public_call_app(dsn, app_telemetry)

        @app.task(SEND_TASK_NAME)
        def perf_public_send(*, text: str) -> Result[str, TaskError]:
            return Ok(text)

        self._broker = app.get_broker()
        self._task = perf_public_send
        self._text = 'x' * INPUT_TEXT_BYTES

    def call(self) -> None:
        """Send the task once. Writes one task row.

        Raises:
            RuntimeError: the send returned an error; it names the error. The
                run stops: a measured operation must apply.
        """
        match self._task.send(text=self._text):
            case Ok():
                return
            case Err(err_value=error):
                raise RuntimeError(f'send of {SEND_TASK_NAME} returned {error!r}')

    def close(self) -> None:
        """Close the broker. A failed close is discarded: the process of the
        run ends after it, and the result of the run does not depend on it."""
        _ = self._broker.close()


class WorkflowStartCall:
    """One call is ``start`` of a one-node workflow, as an application starts
    it. Each call writes the workflow row, its node row and the task row of
    the node; no worker runs it."""

    def __init__(self, dsn: str, app_telemetry: AppTelemetry) -> None:
        """Define the task and the workflow on a new app of ``dsn`` with
        ``app_telemetry``. No I/O: the broker connects at the first call."""
        app = public_call_app(dsn, app_telemetry)

        @app.task(WORKFLOW_TASK_NAME)
        def perf_public_workflow_node(*, text: str) -> Result[str, TaskError]:
            return Ok(text)

        @app.graph_workflow_builder(WORKFLOW_NAME)
        def perf_public_workflow() -> GraphWorkflowSpec[str]:
            node = TaskNode(
                function=perf_public_workflow_node,
                kwargs={'text': 'x' * INPUT_TEXT_BYTES},
            )
            return app.graph_workflow(nodes=[node], output=node)

        self._broker = app.get_broker()
        self._spec = perf_public_workflow.build()

    def call(self) -> None:
        """Start the workflow once, with a workflow id that the library mints.

        Raises:
            RuntimeError: the start returned an error; it names the error. The
                run stops: a measured operation must apply.
        """
        match self._spec.start():
            case Ok():
                return
            case Err(err_value=error):
                raise RuntimeError(f'start of {WORKFLOW_NAME} returned {error!r}')

    def close(self) -> None:
        """Close the broker. A failed close is discarded: the process of the
        run ends after it, and the result of the run does not depend on it."""
        _ = self._broker.close()


def delete_sent_tasks(connection: Connection) -> None:
    """Delete every task row of ``SEND_TASK_NAME`` and commit."""
    connection.execute(_DELETE_TASKS_BY_NAME_SQL, {'task_name': SEND_TASK_NAME})
    connection.commit()


def delete_started_workflows(connection: Connection) -> None:
    """Delete every workflow of ``WORKFLOW_NAME`` with its node rows, then the
    task rows of its node, and commit."""
    connection.execute(_DELETE_WORKFLOWS_BY_NAME_SQL, {'workflow_name': WORKFLOW_NAME})
    connection.execute(_DELETE_TASKS_BY_NAME_SQL, {'task_name': WORKFLOW_TASK_NAME})
    connection.commit()
