"""Public operations of the library, called as an application calls them.

Each call uses the 0.9.0 Python API: ``Perennial.create``, ``Definitions``,
``Database``, ``@task``, ``@graph``, ``app.send``, ``app.start``, and
``app.close``. With a telemetry level, the app and producer span wrapper come
from ``telemetry_apps.py``; only such a level imports that module.

A call writes new rows with ids that the library mints. The rows of a scenario
carry a task name or a workflow name that only that scenario uses; its cleanup
deletes them by that name.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from datetime import timedelta
from typing import Final, Never, assert_never

from sqlalchemy import text
from sqlalchemy.engine import Connection

from perennial import (
    AllOf,
    Attempt,
    Database,
    Definitions,
    Err,
    Execution,
    GraphBuilder,
    GraphEnd,
    Perennial,
    Ok,
    Retention,
    RunDeadline,
    Sent,
    Started,
    TaskResult,
    graph,
    task,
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

_TASK_TIMEOUT: Final = timedelta(seconds=30)
_WORKFLOW_DEADLINE: Final = timedelta(minutes=5)


@task(
    SEND_TASK_NAME,
    execution=Execution.ISOLATED,
    timeout=_TASK_TIMEOUT,
    retention=Retention.forever(),
)
def perf_public_send(_attempt: Attempt, text: str) -> TaskResult[str, Never]:
    return Ok(text)


@task(
    WORKFLOW_TASK_NAME,
    execution=Execution.ISOLATED,
    timeout=_TASK_TIMEOUT,
    retention=Retention.forever(),
)
def perf_public_workflow_node(_attempt: Attempt, text: str) -> TaskResult[str, Never]:
    return Ok(text)


@graph(
    WORKFLOW_NAME,
    version=1,
    execution=Execution.ISOLATED,
    deadline=RunDeadline.after(_WORKFLOW_DEADLINE),
    retention=Retention.forever(),
    check_inputs=('x' * INPUT_TEXT_BYTES,),
)
def perf_public_workflow(g: GraphBuilder, text: str) -> GraphEnd[str]:
    node = g.task('node', perf_public_workflow_node, text)
    return g.end(output=node, completes_when=AllOf(node))


_DELETE_ATTEMPTS_BY_TASK_NAME_SQL = text("""
    DELETE FROM perennial.perennial_attempt_queue
    WHERE task_run_id IN (
        SELECT r.id
        FROM perennial.perennial_task_runs r
        JOIN perennial.perennial_task_names n ON n.task_name_id = r.task_name_id
        WHERE n.name = :task_name
    )
""")

_DELETE_ENDS_BY_TASK_NAME_SQL = text("""
    DELETE FROM perennial.perennial_task_run_ends
    WHERE task_name_id IN (
        SELECT task_name_id FROM perennial.perennial_task_names WHERE name = :task_name
    )
""")

_DELETE_RUNS_BY_TASK_NAME_SQL = text("""
    DELETE FROM perennial.perennial_task_runs
    WHERE task_name_id IN (
        SELECT task_name_id FROM perennial.perennial_task_names WHERE name = :task_name
    )
""")

_DELETE_WAKE_UPS_BY_WORKFLOW_NAME_SQL = text("""
    DELETE FROM perennial.perennial_wake_up_queue
    WHERE workflow_run_id IN (
        SELECT r.id
        FROM perennial.perennial_workflow_runs r
        JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id
        JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id
        WHERE w.name = :workflow_name
    )
""")

_DELETE_WORKFLOW_EVENTS_BY_NAME_SQL = text("""
    DELETE FROM perennial.perennial_workflow_run_events
    WHERE workflow_run_id IN (
        SELECT r.id
        FROM perennial.perennial_workflow_runs r
        JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id
        JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id
        WHERE w.name = :workflow_name
    )
""")

_DELETE_WORKFLOW_STEPS_BY_NAME_SQL = text("""
    DELETE FROM perennial.perennial_workflow_run_steps
    WHERE workflow_run_id IN (
        SELECT r.id
        FROM perennial.perennial_workflow_runs r
        JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id
        JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id
        WHERE w.name = :workflow_name
    )
""")

_DELETE_WORKFLOW_RUNS_BY_NAME_SQL = text("""
    DELETE FROM perennial.perennial_workflow_runs
    WHERE workflow_version_id IN (
        SELECT v.workflow_version_id
        FROM perennial.perennial_workflow_versions v
        JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id
        WHERE w.name = :workflow_name
    )
""")


def public_call_definitions() -> Definitions:
    """The definitions shared by the send and workflow-start scenarios."""
    return Definitions(
        tasks=(perf_public_send, perf_public_workflow_node),
        workflows=(perf_public_workflow,),
    )


def public_call_app(dsn: str, app_telemetry: AppTelemetry) -> Perennial:
    """An app that connects to ``dsn``, with the telemetry of
    ``app_telemetry``. No I/O."""
    match app_telemetry:
        case AppTelemetry.NONE:
            created = Perennial.create(
                public_call_definitions(),
                database=Database(url=dsn),
            )
            match created:
                case Ok(value=app):
                    return app
                case Err(error=invalid):
                    raise RuntimeError(f'Perennial.create refused: {invalid}')
        case (
            AppTelemetry.TRACING
            | AppTelemetry.TRACING_AND_HANDLER
            | AppTelemetry.TRACING_HANDLER_AND_WORKER_ENDED_SPANS
        ):
            # Imported here, not at the top: the level `off` must not import
            # OpenTelemetry or telemetry_apps.
            from crossclient.perf.telemetry_apps import telemetry_public_app

            return telemetry_public_app(dsn, app_telemetry)
        case _ as unreachable:
            assert_never(unreachable)


def _span_factory(
    app_telemetry: AppTelemetry,
    span_name: str,
) -> Callable[[], AbstractContextManager[object]]:
    match app_telemetry:
        case AppTelemetry.NONE:
            return nullcontext
        case (
            AppTelemetry.TRACING
            | AppTelemetry.TRACING_AND_HANDLER
            | AppTelemetry.TRACING_HANDLER_AND_WORKER_ENDED_SPANS
        ):
            from crossclient.perf.telemetry_apps import producer_span_factory

            return producer_span_factory(span_name)
        case _ as unreachable:
            assert_never(unreachable)


class SendCall:
    """One call is ``send`` of one task with one text argument, as a producer
    sends it. Each call writes one task run row; no worker runs it."""

    def __init__(self, dsn: str, app_telemetry: AppTelemetry) -> None:
        """Build the app of ``dsn`` with ``app_telemetry``. No I/O until the
        first call."""
        self._app = public_call_app(dsn, app_telemetry)
        self._span = _span_factory(app_telemetry, 'perf.public.send')
        self._text = 'x' * INPUT_TEXT_BYTES

    def call(self) -> None:
        """Send the task once. Writes one task run row.

        Raises:
            RuntimeError: the send returned an error; it names the error. The
                run stops: a measured operation must apply.
        """
        with self._span():
            outcome = self._app.send(perf_public_send, self._text)
        match outcome:
            case Sent():
                return
            case other:
                raise RuntimeError(f'send of {SEND_TASK_NAME} returned {other!r}')

    def close(self) -> None:
        """Close the app."""
        self._app.close()


class WorkflowStartCall:
    """One call is ``start`` of a one-node graph workflow, as an application
    starts it. Each call writes the workflow run row and its initial wake-up;
    no worker runs it."""

    def __init__(self, dsn: str, app_telemetry: AppTelemetry) -> None:
        """Build the app of ``dsn`` with ``app_telemetry``. No I/O until the
        first call."""
        self._app = public_call_app(dsn, app_telemetry)
        self._span = _span_factory(app_telemetry, 'perf.public.workflow-start')
        self._text = 'x' * INPUT_TEXT_BYTES

    def call(self) -> None:
        """Start the workflow once, with a workflow id that the library mints.

        Raises:
            RuntimeError: the start returned an error; it names the error. The
                run stops: a measured operation must apply.
        """
        with self._span():
            outcome = self._app.start(perf_public_workflow, self._text)
        match outcome:
            case Started():
                return
            case other:
                raise RuntimeError(f'start of {WORKFLOW_NAME} returned {other!r}')

    def close(self) -> None:
        """Close the app."""
        self._app.close()


_DELETE_NOTICE_OUTBOX_SQL = text('DELETE FROM perennial.perennial_notice_outbox')
_DELETE_NOTICE_OVERFLOW_SQL = text('DELETE FROM perennial.perennial_notice_overflow')
_DELETE_FEED_PENDING_SQL = text('DELETE FROM perennial.perennial_feed_pending')


def delete_sent_tasks(connection: Connection) -> None:
    """Delete every task run row of ``SEND_TASK_NAME`` and commit."""
    params = {'task_name': SEND_TASK_NAME}
    connection.execute(_DELETE_ATTEMPTS_BY_TASK_NAME_SQL, params)
    connection.execute(_DELETE_ENDS_BY_TASK_NAME_SQL, params)
    connection.execute(_DELETE_RUNS_BY_TASK_NAME_SQL, params)
    connection.execute(_DELETE_NOTICE_OUTBOX_SQL)
    connection.execute(_DELETE_NOTICE_OVERFLOW_SQL)
    connection.execute(_DELETE_FEED_PENDING_SQL)
    connection.commit()


def delete_started_workflows(connection: Connection) -> None:
    """Delete every workflow run of ``WORKFLOW_NAME`` with its wake-up, step,
    event and task run rows, and commit."""
    wf_params = {'workflow_name': WORKFLOW_NAME}
    task_params = {'task_name': WORKFLOW_TASK_NAME}
    connection.execute(_DELETE_WAKE_UPS_BY_WORKFLOW_NAME_SQL, wf_params)
    connection.execute(_DELETE_WORKFLOW_EVENTS_BY_NAME_SQL, wf_params)
    connection.execute(_DELETE_WORKFLOW_STEPS_BY_NAME_SQL, wf_params)
    connection.execute(_DELETE_WORKFLOW_RUNS_BY_NAME_SQL, wf_params)
    connection.execute(_DELETE_ATTEMPTS_BY_TASK_NAME_SQL, task_params)
    connection.execute(_DELETE_ENDS_BY_TASK_NAME_SQL, task_params)
    connection.execute(_DELETE_RUNS_BY_TASK_NAME_SQL, task_params)
    connection.execute(_DELETE_NOTICE_OUTBOX_SQL)
    connection.execute(_DELETE_NOTICE_OVERFLOW_SQL)
    connection.execute(_DELETE_FEED_PENDING_SQL)
    connection.commit()
