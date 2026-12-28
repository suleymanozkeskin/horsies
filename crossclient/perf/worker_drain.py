"""The app, the sends and the reads of the ``claim-finish`` scenario.

One drain sends ``DRAIN_TASK_COUNT`` tasks of a no-op task with ``send``, then
starts one worker with ``perennial worker`` (``worker_process.py``) and counts the
tasks that ended COMPLETED or FAILED until all are. The worker claims, runs and
finishes them, so a drain measures the three together as throughput.

With no telemetry (``AppTelemetry.NONE``), every call uses the 0.9.0 Python
API: ``Perennial.create``, ``Definitions``, ``Database``, ``Worker``,
``IsolatedProcesses``, ``Telemetry``, ``MetricsEndpoint``, ``@task``,
``app.send``, and ``app.close``. The apps with tracing are built by
``telemetry_apps.py``, which only those levels import.
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Final, Never, assert_never

from sqlalchemy import text
from sqlalchemy.engine import Connection

from perennial import (
    Attempt,
    Database,
    Definitions,
    Err,
    Execution,
    Perennial,
    IsolatedProcesses,
    MetricsEndpoint,
    Ok,
    Retention,
    Sent,
    TaskResult,
    Telemetry,
    Worker,
    task,
)
from crossclient.perf.telemetry_levels import (
    AppTelemetry,
    ListenOn,
    WorkerTelemetry,
)
from crossclient.perf.worker_process import (
    StartedWorker,
    WorkerStartFailed,
    cli_script,
    start_worker,
)

DRAIN_TASK_NAME: Final = 'perf.drain.noop'
"""The task of the drain. No other code sends it."""

DRAIN_TASK_COUNT: Final = 10_000
"""The tasks that one drain sends and the worker drains."""

DRAIN_PROFILE_NAME: Final = 'perf-drain'
"""The name of the worker of the drain."""

DRAIN_ISOLATED_CHILDREN: Final = 4

DRAIN_TIMEOUT: Final = timedelta(minutes=10)
"""The longest time from the start of the worker until every task of a drain
is terminal. A drain that takes longer stops the run."""

DRAIN_COUNT_INTERVAL: Final = timedelta(milliseconds=100)
"""The time between two counts of the terminal tasks."""

WORKER_STOP_TIMEOUT: Final = timedelta(seconds=60)
"""How long a drained worker gets to exit after SIGTERM."""

WORKER_LOG_LEVEL: Final = 'WARNING'
"""The log level of the ``perennial`` logger in the drain worker."""

CHECKOUT_ROOT: Final = Path(__file__).resolve().parents[2]
"""The repository root: the working directory of the worker and its
``PYTHONPATH``. The app locators of ``telemetry_levels.py`` name modules of
the top-level package ``crossclient``."""

IMPORT_PATH_VARIABLE: Final = 'PYTHONPATH'
"""The variable that puts ``CHECKOUT_ROOT`` first on the worker's ``sys.path``."""

DRAIN_DSN_VARIABLE: Final = 'PERENNIAL_PERF_DRAIN_DSN'
"""The environment variable that gives the worker the database URL."""

_DRAIN_TASK_TIMEOUT: Final = timedelta(seconds=30)


@task(
    DRAIN_TASK_NAME,
    execution=Execution.ISOLATED,
    timeout=_DRAIN_TASK_TIMEOUT,
    retention=Retention.forever(),
)
def perf_drain_noop(_attempt: Attempt, _inp: None) -> TaskResult[None, Never]:
    return Ok(None)


# The alias marks the read as harness bookkeeping: the server counts leave
# out each statement that holds it (crossclient/perf/counters.py).
_COUNT_TERMINAL_SQL = text("""
    SELECT count(*) AS perf_harness_read
    FROM perennial.perennial_task_run_ends e
    JOIN perennial.perennial_task_names n ON n.task_name_id = e.task_name_id
    WHERE n.name = :task_name AND e.outcome IN (1, 2)
""")

_DELETE_ATTEMPTS_SQL = text("""
    DELETE FROM perennial.perennial_attempt_queue
    WHERE task_run_id IN (
        SELECT r.id
        FROM perennial.perennial_task_runs r
        JOIN perennial.perennial_task_names n ON n.task_name_id = r.task_name_id
        WHERE n.name = :task_name
    )
""")

_DELETE_ENDS_SQL = text("""
    DELETE FROM perennial.perennial_task_run_ends
    WHERE task_name_id IN (
        SELECT task_name_id FROM perennial.perennial_task_names WHERE name = :task_name
    )
""")

_DELETE_RUNS_SQL = text("""
    DELETE FROM perennial.perennial_task_runs
    WHERE task_name_id IN (
        SELECT task_name_id FROM perennial.perennial_task_names WHERE name = :task_name
    )
""")


@dataclass(frozen=True, slots=True)
class DrainApp:
    """The app of the drain, and an optional span wrapper for each send."""

    app: Perennial
    span_factory: Callable[[], AbstractContextManager[object]] = nullcontext


def drain_definitions() -> Definitions:
    """The definitions of the drain scenario."""
    return Definitions(tasks=(perf_drain_noop,))


def drain_worker_config() -> Worker:
    """``DRAIN_ISOLATED_CHILDREN`` isolated children with no task-count
    recycling, so a drain does not measure child restarts."""
    return Worker(
        DRAIN_PROFILE_NAME,
        isolated=IsolatedProcesses(
            count=DRAIN_ISOLATED_CHILDREN,
            recycle_after_count=None,
        ),
    )


def configure_worker_logging() -> None:
    """Set the ``perennial`` logger to ``WORKER_LOG_LEVEL``."""
    logging.getLogger('perennial').setLevel(getattr(logging, WORKER_LOG_LEVEL))


def drain_app(
    dsn: str,
    *,
    with_worker: bool = True,
    metrics: ListenOn | None = None,
) -> DrainApp:
    """The app of ``dsn`` with the no-op task and ``drain_worker_config``,
    with no tracing. No I/O until the first call or ``serve()``."""
    telemetry = (
        Telemetry(metrics=MetricsEndpoint(host=metrics.host, port=metrics.port))
        if metrics is not None
        else Telemetry()
    )
    created = Perennial.create(
        drain_definitions(),
        database=Database(url=dsn),
        worker=drain_worker_config() if with_worker else None,
        telemetry=telemetry,
    )
    match created:
        case Ok(value=app):
            return DrainApp(app=app)
        case Err(error=invalid):
            raise RuntimeError(f'Perennial.create refused: {invalid}')


def drain_dsn_from_environment() -> str:
    """The database URL that the harness gives the worker it starts.

    Raises:
        RuntimeError: ``DRAIN_DSN_VARIABLE`` is not set: a process that the
            harness did not start loads the app module of the worker.
    """
    match os.environ.get(DRAIN_DSN_VARIABLE):
        case None:
            raise RuntimeError(
                f'{DRAIN_DSN_VARIABLE} is not set: the measurement harness sets '
                f'it for the worker that it starts'
            )
        case dsn:
            return dsn


class DrainSender:
    """Sends the tasks of a drain with ``send``, as a producer sends them. No
    worker runs in the harness process."""

    def __init__(self, drain: DrainApp) -> None:
        """Send with the app of ``drain``. No I/O until the first send."""
        self._app = drain.app
        self._span = drain.span_factory

    def send(self, count: int) -> None:
        """Send the task ``count`` times. Writes ``count`` task run rows.

        Raises:
            RuntimeError: a send returned an error; it names the error and the
                number of the send. The tasks sent before it stay.
        """
        for number in range(1, count + 1):
            with self._span():
                outcome = self._app.send(perf_drain_noop, None)
            match outcome:
                case Sent():
                    continue
                case other:
                    raise RuntimeError(
                        f'send {number} of {count} of {DRAIN_TASK_NAME} '
                        f'returned {other!r}'
                    )

    def close(self) -> None:
        """Close the app."""
        self._app.close()


def open_drain_sender(dsn: str, app_telemetry: AppTelemetry) -> DrainSender:
    """The sender of the drains of ``dsn`` with the app of ``app_telemetry``.
    No I/O."""
    match app_telemetry:
        case AppTelemetry.NONE:
            return DrainSender(drain_app(dsn, with_worker=False))
        case (
            AppTelemetry.TRACING
            | AppTelemetry.TRACING_AND_HANDLER
            | AppTelemetry.TRACING_HANDLER_AND_WORKER_ENDED_SPANS
        ):
            # Imported here, not at the top: the level `off` must not import
            # OpenTelemetry or telemetry_apps.
            from crossclient.perf.telemetry_apps import open_telemetry_drain_sender

            return open_telemetry_drain_sender(dsn, app_telemetry)
        case _ as unreachable:
            assert_never(unreachable)


def start_drain_worker(
    dsn: str,
    telemetry: WorkerTelemetry,
    *,
    extra_environment: dict[str, str] | None = None,
) -> StartedWorker | WorkerStartFailed:
    """Start ``perennial worker`` on the app of ``dsn`` and ``telemetry``, from
    the ``perennial`` script of the environment of the harness. Starts a process;
    it does not wait for the worker to be ready."""
    env = {
        DRAIN_DSN_VARIABLE: dsn,
        IMPORT_PATH_VARIABLE: str(CHECKOUT_ROOT),
        **telemetry.environment(),
    }
    if extra_environment:
        env.update(extra_environment)
    return start_worker(
        script=cli_script(),
        app_locator=telemetry.app_locator(),
        extra_arguments=telemetry.worker_arguments(),
        environment=env,
        working_directory=CHECKOUT_ROOT,
        clock_ns=time.perf_counter_ns,
    )


def count_terminal_tasks(connection: Connection) -> int:
    """The tasks of ``DRAIN_TASK_NAME`` that ended COMPLETED or FAILED. Reads,
    then ends its transaction, so the session holds none while the worker
    writes."""
    terminal = int(
        connection.execute(
            _COUNT_TERMINAL_SQL,
            {'task_name': DRAIN_TASK_NAME},
        ).scalar_one()
    )
    connection.commit()
    return terminal


def delete_drained_tasks(connection: Connection) -> None:
    """Delete every task run row of ``DRAIN_TASK_NAME`` with its queue entry
    and end row, and commit."""
    parameters = {'task_name': DRAIN_TASK_NAME}
    connection.execute(_DELETE_ATTEMPTS_SQL, parameters)
    connection.execute(_DELETE_ENDS_SQL, parameters)
    connection.execute(_DELETE_RUNS_SQL, parameters)
    connection.commit()
