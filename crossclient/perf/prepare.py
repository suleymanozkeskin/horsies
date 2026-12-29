"""Bringing a measurement database up to the 0.9.0 schema under test.

The harness measures operations against the real schema, so the schema and the
``forever`` retention class partitions have to be installed before anything is
timed. In 0.9.0 a worker installs the baseline migration chain and creates the
retention class partitions on ``serve()``: ``apply_schema`` starts the setup
worker (``prepare_app.py``), waits for it to register, and drains it cleanly.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

from perennial import Database, Definitions, Err, Found, Perennial, Ok

from crossclient.perf.worker_drain import (
    CHECKOUT_ROOT,
    DRAIN_DSN_VARIABLE,
    IMPORT_PATH_VARIABLE,
)
from crossclient.perf.worker_process import (
    StartedWorker,
    WorkerExited,
    WorkerKilled,
    WorkerStartFailed,
    WorkerStopped,
    cli_script,
    remove_log,
    start_worker,
    stop_worker,
    worker_state,
)

PREPARE_APP_LOCATOR: Final = 'crossclient.perf.prepare_app:app'
PREPARE_REGISTER_TIMEOUT_S: Final = 60.0
PREPARE_STOP_TIMEOUT: Final = timedelta(seconds=60)


@dataclass(frozen=True, slots=True)
class SchemaInstallFailed:
    """Why the schema install failed or was refused."""

    code: str
    message: str


def apply_schema(dsn: str) -> Ok[None] | Err[SchemaInstallFailed]:
    """Install the 0.9.0 schema and register the harness definitions at ``dsn``."""
    started = start_worker(
        script=cli_script(),
        app_locator=PREPARE_APP_LOCATOR,
        extra_arguments=(),
        environment={
            DRAIN_DSN_VARIABLE: dsn,
            IMPORT_PATH_VARIABLE: str(CHECKOUT_ROOT),
        },
        working_directory=CHECKOUT_ROOT,
        clock_ns=time.perf_counter_ns,
    )
    match started:
        case WorkerStartFailed(command=command, cause=cause):
            return Err(
                SchemaInstallFailed(
                    code='WORKER_START_FAILED',
                    message=f'{cause}; command: {command}',
                )
            )
        case StartedWorker() as worker:
            pass

    created = Perennial.create(Definitions(), database=Database(url=dsn))
    match created:
        case Err(error=invalid):
            _ = stop_worker(worker.process, PREPARE_STOP_TIMEOUT)
            return Err(
                SchemaInstallFailed(
                    code='CONFIG_INVALID',
                    message=f'driver app refused: {invalid}',
                )
            )
        case Ok(value=driver):
            pass

    try:
        deadline = time.monotonic() + PREPARE_REGISTER_TIMEOUT_S
        worker_id = None
        while time.monotonic() < deadline:
            match worker_state(worker.process):
                case WorkerExited(exit_code=code):
                    tail = worker.log_path.read_text(
                        encoding='utf-8', errors='replace'
                    )[-2000:]
                    return Err(
                        SchemaInstallFailed(
                            code='PREPARE_WORKER_EXITED',
                            message=f'prepare worker exited early with code {code}: {tail}',
                        )
                    )
                case _:
                    pass
            health = driver.ops.health()
            if isinstance(health, Found) and health.value.workers:
                worker_id = health.value.workers[0].id
                break
            time.sleep(0.05)

        if worker_id is None:
            _ = stop_worker(worker.process, PREPARE_STOP_TIMEOUT)
            return Err(
                SchemaInstallFailed(
                    code='PREPARE_TIMEOUT',
                    message=f'prepare worker did not register within {PREPARE_REGISTER_TIMEOUT_S:g} s; log: {worker.log_path}',
                )
            )

        _ = driver.ops.drain_worker(worker_id, reason='schema installed')
        try:
            exit_code = worker.process.wait(PREPARE_STOP_TIMEOUT.total_seconds())
        except Exception:
            stopped = stop_worker(worker.process, PREPARE_STOP_TIMEOUT)
            match stopped:
                case WorkerStopped(exit_code=code) if code == 0:
                    remove_log(worker)
                    return Ok(None)
                case WorkerStopped(exit_code=code):
                    return Err(
                        SchemaInstallFailed(
                            code='PREPARE_EXIT_NONZERO',
                            message=f'prepare worker exited {code}; log: {worker.log_path}',
                        )
                    )
                case WorkerKilled(timeout=timeout):
                    return Err(
                        SchemaInstallFailed(
                            code='PREPARE_STOP_TIMEOUT',
                            message=f'prepare worker killed after {timeout}; log: {worker.log_path}',
                        )
                    )
        if exit_code != 0:
            return Err(
                SchemaInstallFailed(
                    code='PREPARE_EXIT_NONZERO',
                    message=f'prepare worker exited {exit_code}; log: {worker.log_path}',
                )
            )
        remove_log(worker)
        return Ok(None)
    finally:
        driver.close()
        if worker.process.poll() is None:
            _ = stop_worker(worker.process, PREPARE_STOP_TIMEOUT)
