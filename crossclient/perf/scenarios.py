# pyright: reportPrivateUsage=false
"""The paths under measurement, seeded and executed as the runtime executes them.

Each scenario runs the statement the library actually issues, with the
parameters its caller actually passes. A benchmark that reimplements the
statement measures the benchmark.

Two shapes, because the workloads genuinely differ: a single-row operation
consumes one seeded row per call, and a batch operation selects its own rows
under a bound and consumes many. Reporting a batch as though it were one row
would flatter it by the batch size.

On the baseline schema each scenario has one implementation, the statement
that the product sends, so both sides of a run execute it (a control run). A
release is compared with another release by running the harness of each
release on one server in one session (``crossclient/perf/releases/README.md``).
The candidate slot stays for a comparison of two implementations on one
schema; a gate refuses a scenario without a candidate unless the run is a
control run.

A third shape calls a public operation of the library (``public_calls.py``)
in place of a statement: the library sends its own statements, so the
harness times the call and counts what the server recorded. The call is the
same public API in each release, so the harness of each release measures the
same work through its own product.

A fourth shape drains sent tasks with a worker that the public CLI starts
(``worker_drain.py``): the worker claims, runs and finishes them, and the
harness reports the drain as throughput.

Seeded rows carry ids of the column type: one UUIDv7 per scenario, role,
kind of row and index (``seed_rows``). The ids of one role and kind share
their leading digits, so a run finds and deletes its own rows by an id range
on the primary key, also the rows of a run that crashed.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Final, Never, Protocol

from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.sql.elements import TextClause

from perennial import Attempt, Execution, Ok, Retention, TaskResult, task

from crossclient.perf.public_calls import (
    INPUT_TEXT_BYTES,
    SendCall,
    WorkflowStartCall,
    delete_sent_tasks,
    delete_started_workflows,
)
from crossclient.perf.statistics import Budget
from crossclient.perf.telemetry_levels import AppTelemetry, WorkerTelemetry
from crossclient.perf.worker_drain import (
    DRAIN_COUNT_INTERVAL,
    DRAIN_ISOLATED_CHILDREN,
    DRAIN_TASK_COUNT,
    DRAIN_TIMEOUT,
    WORKER_STOP_TIMEOUT,
    DrainSender,
    count_terminal_tasks,
    delete_drained_tasks,
    open_drain_sender,
    start_drain_worker,
)
from crossclient.perf.worker_process import StartedWorker, WorkerStartFailed

WORKER_ID = 'perf-harness'
WORKER_HOSTNAME = 'perf-harness-host'
WORKER_PID = 4242
WORKER_PROCESS_NAME = 'perf-harness-child'
CLAIMED_AT = datetime(2026, 8, 4, 12, 0, tzinfo=timezone.utc)

ID_BIRTH: Final = datetime(2026, 8, 4, 12, 0, tzinfo=timezone.utc)
"""The UUIDv7 birth of every seeded id. It is earlier than every terminal
time a run writes, so a move records no clock exception for a seeded id."""

ID_INDEX_HEX_DIGITS: Final = 10
"""The row index fills the last 10 hex digits (40 bits) of a seeded id."""

MAX_SEEDED_INDEX: Final = 16**ID_INDEX_HEX_DIGITS - 1
"""The largest row index a seeded id can hold."""


BALLAST_TASK_NAME: Final = 'perf.task'
"""The task name of the seeded ballast rows (registered by ``prepare_app.py``)."""


@task(
    BALLAST_TASK_NAME,
    execution=Execution.ISOLATED,
    timeout=timedelta(seconds=30),
    retention=Retention.forever(),
)
def perf_ballast_task(_attempt: Attempt, _inp: None) -> TaskResult[None, Never]:
    return Ok(None)


_BALLAST_LOOKUP_SQL = text("""
    SELECT
        t.task_name_id,
        t.options_id,
        t.retention_class_id,
        t.registered_by,
        r.route_id
    FROM perennial.perennial_task_names t
    JOIN perennial.perennial_claim_routes r ON r.queue_id = t.queue_id AND r.kind = 1
    WHERE t.name = :task_name
    LIMIT 1
""")

_INSERT_BALLAST_RUNS_SQL = text("""
    INSERT INTO perennial.perennial_task_runs (
        id, request_digest, sent_at, due_at, task_name_id, route_id,
        options_id, priority, max_attempts, retention_class_id,
        origin, invocation, input
    )
    SELECT
        CAST(:id_prefix || lpad(to_hex(g), 10, '0') AS uuid),
        CAST(:id_prefix || lpad(to_hex(g), 10, '0') AS uuid),
        CAST(:claimed_at AS timestamptz),
        CAST(:claimed_at AS timestamptz),
        :task_name_id,
        :route_id,
        :options_id,
        100,
        1,
        :retention_class_id,
        1,
        1,
        convert_to('null', 'UTF8')
    FROM generate_series(1, CAST(:count AS integer)) AS g
""")

# Seat end code 19 = BodyEnded, outcome 1 = COMPLETED, ended_by 1 = worker.
_INSERT_BALLAST_ENDS_SQL = text("""
    INSERT INTO perennial.perennial_task_run_ends (
        task_run_id, xact_id, ended_at, claimed_at, began_at,
        claim_generation, worker_id, task_name_id, final_attempt,
        claims, ended_how, outcome, ended_by, retention_class_id,
        origin, result
    )
    SELECT
        CAST(:id_prefix || lpad(to_hex(g), 10, '0') AS uuid),
        pg_current_xact_id()::text::bigint,
        CAST(:claimed_at AS timestamptz) + INTERVAL '1 millisecond',
        CAST(:claimed_at AS timestamptz),
        CAST(:claimed_at AS timestamptz),
        1,
        :worker_id,
        :task_name_id,
        1,
        1,
        19,
        1,
        1,
        :retention_class_id,
        1,
        convert_to(:payload, 'UTF8')
    FROM generate_series(1, CAST(:count AS integer)) AS g
""")

_DELETE_BALLAST_QUEUE_SQL = text("""
    DELETE FROM perennial.perennial_attempt_queue
    WHERE task_run_id BETWEEN CAST(:lower AS uuid) AND CAST(:upper AS uuid)
""")

_DELETE_BALLAST_ENDS_SQL = text("""
    DELETE FROM perennial.perennial_task_run_ends
    WHERE task_run_id BETWEEN CAST(:lower AS uuid) AND CAST(:upper AS uuid)
""")

_DELETE_BALLAST_RUNS_SQL = text("""
    DELETE FROM perennial.perennial_task_runs
    WHERE id BETWEEN CAST(:lower AS uuid) AND CAST(:upper AS uuid)
""")


class Role(Enum):
    """Whose rows a seeded id names."""

    BASELINE = 'base'
    CANDIDATE = 'cand'
    BALLAST = 'ball'


class RowKind(Enum):
    """The table a seeded id is the primary key of."""

    TASK = 'task'
    WORKFLOW = 'workflow'
    WORKFLOW_NODE = 'workflow-node'
    DEPENDENT_NODE = 'dependent-node'


@dataclass(frozen=True, slots=True)
class SeedIds:
    """The ids of one kind of row of one role in one scenario.

    ``prefix`` is 22 hex digits: the 48-bit UUIDv7 birth ``ID_BIRTH``, the
    version digit 7, and 34 bits of the SHA-256 of the scenario, role and kind
    in the random fields (the variant bits set). The row index fills the last
    ``ID_INDEX_HEX_DIGITS`` hex digits, so the ids of one ``SeedIds`` lie in
    the closed range ``lower`` to ``upper`` and no other ``SeedIds`` shares it
    unless their digests collide in 34 bits.
    """

    prefix: str

    def id_at(self, index: int) -> str:
        """The id of row ``index``, from 1 to ``MAX_SEEDED_INDEX``.

        Raises:
            ValueError: ``index`` is outside that range. Indexes come from
                the harness's own counts, so this is a defect of the caller.
        """
        if not 1 <= index <= MAX_SEEDED_INDEX:
            raise ValueError(
                f'a seeded row index runs from 1 to {MAX_SEEDED_INDEX}, got {index}'
            )
        return str(uuid.UUID(hex=f'{self.prefix}{index:0{ID_INDEX_HEX_DIGITS}x}'))

    def ids(self, count: int) -> Iterator[str]:
        """The ids of rows 1 to ``count``, in order."""
        for index in range(1, count + 1):
            yield self.id_at(index)

    @property
    def lower(self) -> str:
        """The lowest id of the range (index 0, never seeded)."""
        return str(uuid.UUID(hex=f'{self.prefix}{0:0{ID_INDEX_HEX_DIGITS}x}'))

    @property
    def upper(self) -> str:
        """The highest id of the range."""
        return str(
            uuid.UUID(hex=f'{self.prefix}{MAX_SEEDED_INDEX:0{ID_INDEX_HEX_DIGITS}x}')
        )

    def bounds(self) -> dict[str, str]:
        """The parameters of a range delete."""
        return {'lower': self.lower, 'upper': self.upper}


@dataclass(frozen=True, slots=True)
class SeedRows:
    """The rows that one role of one scenario seeds. Row g of each kind
    belongs together: workflow g holds node g, which links task g, and, in a
    scenario that seeds one, dependent node g of node g."""

    tasks: SeedIds
    workflows: SeedIds
    nodes: SeedIds
    dependent_nodes: SeedIds


def seed_ids(scenario_name: str, role: Role, kind: RowKind) -> SeedIds:
    """The id range of one kind of row of one role in one scenario. Pure.

    Stable across runs, so a later run deletes the rows of a crashed one.
    """
    digest = hashlib.sha256(
        f'{scenario_name}/{role.value}/{kind.value}'.encode('utf-8')
    ).digest()
    birth_ms = int(ID_BIRTH.timestamp() * 1000)
    random_a = int.from_bytes(digest[0:2], 'big') & 0x0FFF
    variant_and_random = 0x80 | (digest[2] & 0x3F)
    prefix = f'{birth_ms:012x}7{random_a:03x}{variant_and_random:02x}{digest[3:5].hex()}'
    assert len(prefix) == 32 - ID_INDEX_HEX_DIGITS, prefix
    return SeedIds(prefix=prefix)


def seed_rows(scenario_name: str, role: Role) -> SeedRows:
    """The rows of one role in one scenario. Pure."""
    return SeedRows(
        tasks=seed_ids(scenario_name, role, RowKind.TASK),
        workflows=seed_ids(scenario_name, role, RowKind.WORKFLOW),
        nodes=seed_ids(scenario_name, role, RowKind.WORKFLOW_NODE),
        dependent_nodes=seed_ids(scenario_name, role, RowKind.DEPENDENT_NODE),
    )


type Seed = Callable[[Connection, SeedRows, int], None]
type Cleanup = Callable[[Connection, SeedRows], None]
type RowCheck = Callable[[Sequence[Mapping[str, Any]]], int]
"""Checks the rows one statement returned and gives the number of task rows it
moved to history. Raises ``RuntimeError`` when the statement did not apply the
transition of its seeded rows."""


@dataclass(frozen=True, slots=True)
class Invocation:
    """One statement the product sends, with the parameters its caller supplies."""

    statement: TextClause
    parameters: dict[str, Any]
    operation: str
    check: RowCheck


type InvocationFactory = Callable[[str], Invocation]
type BatchInvocationFactory = Callable[[], Invocation]


@dataclass(frozen=True, slots=True)
class SingleRowScenario:
    """One seeded row consumed per measured operation."""

    name: str
    description: str
    p50_budget: Budget
    p99_budget: Budget
    payload_bytes: int
    seed: Seed
    cleanup: Cleanup
    baseline: Callable[[Connection, str], int]
    candidate: Callable[[Connection, str], int] | None
    baseline_invocation: InvocationFactory
    candidate_invocation: InvocationFactory | None
    exact_client_statements_per_operation: int | None = None
    exact_write_transactions_per_operation: int = 1


@dataclass(frozen=True, slots=True)
class BatchScenario:
    """One bounded batch consumed per measured operation."""

    name: str
    description: str
    lock_p95_budget: Budget
    minimum_throughput_ratio: float
    batch_size: int
    seed: Seed
    cleanup: Cleanup
    baseline: Callable[[Connection], int]
    candidate: Callable[[Connection], int] | None
    baseline_invocation: BatchInvocationFactory
    candidate_invocation: BatchInvocationFactory | None
    exact_client_statements_per_operation: int | None = 1
    exact_write_transactions_per_operation: int = 1


class PublicCall(Protocol):
    """A client of the library whose ``call`` runs one public operation."""

    def call(self) -> None:
        """Run the operation once.

        Raises:
            RuntimeError: the library returned an error. The run stops: a
                measured operation must apply.
        """
        ...

    def close(self) -> None:
        """Release the connections of the client."""
        ...


type OpenPublicCall = Callable[[str, AppTelemetry], PublicCall]
"""Builds the client of a scenario for a database URL, with the telemetry of
its app. No I/O."""

type PublicCleanup = Callable[[Connection], None]
"""Deletes every row that the calls of a scenario wrote, and commits."""


@dataclass(frozen=True, slots=True)
class PublicCallScenario:
    """One call of a public operation of the library per measured operation.

    The library opens its own connections and sends its own statements, so no
    plan is captured. Both sides of a run make the same call: with the
    telemetry level ``off`` the run is a control run, and with ``tracing`` the
    candidate side calls through an app with tracing. ``payload_bytes`` is the
    length of the text argument that one call sends.
    """

    name: str
    description: str
    p50_budget: Budget
    p99_budget: Budget
    payload_bytes: int
    open_call: OpenPublicCall
    cleanup: PublicCleanup


type OpenDrainSender = Callable[[str, AppTelemetry], DrainSender]
"""Builds the sender of a drain for a database URL, with the telemetry of its
app. No I/O."""

type StartDrainWorker = Callable[
    [str, WorkerTelemetry], StartedWorker | WorkerStartFailed
]
"""Starts the worker of a drain on a database URL, with its telemetry. Starts
a process."""

type CountTerminal = Callable[[Connection], int]
"""Reads the number of tasks of the drain that are terminal, and ends its
transaction."""


@dataclass(frozen=True, slots=True)
class WorkerDrainScenario:
    """One drain per measured operation.

    A drain sends ``task_count`` tasks (``open_sender``), then starts one
    worker (``start_worker``). The operation runs from the start of the
    worker until ``count_terminal`` reads every task terminal, once every
    ``count_interval``; a drain that takes longer than ``timeout`` stops the
    run. Then the worker gets SIGTERM and ``stop_timeout`` to exit 0. Both
    sides run the same drain: with the telemetry level ``off`` the run is a
    control run, and with another level the candidate side runs the worker
    of that level. The statement and transaction counts of a worker depend on
    its timing, so the sides are not held to equal counts.
    """

    name: str
    description: str
    minimum_throughput_ratio: float
    task_count: int
    timeout: timedelta
    count_interval: timedelta
    stop_timeout: timedelta
    open_sender: OpenDrainSender
    start_worker: StartDrainWorker
    count_terminal: CountTerminal
    cleanup: PublicCleanup


type StatementScenario = SingleRowScenario | BatchScenario
"""A scenario whose operation is one statement that the harness sends."""

type Scenario = StatementScenario | PublicCallScenario | WorkerDrainScenario


def payload_of(size_bytes: int) -> str:
    """A result payload of a stated size, as the child would have written it."""
    filler = 'x' * max(0, size_bytes - 16)
    return f'{{"ok": "{filler}"}}'


def _seed_parameters(ids: SeedIds, count: int) -> dict[str, Any]:
    return {'id_prefix': ids.prefix, 'count': count}


def seed_terminal_ballast(
    connection: Connection,
    *,
    rows: SeedRows,
    count: int,
    payload_bytes: int,
) -> None:
    """Completed task runs in the ``forever`` retention class partitions.

    A heap where every row is fresh is not the heap this runs against in
    production. Inserts ``count`` completed task run rows into
    ``perennial.perennial_task_runs`` and ``perennial.perennial_task_run_ends`` using
    the ids registered for ``BALLAST_TASK_NAME`` during ``--apply-schema``.

    Raises:
        RuntimeError: ``BALLAST_TASK_NAME`` is not registered in the database.
    """
    meta = connection.execute(
        _BALLAST_LOOKUP_SQL, {'task_name': BALLAST_TASK_NAME}
    ).mappings().first()
    if meta is None:
        raise RuntimeError(
            f'ballast task {BALLAST_TASK_NAME!r} is not registered: '
            'run --apply-schema first'
        )
    params = {
        **_seed_parameters(rows.tasks, count),
        'claimed_at': CLAIMED_AT,
        'task_name_id': meta['task_name_id'],
        'route_id': meta['route_id'],
        'options_id': meta['options_id'],
        'retention_class_id': meta['retention_class_id'],
        'worker_id': meta['registered_by'],
        'payload': payload_of(payload_bytes),
    }
    connection.execute(_INSERT_BALLAST_RUNS_SQL, params)
    connection.execute(_INSERT_BALLAST_ENDS_SQL, params)
    connection.commit()


def delete_seeded(connection: Connection, rows: SeedRows) -> None:
    """Delete the task rows of ``rows`` from queue, ends and runs."""
    bounds = rows.tasks.bounds()
    connection.execute(_DELETE_BALLAST_QUEUE_SQL, bounds)
    connection.execute(_DELETE_BALLAST_ENDS_SQL, bounds)
    connection.execute(_DELETE_BALLAST_RUNS_SQL, bounds)
    connection.commit()


def analyze(connection: Connection) -> None:
    """Statistics must describe the seeded tables, not the empty ones."""
    connection.execute(text('ANALYZE perennial.perennial_task_runs'))
    connection.execute(text('ANALYZE perennial.perennial_task_run_ends'))
    connection.execute(text('ANALYZE perennial.perennial_attempt_queue'))
    connection.execute(text('ANALYZE perennial.perennial_workflow_runs'))
    connection.commit()


PUBLIC_CALL_P50: Final = Budget(fraction=0.10, floor_ms=0.5)
PUBLIC_CALL_P99: Final = Budget(fraction=0.15, floor_ms=1.5)
MINIMUM_DRAIN_THROUGHPUT_RATIO: Final = 0.90

SCENARIOS: tuple[Scenario, ...] = (
    PublicCallScenario(
        name='send',
        description=(
            'send of one task with one 200-byte text argument '
            '(`send`), one PENDING task row per call'
        ),
        p50_budget=PUBLIC_CALL_P50,
        p99_budget=PUBLIC_CALL_P99,
        payload_bytes=INPUT_TEXT_BYTES,
        open_call=SendCall,
        cleanup=delete_sent_tasks,
    ),
    PublicCallScenario(
        name='workflow-start',
        description=(
            'start of a one-node workflow whose node has one 200-byte text '
            'argument (`WorkflowSpec.start`): the workflow row, the node row '
            'and the task row of the node per call'
        ),
        p50_budget=PUBLIC_CALL_P50,
        p99_budget=PUBLIC_CALL_P99,
        payload_bytes=INPUT_TEXT_BYTES,
        open_call=WorkflowStartCall,
        cleanup=delete_started_workflows,
    ),
    WorkerDrainScenario(
        name='claim-finish',
        description=(
            f'claim, run and finish of {DRAIN_TASK_COUNT} sent no-op tasks by '
            f'one worker that `perennial worker` starts '
            f'({DRAIN_ISOLATED_CHILDREN} isolated children, not recycled). '
            'One operation is one drain: the time from the start of the '
            'worker process until every task is COMPLETED or FAILED, read by '
            'a count every '
            f'{DRAIN_COUNT_INTERVAL // timedelta(milliseconds=1)} ms'
        ),
        minimum_throughput_ratio=MINIMUM_DRAIN_THROUGHPUT_RATIO,
        task_count=DRAIN_TASK_COUNT,
        timeout=DRAIN_TIMEOUT,
        count_interval=DRAIN_COUNT_INTERVAL,
        stop_timeout=WORKER_STOP_TIMEOUT,
        open_sender=open_drain_sender,
        start_worker=start_drain_worker,
        count_terminal=count_terminal_tasks,
        cleanup=delete_drained_tasks,
    ),
)
"""The scenarios of this release: public operations that run on 0.7.0 and on
this release with the same call, and the drain of sent tasks by a worker that
the public CLI starts."""


def scenario_by_name(name: str) -> Scenario:
    for scenario in SCENARIOS:
        if scenario.name == name:
            return scenario
    known = ', '.join(s.name for s in SCENARIOS)
    raise KeyError(f'unknown scenario {name!r}; known scenarios: {known}')
