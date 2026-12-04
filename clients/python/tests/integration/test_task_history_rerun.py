"""The rerun operation against real PostgreSQL: the ruled matrix.

A failed plain task reruns end to end — new identity, atomic lineage,
source record byte-untouched, the new PENDING row written strictly by
the provenance table with the source's input and options texts, so its
own move stores the source's envelope bytes. Every typed refusal is
exercised: live source, absent source, both ineligibilities, input
unavailable with its disposition, corrupt envelope failing closed. Keyed
rerun rides the real reservation registry: replay returns the committed
rerun, and a key still reserved by the source conflicts by contract.
Policy resolution at enqueue is proven by flipping the effective class
between source and rerun.

Each rerun runs through ``Horsies.rerun_task_in_async`` in the caller's
transaction, in a disposable schema that holds the installation id of the
app's handle and the family row of the Python client. A refusal returns at
the call; its recorded answer is read in the same transaction
(``horsies_rerun_command_result``).
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from enum import Enum
from hashlib import sha256
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from horsies import (
    CallerTransactionAfter,
    FamilyNotRecorded,
    FamilyRecorded,
    InputDisposition,
    RerunInClientFamilyMismatch,
    RerunInRefused,
    RerunInRetryCodeNotDeclared,
    RerunInTaskNotRegistered,
    RerunInUnknownStoredFamily,
    SendInRetry,
)
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.history.periods import period_class_key
from horsies import TaskAbsenceReason
from horsies.core.history.rerun.operations import (
    NotEligibleReason,
    RerunCommand,
    RerunEnqueuePolicy,
)
from horsies.core.models.tasks import RetryPolicy, TaskError
from horsies.core.send_in.rerun_types import (
    RerunInputCorrupt,
    RerunInputUnavailable,
    RerunNotEligible,
    RerunRetentionClassNotRegistered,
    RerunSourceAbsent,
    RerunSourceCorrupt,
    RerunSourceLive,
)
from horsies.core.types.result import Err, Ok, Result
from horsies.core.types.status import TaskStatus

from tests.broker_resources_support import current_resources
from tests.integration.history_seeding import stored_history_status
from tests.integration.monitoring_seeding import insert_rows
from tests.integration.rerun_in_support import (
    adopt_installation,
    install_handle_schema,
    queued_task_id,
    record_python_family,
    recorded_answer,
    refusal_of,
    rerun,
    suite_app,
)
from tests.integration.task_history_harness import (
    HistorySchema,
    create_workflow,
    insert_live_task,
    link_workflow_node,
    prepare_move_storage,
    terminalization_schema_fixture,
)
from tests.integration.terminal_writes import fail_running_task, task_failure

from tests.integration.test_monitoring_queries import make_task
from tests.rerun_envelope_support import frame_rerun_envelope

pytestmark = [pytest.mark.integration]

UTC = timezone.utc
# A rerun policy names a period, so its classes are period classes, each
# registered with the period its key stands for.
CLASS_DAYS = 11
CLASS_KEY = period_class_key(CLASS_DAYS)
SECOND_DAYS = 12
SECOND_CLASS = period_class_key(SECOND_DAYS)
NEVER_REGISTERED_DAYS = 13
WORKER = 'worker-rerun-1'
SOURCE_INPUT = '{"k":"v"}'
SOURCE_OPTIONS = '{"timeout_ms":5}'

terminalization_schema = terminalization_schema_fixture(
    'task_history_it_rerun'
)


@pytest_asyncio.fixture()
async def app(terminalization_schema: HistorySchema) -> AsyncIterator[Horsies]:
    """An app whose handle installs the suite database. The disposable schema
    of the test holds the installation id that the handle reads and the family
    row that the install of a Python broker records: the statements of a rerun
    check both."""
    horsies_app = suite_app()
    installation_id = await install_handle_schema(horsies_app)
    async with terminalization_schema.engine.begin() as connection:
        await adopt_installation(connection, installation_id)
        await record_python_family(connection)
    yield horsies_app
    _ = horsies_app.get_broker().close()


def policy(
    *,
    days: int = CLASS_DAYS,
    retain: bool = True,
) -> RerunEnqueuePolicy:
    return RerunEnqueuePolicy(
        retention=timedelta(days=days),
        retain_rerun_input=retain,
        reservation_window=timedelta(hours=24),
    )


async def seed_failed_source(
    connection: AsyncConnection,
    *,
    input_text: str = SOURCE_INPUT,
    task_options: str | None = SOURCE_OPTIONS,
) -> str:
    """A failed task whose move retained its input: an INLINE envelope."""
    task_id = await insert_live_task(
        connection,
        class_key=CLASS_KEY,
        worker=WORKER,
        retain=True,
        input_text=input_text,
        task_options=task_options,
    )
    await fail_running(connection, task_id)
    return task_id


async def fail_running(
    connection: AsyncConnection,
    task_id: str,
    *,
    result_json: str = '{"error":{"code":"BOOM"}}',
    error_code: str = 'BOOM',
    failed_reason: str = 'exploded',
) -> None:
    """The worker's failure of the RUNNING task of ``WORKER``."""
    outcome = await fail_running_task(
        connection,
        task_id,
        worker_id=WORKER,
        failure=task_failure(
            result_json=result_json,
            error_code=error_code,
            failed_reason=failed_reason,
        ),
    )
    assert outcome == 'APPLIED'


async def live_row(connection: AsyncConnection, task_id: str) -> Any:
    return (
        await connection.execute(
            text(
                'SELECT * FROM horsies_tasks '
                'WHERE id = CAST(:task_id AS uuid)'
            ),
            {'task_id': task_id},
        )
    ).one()


async def history_row_bytes(
    connection: AsyncConnection, task_id: str
) -> Any:
    return (
        await connection.execute(
            text(
                'SELECT * FROM horsies_task_history '
                'WHERE task_id = CAST(:task_id AS uuid)'
            ),
            {'task_id': task_id},
        )
    ).one()


async def task_count(connection: AsyncConnection) -> int:
    """The number of live task rows in the schema of ``connection``."""
    return (
        await connection.execute(text('SELECT count(*) FROM horsies_tasks'))
    ).scalar_one()


class TestRerunEndToEnd:
    @pytest.mark.asyncio
    async def test_failed_task_reruns_by_the_provenance_table(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        deadline = datetime.now(UTC) + timedelta(hours=2)
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            before = await history_row_bytes(connection, source)

            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=deadline),
                policy(),
            )
            new_task_id = queued_task_id(result)
            assert new_task_id != UUID(source)

            row = await live_row(connection, str(new_task_id))
            # Replayed from the source row or its carried envelope.
            assert row.task_name == 'it.move'
            assert row.queue_name == 'default'
            assert row.priority == 50
            assert row.input == SOURCE_INPUT
            assert row.task_options == SOURCE_OPTIONS
            # Options written before the execution class have no key.
            assert row.execution == 'ISOLATED'
            assert row.max_retries == 0
            assert row.task_origin == 'PLAIN'
            # Lineage, atomic pair.
            assert str(row.rerun_of_task_id) == source
            assert str(row.rerun_root_task_id) == source
            # Caller-explicit good_until.
            assert row.good_until == deadline
            # Fresh runtime state.
            assert row.status == 'PENDING'
            assert row.retry_count == 0
            assert row.claimed_by_worker_id is None
            # Policy resolved at enqueue.
            assert row.retention_class_key == CLASS_KEY
            assert row.retain_rerun_input is True

            # The answer of the command, read in the caller's transaction:
            # the task row carries the lineage.
            answer = await recorded_answer(connection, new_task_id)
            assert answer.source == 'TASK'
            assert str(answer.rerun_of_task_id) == source
            assert str(answer.rerun_root_task_id) == source

            after = await history_row_bytes(connection, source)
            assert before == after

            # The rerun's own move stores the source's envelope bytes. The
            # row runs under WORKER with the claim and process facts of its
            # start.
            await connection.execute(
                text(
                    'UPDATE horsies_tasks '
                    "SET status = 'RUNNING', "
                    'claimed_by_worker_id = :worker, claimed_at = NOW(), '
                    'started_at = NOW(), worker_pid = 4242, '
                    "worker_hostname = 'it-host', worker_process_name = 'it-proc', "
                    'attempt_claims = 1, first_claimed_at = NOW() '
                    'WHERE id = CAST(:task_id AS uuid)'
                ),
                {'task_id': str(new_task_id), 'worker': WORKER},
            )
            await fail_running(connection, str(new_task_id))
            rerun_history = await history_row_bytes(connection, str(new_task_id))
            envelope = frame_rerun_envelope(SOURCE_INPUT, SOURCE_OPTIONS)
            assert bytes(before.rerun_input_inline) == envelope
            assert bytes(rerun_history.rerun_input_inline) == envelope
            assert bytes(rerun_history.rerun_input_digest) == (
                sha256(envelope).digest()
            )

    @pytest.mark.asyncio
    async def test_a_rerun_keeps_the_execution_class_of_the_request(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(
                connection,
                task_options=(
                    '{"timeout_ms":1000,"execution":"SHARED_THREAD",'
                    '"cancel_grace_ms":null}'
                ),
            )

            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )

            row = await live_row(connection, str(queued_task_id(result)))
            assert row.execution == 'SHARED_THREAD'

    @pytest.mark.asyncio
    async def test_rerun_of_a_rerun_keeps_the_root(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            first = queued_task_id(
                await rerun(
                    app,
                    connection,
                    RerunCommand(source_task_id=UUID(source), good_until=None),
                    policy(),
                )
            )
            # Fail the first rerun for real, then rerun it. The row runs
            # under WORKER with the claim and process facts of its start.
            await connection.execute(
                text(
                    'UPDATE horsies_tasks '
                    "SET status = 'RUNNING', "
                    'claimed_by_worker_id = :worker, claimed_at = NOW(), '
                    'started_at = NOW(), worker_pid = 4242, '
                    "worker_hostname = 'it-host', worker_process_name = 'it-proc', "
                    'attempt_claims = 1, first_claimed_at = NOW() '
                    'WHERE id = CAST(:task_id AS uuid)'
                ),
                {'task_id': str(first), 'worker': WORKER},
            )
            await fail_running(
                connection,
                str(first),
                result_json='{}',
                error_code='X',
                failed_reason='x',
            )
            second = queued_task_id(
                await rerun(
                    app,
                    connection,
                    RerunCommand(source_task_id=first, good_until=None),
                    policy(),
                )
            )
            answer = await recorded_answer(connection, second)
            assert answer.source == 'TASK'
            assert str(answer.rerun_of_task_id) == str(first)
            assert str(answer.rerun_root_task_id) == source

    @pytest.mark.asyncio
    async def test_policy_resolves_current_class_at_enqueue(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            await prepare_move_storage(connection, SECOND_CLASS, duration_days=SECOND_DAYS)
            source = await seed_failed_source(connection)
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(days=SECOND_DAYS),
            )
            row = await live_row(connection, str(queued_task_id(result)))
            assert row.retention_class_key == SECOND_CLASS

    @pytest.mark.asyncio
    async def test_unregistered_class_is_refused_before_any_write(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        """A typo'd class must cost a refused call, not a new task that
        runs to completion and then has no history partition to land in. The
        refusal writes nothing, so the command id reads as not recorded."""
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            before = await task_count(connection)
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(days=NEVER_REGISTERED_DAYS),
            )
            match result:
                case Err(
                    RerunInRefused(
                        command_id=command_id,
                        refusal=RerunRetentionClassNotRegistered(
                            source_task_id=refused_source, class_key=class_key
                        ),
                        transaction_after=CallerTransactionAfter.USABLE_NOTHING_WRITTEN,
                        retry=SendInRetry.IN_NEW_TRANSACTION,
                    )
                ):
                    assert class_key == period_class_key(NEVER_REGISTERED_DAYS)
                    assert refused_source == UUID(source)
                case other:
                    raise AssertionError(f'an unregistered class gave {other!r}')
            assert await task_count(connection) == before, 'a refused rerun must write nothing'
            answer = await recorded_answer(connection, command_id.value)
            assert answer.source == 'NOT_RECORDED'

    @pytest.mark.asyncio
    async def test_current_policy_can_decline_retention(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(retain=False),
            )
            row = await live_row(connection, str(queued_task_id(result)))
            assert row.retain_rerun_input is False
            # The input still carries.
            assert row.input == SOURCE_INPUT


class TestTypedRefusals:
    @pytest.mark.asyncio
    async def test_an_invalid_stored_execution_is_input_corrupt(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(
                connection,
                input_text='{}',
                task_options='{"execution":"PARALLEL"}',
            )
            before = await task_count(connection)

            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )

            match refusal_of(result):
                case RerunInputCorrupt(detail=detail):
                    assert 'stored task options: execution is not one of' in detail
                case other:
                    raise AssertionError(f'{other!r}')
            assert await task_count(connection) == before

    @pytest.mark.asyncio
    async def test_live_source_refuses(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            live = await insert_live_task(
                connection, class_key=CLASS_KEY, worker=WORKER
            )
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(live), good_until=None),
                policy(),
            )
            assert refusal_of(result) == RerunSourceLive(source_task_id=UUID(live))

    @pytest.mark.asyncio
    async def test_absent_source_classifies(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            ghost = str(uuid4())
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(ghost), good_until=None),
                policy(),
            )
            assert refusal_of(result) == RerunSourceAbsent(
                source_task_id=UUID(ghost), reason=TaskAbsenceReason.NOT_CLASSIFIED
            )

    @pytest.mark.asyncio
    async def test_completed_source_is_not_eligible(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            task_id = await insert_live_task(
                connection, class_key=CLASS_KEY, worker=WORKER
            )
            done = (
                await connection.execute(
                    text(
                        'SELECT outcome FROM horsies_complete_task_fused('
                        'CAST(:task_id AS uuid), :worker, '
                        'COALESCE((SELECT claimed_at FROM horsies_tasks WHERE id = CAST(:task_id AS uuid)), NOW()), '
                        ":result, TRUE, 'NOT_OBSERVED', NULL)"
                    ),
                    {
                        'task_id': task_id,
                        'worker': WORKER,
                        'result': '{"ok":true}',
                    },
                )
            ).one()
            assert done.outcome == 'APPLIED'
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(task_id), good_until=None),
                policy(),
            )
            assert refusal_of(result) == RerunNotEligible(
                source_task_id=UUID(task_id), reason=NotEligibleReason.COMPLETED_SOURCE
            )

    @pytest.mark.asyncio
    async def test_workflow_backing_task_is_not_eligible(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            task_id = await insert_live_task(
                connection,
                class_key=CLASS_KEY,
                worker=WORKER,
                task_origin='GRAPH_NODE',
            )
            workflow_id = await create_workflow(
                connection, status='ACTIVE'
            )
            await link_workflow_node(
                connection,
                task_id,
                workflow_id=workflow_id,
                node_status='RUNNING',
            )
            await fail_running(
                connection,
                task_id,
                result_json='{}',
                error_code='X',
                failed_reason='x',
            )
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(task_id), good_until=None),
                policy(),
            )
            assert refusal_of(result) == RerunNotEligible(
                source_task_id=UUID(task_id), reason=NotEligibleReason.NOT_A_PLAIN_TASK
            )

    @pytest.mark.asyncio
    async def test_declined_input_is_unavailable_with_disposition(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await insert_live_task(
                connection,
                class_key=CLASS_KEY,
                worker=WORKER,
                retain=False,
            )
            await fail_running(
                connection,
                source,
                result_json='{}',
                error_code='X',
                failed_reason='x',
            )
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            assert refusal_of(result) == RerunInputUnavailable(
                source_task_id=UUID(source), disposition=InputDisposition.DECLINED_BY_POLICY
            )

    @pytest.mark.asyncio
    async def test_corrupt_envelope_fails_closed(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            await connection.execute(
                text(
                    'UPDATE horsies_task_history '
                    'SET rerun_input_inline = :bad '
                    'WHERE task_id = CAST(:task_id AS uuid)'
                ),
                {'bad': b'tampered', 'task_id': source},
            )
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            match refusal_of(result):
                case RerunInputCorrupt(detail=detail):
                    assert 'digest' in detail
                case other:
                    raise AssertionError(f'{other!r}')

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('input_text', 'detail'),
        [
            ('{"x":Infinity}', 'Non-standard JSON constant'),
            ('{"x":1e9999}', 'finite binary64'),
            ('{"x":"\\ud800"}', 'lone surrogate'),
        ],
    )
    async def test_refused_value_in_a_stored_envelope_fails_closed(
        self,
        terminalization_schema: HistorySchema,
        app: Horsies,
        input_text: str,
        detail: str,
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(
                connection, input_text=input_text, task_options=None
            )
            tasks_before = await task_count(connection)
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            match refusal_of(result):
                case RerunInputCorrupt(detail=found):
                    assert detail in found
                case other:
                    raise AssertionError(f'{other!r}')
            assert await task_count(connection) == tasks_before

    @pytest.mark.asyncio
    async def test_a_refusal_is_usable_and_recorded_at_the_call(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        """A refusal of the source leaves the transaction usable and writes
        its answer under the returned command id."""
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            live = await insert_live_task(
                connection, class_key=CLASS_KEY, worker=WORKER
            )
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(live), good_until=None),
                policy(),
            )
            match result:
                case Err(
                    RerunInRefused(
                        command_id=command_id,
                        refusal=RerunSourceLive(source_task_id=live_source),
                        transaction_after=CallerTransactionAfter.USABLE_ANSWER_WRITTEN,
                        retry=SendInRetry.WHEN_CAUSE_CLEARS,
                    )
                ):
                    assert live_source == UUID(live)
                case other:
                    raise AssertionError(f'a live source gave {other!r}')
            answer = await recorded_answer(connection, command_id.value)
            assert (answer.source, answer.answer) == ('ANSWER', 'SOURCE_LIVE')


class TestKeyedRerun:
    @pytest.mark.asyncio
    async def test_replay_returns_the_committed_rerun(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            first = queued_task_id(
                await rerun(
                    app,
                    connection,
                    RerunCommand(
                        source_task_id=UUID(source),
                        good_until=None,
                        idempotency_key='retry-batch-7',
                    ),
                    policy(),
                )
            )
            replay = queued_task_id(
                await rerun(
                    app,
                    connection,
                    RerunCommand(
                        source_task_id=UUID(source),
                        good_until=None,
                        idempotency_key='retry-batch-7',
                    ),
                    policy(),
                )
            )
            assert replay != first
            answer = await recorded_answer(connection, replay)
            assert (answer.source, answer.answer) == ('ANSWER', 'KEY_REPLAYED')
            assert str(answer.subject_task_id) == str(first)
            count = (
                await connection.execute(
                    text(
                        'SELECT count(*) FROM horsies_tasks '
                        'WHERE rerun_of_task_id = CAST(:source AS uuid)'
                    ),
                    {'source': source},
                )
            ).scalar_one()
            assert count == 1


class TestStoredSourceDoesNotDecode:
    """Stored data that does not parse is a refusal with its cause.

    The history parent has no status CHECK, so this runs on the broker
    database, where an out-of-band write can store a status that is not a
    ``TaskStatus`` member.
    """

    @pytest.mark.asyncio(loop_scope='function')
    async def test_an_unknown_stored_status_is_source_corrupt(
        self, broker: PostgresBroker, session: AsyncSession
    ) -> None:
        source = make_task(status=TaskStatus.FAILED)
        await insert_rows(session, source)
        count_tasks = text('SELECT count(*) FROM horsies_tasks')
        app = suite_app()
        _ = await install_handle_schema(app)

        # The status column holds 9 characters; the value is not a member.
        try:
            async with stored_history_status(session, source.id, 'UNKNOWN'):
                async with current_resources(broker).engine.begin() as connection:
                    tasks_before = (await connection.execute(count_tasks)).scalar_one()
                    result = await rerun(
                        app,
                        connection,
                        RerunCommand(source_task_id=UUID(source.id), good_until=None),
                        RerunEnqueuePolicy(
                            retention=timedelta(days=30),
                            retain_rerun_input=True,
                            reservation_window=timedelta(hours=24),
                        ),
                    )
                    tasks_after = (await connection.execute(count_tasks)).scalar_one()
        finally:
            _ = app.get_broker().close()

        match refusal_of(result):
            case RerunSourceCorrupt(detail=detail):
                assert "'UNKNOWN'" in detail
            case other:
                raise AssertionError(f'{other!r}')
        assert tasks_after == tasks_before


class TestDatabaseFamily:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('stored', ['RUST', 'TYPESCRIPT'])
    async def test_a_database_of_another_family_is_refused_before_any_write(
        self, terminalization_schema: HistorySchema, app: Horsies, stored: str
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            _ = await connection.execute(
                text('UPDATE horsies_client_family SET family = :family'),
                {'family': stored},
            )
            before = await task_count(connection)
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            match result:
                case Err(
                    RerunInClientFamilyMismatch(
                        stored=FamilyRecorded(family=family),
                        transaction_after=CallerTransactionAfter.USABLE_NOTHING_WRITTEN,
                        message=message,
                    )
                ):
                    assert family.value == stored
                    assert 'PYTHON' in message
                case other:
                    raise AssertionError(f'another family gave {other!r}')
            assert await task_count(connection) == before

    @pytest.mark.asyncio
    async def test_a_database_with_no_family_row_is_refused(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            _ = await connection.execute(text('DELETE FROM horsies_client_family'))
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            match result:
                case Err(RerunInClientFamilyMismatch(stored=FamilyNotRecorded())):
                    pass
                case other:
                    raise AssertionError(f'no family row gave {other!r}')

    @pytest.mark.asyncio
    async def test_a_family_row_that_holds_no_client_family_is_refused(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        """A family value outside PYTHON, RUST and TYPESCRIPT is corrupt stored data.

        The test writes it past the CHECK ``horsies_client_family_family_known``,
        which it drops first. The first statement answers with the stored
        value, and the rerun returns ``RerunInUnknownStoredFamily`` before any
        write.
        """
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(connection)
            _ = await connection.execute(
                text(
                    'ALTER TABLE horsies_client_family '
                    'DROP CONSTRAINT horsies_client_family_family_known'
                )
            )
            _ = await connection.execute(
                text("UPDATE horsies_client_family SET family = 'GO'")
            )
            before = await task_count(connection)

            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )

            match result:
                case Err(RerunInUnknownStoredFamily(stored='GO', message=message)):
                    assert 'horsies_client_family.family holds "GO"' in message
                case other:
                    raise AssertionError(f'an unknown family gave {other!r}')
            assert await task_count(connection) == before


MOVE_TASK_NAME = 'it.move'
"""The task name of the rows that ``insert_live_task`` writes."""


class _ChargeCode(str, Enum):
    TRANSIENT = 'TRANSIENT'


def retry_options(retry_for: list[str]) -> str:
    """The stored task options of a source whose retry list is ``retry_for``."""
    return json.dumps(
        {
            'retry_policy': {
                'max_retries': 1,
                'intervals_seconds': [1],
                'backoff_strategy': 'fixed',
                'jitter': True,
                'retry_for': retry_for,
            },
        },
        separators=(',', ':'),
    )


def register_move_task(app: Horsies, *, declares_transient: bool) -> None:
    """Register ``MOVE_TASK_NAME`` on ``app``, with or without ``TRANSIENT``
    among its declared codes."""
    if declares_transient:

        @app.task(
            MOVE_TASK_NAME,
            error_codes=_ChargeCode,
            retry_policy=RetryPolicy.fixed([1], retry_for=[_ChargeCode.TRANSIENT]),
        )
        def declaring() -> Result[str, TaskError]:
            return Ok('moved')

        _ = declaring
    else:

        @app.task(MOVE_TASK_NAME)
        def not_declaring() -> Result[str, TaskError]:
            return Ok('moved')

        _ = not_declaring


class TestStoredRetryCodes:
    """The stored retry list of the source is checked against
    ``Horsies.registered_task_codes()``: a built-in code passes, a custom code
    passes when the app registers the task and the task declares it."""

    @pytest.mark.asyncio
    async def test_a_custom_code_that_the_task_declares_is_queued(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        register_move_task(app, declares_transient=True)
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(
                connection, task_options=retry_options(['TRANSIENT'])
            )
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            assert queued_task_id(result) != UUID(source)

    @pytest.mark.asyncio
    async def test_a_custom_code_that_the_task_does_not_declare_is_refused(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        register_move_task(app, declares_transient=False)
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(
                connection, task_options=retry_options(['WORKER_CRASHED', 'TRANSIENT'])
            )
            before = await task_count(connection)
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            match result:
                case Err(
                    RerunInRetryCodeNotDeclared(
                        task_name='it.move',
                        retry_code='TRANSIENT',
                        transaction_after=CallerTransactionAfter.USABLE_NOTHING_WRITTEN,
                        retry=SendInRetry.NEVER,
                    )
                ):
                    pass
                case other:
                    raise AssertionError(f'an undeclared code gave {other!r}')
            assert await task_count(connection) == before

    @pytest.mark.asyncio
    async def test_a_custom_code_of_an_unregistered_task_is_refused(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(
                connection, task_options=retry_options(['TRANSIENT'])
            )
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            match result:
                case Err(RerunInTaskNotRegistered(task_name='it.move')):
                    pass
                case other:
                    raise AssertionError(f'an unregistered task gave {other!r}')

    @pytest.mark.asyncio
    async def test_built_in_codes_need_no_registered_task(
        self, terminalization_schema: HistorySchema, app: Horsies
    ) -> None:
        async with terminalization_schema.engine.begin() as connection:
            await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
            source = await seed_failed_source(
                connection, task_options=retry_options(['WORKER_CRASHED', 'TASK_TIMEOUT'])
            )
            result = await rerun(
                app,
                connection,
                RerunCommand(source_task_id=UUID(source), good_until=None),
                policy(),
            )
            assert queued_task_id(result) != UUID(source)
