# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Data scenarios of the catalog (DAT-...), on live workers."""

from __future__ import annotations

import uuid
from dataclasses import is_dataclass, replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Final

from pydantic import BaseModel

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.harness import live_worker_id, open_app, when_range_open
from tests.e2e.scenarios.programs.records import (
    NEAR_LIMIT_MARGIN_BYTES,
    STORED_VALUE_LIMIT_BYTES,
    Address,
    BlobIn,
    BlobOut,
    Channel,
    Contact,
    Customer,
    DataRejected,
    EchoIn,
    EchoOut,
    ImportIn,
    Interaction,
    Rank,
    RejectIn,
    ReportOut,
    Tier,
    Violation,
    program,
)

RUN_BOUND: Final = timedelta(seconds=60)
"""How long a run of this scenario may take on a loaded machine (eleven steps in a row for the longest)."""

LIMIT: Final = STORED_VALUE_LIMIT_BYTES
STORED_TEXT_OVERHEAD: Final = 3
"""A str of n ASCII characters is stored as n + 3 bytes: the one-byte codec header that the stored form starts with
(`encode_stored_bytes` in the core: the limit counts stored bytes) and the two JSON quotes."""

# --- The specification: the inputs, written as literals, and the outputs that the specified steps give.

JOINED: Final = datetime(2026, 3, 1, 8, 15, 30, 654321, tzinfo=timezone.utc)
SEEN_AT: Final = datetime(2026, 12, 18, 9, 30, tzinfo=timezone.utc)

FULL: Final = Customer(
    customer_id=uuid.UUID('11111111-2222-3333-4444-555555555555'),
    name='Zo\u00eb "Zed" \u00dcnal \U0001f40e\n\t\\',
    age=41,
    balance=Decimal('1234.50'),
    credit=7.25,
    active=True,
    tier=Tier.GOLD,
    rank=Rank.HIGH,
    joined=JOINED,
    birthday=date(1985, 7, 14),
    call_window=time(9, 30, 15, 250000),
    grace=timedelta(hours=2, microseconds=7),
    avatar=bytes([0, 1, 2, 254, 255]),
    tags=['vip', 'east'],
    scores=(9, 3, 5),
    labels=frozenset({'a', 'b'}),
    attributes={'visits': 3, 'refunds': 0},
    addresses=(Address(street='1 Main St', city='Springfield', postcode='12345'), Address(street='9 Side Rd', city='Shelbyville')),
    contact=Contact(email='zed@example.test', phone='+49 30 1234', verified=False, labels=['x']),
    history=(Interaction(at=JOINED, channel=Channel.PHONE, note='called'),),
    nickname='Zed',
    notes='n1',
    limit_override=5000,
)
SPARSE: Final = Customer(
    customer_id=uuid.UUID('99999999-8888-7777-6666-555555555555'),
    name='plain',
    age=30,
    balance=Decimal('0'),
    credit=0.0,
    active=False,
    tier=Tier.SILVER,
    rank=Rank.LOW,
    joined=JOINED,
    birthday=date(1995, 1, 31),
    call_window=time(0, 0),
    grace=timedelta(0),
    avatar=b'',
    tags=[],
    scores=(),
    labels=frozenset(),
    attributes={},
    addresses=(Address(street='2 Elm', city='Capital City'),),
    contact=Contact(email='s@example.test'),
    history=(),
)
ECHO_IN: Final = EchoIn(
    number=-(2**40),
    ratio=7.0,
    text='Zo\u00eb "Zed" \U0001f40e\n\\',
    flag=True,
    numbers=[3, 1, 2],
    table={'a': 1, 'b': -2},
    pair=(5, 1, 4),
    unique=frozenset({'ab', 'cd'}),
    contact=Contact(email='e@example.test'),
    customer_full=FULL,
    customer_sparse=SPARSE,
)
IMPORT_IN: Final = ImportIn(echo=ECHO_IN, reject=RejectIn(customer=FULL))

CHECKED_AT: Final = datetime(2026, 12, 18, 11, 45, 30, 123456, tzinfo=timezone.utc)


def aged(customer: Customer, **changes: Any) -> Customer:
    """The customer after the step age_customer, written out: one year older, ten cents more, a day later, an hour of
    grace more, the tag `seen`, one more interaction, and the note `aged` appended."""
    fields = {
        'age': customer.age + 1,
        'balance': customer.balance + Decimal('0.10'),
        'joined': customer.joined + timedelta(days=1),
        'grace': customer.grace + timedelta(hours=1),
        'tags': [*customer.tags, 'seen'],
        'history': (*customer.history, Interaction(at=SEEN_AT, channel=Channel.MAIL, note='')),
        'notes': f'{customer.notes}aged',
    }
    fields.update(changes)
    return replace(customer, **fields)


EXPECTED_ECHO: Final = EchoOut(
    number=-(2**41),
    ratio=3.5,
    text='Zo\u00eb "Zed" \U0001f40e\n\\!',
    flag=False,
    numbers=[2, 1, 3],
    table={'a': 2, 'b': -1},
    pair=(1, 4, 5),
    unique=frozenset({'AB', 'CD'}),
    contact=Contact(email='e@example.test', phone=None, verified=True, labels=['seen']),
    customer_full=aged(FULL),
    customer_sparse=aged(SPARSE),
)
EXPECTED_REJECTION: Final = DataRejected(
    customer_id=FULL.customer_id,
    tier=Tier.GOLD,
    violations=(
        Violation(field='balance', limit=Decimal('1000.50'), seen_at=CHECKED_AT),
        Violation(field='age', limit=Decimal('41'), seen_at=CHECKED_AT),
    ),
    context={'scores': [9, 3, 5], 'empty': []},
    contact=FULL.contact,
    checked_at=CHECKED_AT,
)
EXPECTED_REPORT: Final = ReportOut(echoed=EXPECTED_ECHO, rejection=EXPECTED_REJECTION)


def blob_of(size: int) -> str:
    """A text of `size` ASCII characters (`size` bytes) that differs at every offset, so truncation, repetition or a
    swap changes it."""
    text = ''.join(f'{offset:08x}' for offset in range(0, size, 8))
    return text[:size]


NEAR_LIMIT_BLOB: Final = blob_of(LIMIT - NEAR_LIMIT_MARGIN_BYTES)


def types_equal(read: object, expected: object) -> bool:  # SAFETY: `read` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """Equality that also needs the same type at every level: a float 3.5 is not an int, a frozenset is not a list, and
    collections, dataclasses and pydantic models are compared element by element and field by field."""
    if type(read) is not type(expected):
        return False
    if isinstance(expected, dict):
        if not isinstance(read, dict) or list(read.keys()) != list(expected.keys()):
            return False
        return all(types_equal(read[key], value) for key, value in expected.items())
    if isinstance(expected, (list, tuple)):
        if not isinstance(read, (list, tuple)) or len(read) != len(expected):
            return False
        return all(types_equal(a, b) for a, b in zip(read, expected, strict=True))
    if isinstance(expected, (set, frozenset)):
        if not isinstance(read, (set, frozenset)) or len(read) != len(expected):
            return False
        return all(types_equal(a, b) for a, b in zip(sorted(read, key=repr), sorted(expected, key=repr), strict=True))
    if is_dataclass(expected) and not isinstance(expected, type):
        expected_fields = vars(expected)
        read_fields = vars(read)
        return all(types_equal(read_fields[name], value) for name, value in expected_fields.items())
    if isinstance(expected, BaseModel):
        expected_fields = vars(expected)
        read_fields = vars(read)
        return all(types_equal(read_fields[name], expected_fields[name]) for name in type(expected).model_fields)
    return read == expected


def check_echo_types(echo: EchoOut) -> None:
    """The decoded value has the types of the specification, field by field (equality alone accepts 7 for 7.0)."""
    for name, read, expected in (
        ('number', echo.number, EXPECTED_ECHO.number),
        ('ratio', echo.ratio, EXPECTED_ECHO.ratio),
        ('text', echo.text, EXPECTED_ECHO.text),
        ('flag', echo.flag, EXPECTED_ECHO.flag),
        ('numbers', echo.numbers, EXPECTED_ECHO.numbers),
        ('table', echo.table, EXPECTED_ECHO.table),
        ('pair', echo.pair, EXPECTED_ECHO.pair),
        ('unique', echo.unique, EXPECTED_ECHO.unique),
        ('contact', echo.contact, EXPECTED_ECHO.contact),
    ):
        # guarantee: K4
        assert types_equal(read, expected), f'{name}: read {read!r} ({type(read).__name__}), expected {expected!r}'
    for name, read, expected in (
        ('customer_full', echo.customer_full, EXPECTED_ECHO.customer_full),
        ('customer_sparse', echo.customer_sparse, EXPECTED_ECHO.customer_sparse),
    ):
        read_fields = vars(read)
        for field, expected_value in vars(expected).items():
            read_value = read_fields[field]
            # guarantee: T03p
            assert types_equal(read_value, expected_value), f'{name}.{field}: {read_value!r}, expected {expected_value!r}'


def is_over_registered_limit(refused: object) -> bool:  # SAFETY: `refused` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return (
        isinstance(refused, (perennial.NotSent, perennial.NotStarted))
        and isinstance(refused.reason, perennial.DeployError)
        and refused.reason.code is perennial.DeployCode.VALUE_OVER_REGISTERED_LIMIT
    )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dat_01_records_cross_every_edge_unchanged_and_a_value_over_the_limit_is_refused(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.records:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        # Records through the caller, a graph, two child durable functions, eleven steps and a report task.
        started = await when_range_open(lambda: app.start(prog.customer_import, IMPORT_IN))
        # guarantee: W2
        assert isinstance(started, perennial.Started), started
        end = await app.wait(started.run, max_wait=RUN_BOUND)
        # guarantee: E5
        assert end == perennial.Completed(EXPECTED_REPORT), end
        # guarantee: G23
        assert isinstance(end, perennial.Completed)
        check_echo_types(end.value.echoed)
        await inv.check_workflow_end(app, started.run, perennial.RunEndKind.COMPLETED, end)
        read_input = await app.input(started.run)
        # guarantee: SC15
        assert isinstance(read_input, perennial.Found) and types_equal(read_input.value, IMPORT_IN), read_input

        # The same records at each level that carries them: the graph node, the child run, the step's task run.
        echo_node = await app.step(started.run, 'echo', prog.echo_all)
        assert isinstance(echo_node, perennial.Found) and echo_node.value.outcome == perennial.Completed(EXPECTED_ECHO), echo_node
        assert isinstance(echo_node.value.facts, (perennial.StepEnded, perennial.StepOpen)), echo_node.value.facts
        assert isinstance(echo_node.value.facts.run, perennial.StepHasRun), echo_node.value.facts
        echo_run = echo_node.value.facts.run.run_id
        assert isinstance(echo_run, perennial.WorkflowRunId), echo_run
        echo_child = prog.echo_all.ref(echo_run)
        assert await app.wait(echo_child, max_wait=RUN_BOUND) == perennial.Completed(EXPECTED_ECHO)
        await inv.check_workflow_end(app, echo_child, perennial.RunEndKind.COMPLETED, perennial.Completed(EXPECTED_ECHO))
        reject_node = await app.step(started.run, 'reject', prog.reject_flow)
        assert isinstance(reject_node, perennial.Found), reject_node
        assert reject_node.value.outcome == EXPECTED_REJECTION, reject_node.value.outcome
        report_node = await app.step(started.run, 'report', prog.report_task)
        assert isinstance(report_node, perennial.Found) and report_node.value.outcome == perennial.Completed(EXPECTED_REPORT), report_node
        reject_run_id = await inv.step_run_id(app, started.run, 'reject', prog.reject_flow)
        assert isinstance(reject_run_id, perennial.WorkflowRunId), reject_run_id
        reject_run = prog.reject_flow.ref(reject_run_id)
        assert await app.wait(reject_run, max_wait=RUN_BOUND) == EXPECTED_REJECTION
        step_task_id = await inv.step_run_id(app, reject_run, 1, prog.reject_customer)
        assert isinstance(step_task_id, perennial.TaskRunId), step_task_id
        reject_task = prog.reject_customer.ref(step_task_id)
        assert await app.wait(reject_task, max_wait=RUN_BOUND) == EXPECTED_REJECTION
        await inv.check_workflow_end(app, reject_run, perennial.RunEndKind.FAILED, EXPECTED_REJECTION)
        fresh_reads: list[tuple[Any, object]] = [
            (started.run, end), (echo_child, perennial.Completed(EXPECTED_ECHO)),
            (reject_run, EXPECTED_REJECTION), (reject_task, EXPECTED_REJECTION),
        ]
        assert isinstance(report_node.value.facts, (perennial.StepEnded, perennial.StepOpen)), report_node.value.facts
        assert isinstance(report_node.value.facts.run, perennial.StepHasRun), report_node.value.facts
        report_run = report_node.value.facts.run.run_id
        assert isinstance(report_run, perennial.TaskRunId), report_run
        report_task = prog.report_task.ref(report_run)
        assert await app.wait(report_task, max_wait=RUN_BOUND) == perennial.Completed(EXPECTED_REPORT)
        fresh_reads.append((report_task, perennial.Completed(EXPECTED_REPORT)))

        # A value near the limit goes from the caller to the step and back, through a graph and a child durable.
        blob_started = await app.start(prog.blob_relay, BlobIn(blob=NEAR_LIMIT_BLOB))
        assert isinstance(blob_started, perennial.Started), blob_started
        blob_end = await app.wait(blob_started.run, max_wait=RUN_BOUND)
        # guarantee: W9
        assert isinstance(blob_end, perennial.Completed), f'a value {NEAR_LIMIT_MARGIN_BYTES} bytes under the limit: {type(blob_end)}'
        assert blob_end.value.blob == NEAR_LIMIT_BLOB, (len(blob_end.value.blob), len(NEAR_LIMIT_BLOB))
        assert isinstance(blob_end.value, BlobOut)
        await inv.check_workflow_end(app, blob_started.run, perennial.RunEndKind.COMPLETED, blob_end)

        # A text that stores as exactly the limit is accepted; one byte more is refused and writes nothing.
        at_limit = await app.send(prog.text_length, 'a' * (LIMIT - STORED_TEXT_OVERHEAD))
        assert isinstance(at_limit, perennial.Sent), at_limit
        at_limit_end = await app.wait(at_limit.run, max_wait=RUN_BOUND)
        assert at_limit_end == perennial.Completed(LIMIT - STORED_TEXT_OVERHEAD)
        over_send = await app.send(prog.text_length, 'a' * (LIMIT - STORED_TEXT_OVERHEAD + 1))
        assert is_over_registered_limit(over_send), over_send
        over_start = await app.start(prog.blob_relay, BlobIn(blob='a' * LIMIT))
        assert is_over_registered_limit(over_start), over_start

        # A result that stores as exactly the limit is kept (the byte over the limit is the last test below).
        fits = await app.send(prog.inflate_text, LIMIT - STORED_TEXT_OVERHEAD)
        assert isinstance(fits, perennial.Sent), fits
        fits_end = await app.wait(fits.run, max_wait=RUN_BOUND)
        assert isinstance(fits_end, perennial.Completed) and len(fits_end.value) == LIMIT - STORED_TEXT_OVERHEAD, type(fits_end)
        fresh_reads.extend([(at_limit.run, at_limit_end), (fits.run, fits_end), (blob_started.run, blob_end)])
        await check_fresh_app_reads(prog.definitions, scenario.url, fresh_reads)

        # effects_once, bodies_bounded: each step ran once; a refused send or start ran nothing.
        keys = {
            'double_int', 'halve_float', 'exclaim_text', 'negate_flag', 'reverse_numbers', 'bump_table', 'sort_pair',
            'upper_unique', 'verify_contact', 'reject_customer', 'report', 'relay_blob',
            f'age_customer:{FULL.customer_id}', f'age_customer:{SPARSE.customer_id}',
            f'text_length:{LIMIT - STORED_TEXT_OVERHEAD}',
            f'inflate_text:{LIMIT - STORED_TEXT_OVERHEAD}',
        }
        inv.check_effects_once(scenario.url, {'step': keys})
        inv.check_body_starts(scenario.url, {('step', key): 1 for key in keys})
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dat_01_a_task_result_over_the_registered_limit_fails_as_result_too_large(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.records:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        sent = await when_range_open(lambda: app.send(prog.inflate_text, LIMIT - STORED_TEXT_OVERHEAD + 1))
        assert isinstance(sent, perennial.Sent), sent
        ended = await app.wait(sent.run, max_wait=RUN_BOUND)
        assert isinstance(ended, perennial.NotCompleted), f'a result of {LIMIT + 1} stored bytes completed: {type(ended)}'
        assert isinstance(ended.reason, perennial.BuiltInFailure), ended.reason
        assert ended.reason.code is perennial.BuiltInCode.RESULT_TOO_LARGE, ended.reason
