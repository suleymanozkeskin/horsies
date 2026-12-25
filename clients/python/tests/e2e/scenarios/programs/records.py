# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DAT-01: customer records through every edge.

`customer_import` (a graph) has two child durable nodes and a report task:
- `echo` runs the durable `echo_all`, which runs eleven task steps. Each step takes one value of a kind and returns
  a changed value of the same kind: an int, a float, a str, a bool, a list, a dict, a tuple, a frozenset, a pydantic
  model, and a customer record (a dataclass with every scalar kind, an enum, a nested dataclass tuple, a nested
  pydantic model, and fields with defaults), once with every field given and once with the defaulted fields left out.
- `reject` runs the durable `reject_flow`, whose step returns the declared error `DataRejected` with nested data;
  the durable returns it, and the graph node reads it.
- `report` is a task that takes the value of `echo` and the outcome of `reject`.

`blob_relay` (a graph) passes a value of the registered limit minus 1 KiB from the caller through a child durable to
a step and back. `text_length` and `inflate_text` are the tasks that the caller sends directly to meet the limit.

The workers register `STORED_VALUE_LIMIT_BYTES` as the cluster limit.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.records:app_shared_async`).
"""

from __future__ import annotations

import enum
import functools
import uuid
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Final, cast

from pydantic import BaseModel

import horsies

import horsies.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

STORED_VALUE_LIMIT_BYTES: Final = 64 * 1024
"""The registered limit of the scenario. The setting allows 1 KiB to 256 MiB; 64 KiB is far above every record of the
scenario (about 2 KiB) and small enough that a value near the limit is a few tens of KiB."""
NEAR_LIMIT_MARGIN_BYTES: Final = 1024
"""The catalog entry: the near-limit value is the limit minus 1 KiB."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
SEATS: Final = 8


class Tier(enum.Enum):
    GOLD = 'gold'
    SILVER = 'silver'


class Rank(enum.Enum):
    LOW = 1
    HIGH = 2


class Channel(enum.Enum):
    PHONE = 'phone'
    MAIL = 'mail'


@dataclass(frozen=True)
class Address:
    street: str
    city: str
    postcode: str = '00000'


class Contact(BaseModel):
    email: str
    phone: str | None = None
    verified: bool = False
    labels: list[str] = []


@dataclass(frozen=True)
class Interaction:
    at: datetime
    channel: Channel
    note: str = ''


@dataclass(frozen=True)
class Customer:
    customer_id: uuid.UUID
    name: str
    age: int
    balance: Decimal
    credit: float
    active: bool
    tier: Tier
    rank: Rank
    joined: datetime
    birthday: date
    call_window: time
    grace: timedelta
    avatar: bytes
    tags: list[str]
    scores: tuple[int, ...]
    labels: frozenset[str]
    attributes: dict[str, int]
    addresses: tuple[Address, ...]
    contact: Contact
    history: tuple[Interaction, ...]
    nickname: str | None = None
    notes: str = ''
    limit_override: int | None = None


@dataclass(frozen=True)
class EchoIn:
    number: int
    ratio: float
    text: str
    flag: bool
    numbers: list[int]
    table: dict[str, int]
    pair: tuple[int, ...]
    unique: frozenset[str]
    contact: Contact
    customer_full: Customer
    customer_sparse: Customer


@dataclass(frozen=True)
class EchoOut:
    number: int
    ratio: float
    text: str
    flag: bool
    numbers: list[int]
    table: dict[str, int]
    pair: tuple[int, ...]
    unique: frozenset[str]
    contact: Contact
    customer_full: Customer
    customer_sparse: Customer


@dataclass(frozen=True)
class Violation:
    field: str
    limit: Decimal
    seen_at: datetime


class DataRejected(horsies.Error, code='DATA_REJECTED'):
    customer_id: uuid.UUID
    tier: Tier
    violations: tuple[Violation, ...]
    context: dict[str, list[int]]
    contact: Contact
    checked_at: datetime


class UnexpectedOutcome(horsies.Error, code='UNEXPECTED_OUTCOME'):
    seen: str


@dataclass(frozen=True)
class Cleared:
    customer_id: uuid.UUID


@dataclass(frozen=True)
class RejectIn:
    customer: Customer


@dataclass(frozen=True)
class ImportIn:
    echo: EchoIn
    reject: RejectIn


@dataclass(frozen=True)
class ReportIn:
    echoed: EchoOut
    rejection: horsies.sets.NodeOutcome[Cleared, DataRejected]


@dataclass(frozen=True)
class ReportOut:
    echoed: EchoOut
    rejection: DataRejected


@dataclass(frozen=True)
class BlobIn:
    blob: str


@dataclass(frozen=True)
class BlobOut:
    blob: str


# The expected changes of the steps, written once as data so that the scenario test can state the specification of
# each step without calling the program: see tests/e2e/scenarios/test_data.py.
STEP_INCREMENT_CENTS: Final = Decimal('0.10')
STEP_GRACE: Final = timedelta(hours=1)
STEP_AGE_YEARS: Final = 1
STEP_JOINED_SHIFT: Final = timedelta(days=1)
SEEN_TAG: Final = 'seen'
SEEN_NOTE: Final = 'aged'
SEEN_AT: Final = datetime(2026, 12, 18, 9, 30, tzinfo=timezone.utc)
REJECT_FIELD: Final = 'balance'
REJECT_LIMIT: Final = Decimal('1000.50')
REJECT_CHECKED_AT: Final = datetime(2026, 12, 18, 11, 45, 30, 123456, tzinfo=timezone.utc)


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    customer_import: horsies.Graph[ImportIn, ReportOut]
    blob_relay: horsies.Graph[BlobIn, BlobOut]
    echo_all: horsies.DurableFunction[EchoIn, EchoOut, Any]
    reject_flow: horsies.DurableFunction[RejectIn, Cleared, DataRejected]
    reject_customer: horsies.Task[Customer, Cleared, DataRejected]
    text_length: horsies.Task[str, int, Any]
    inflate_text: horsies.Task[int, str, Any]
    report_task: horsies.Task[ReportIn, ReportOut, Any]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    async def begin(attempt: horsies.AsyncAttempt, key: str) -> None:
        await ledger.record_start_async('step', key, facts_of(attempt))
        await ledger.apply_effect_async('step', key, facts_of(attempt))

    @horsies.task('dat01_double_int', execution=execution, timeout=BODY_TIMEOUT)
    async def double_int(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
        await begin(attempt, 'double_int')
        return horsies.Ok(value * 2)

    @horsies.task('dat01_halve_float', execution=execution, timeout=BODY_TIMEOUT)
    async def halve_float(attempt: horsies.AsyncAttempt, value: float) -> horsies.TaskResult[float]:
        await begin(attempt, 'halve_float')
        return horsies.Ok(value / 2)

    @horsies.task('dat01_exclaim_text', execution=execution, timeout=BODY_TIMEOUT)
    async def exclaim_text(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
        await begin(attempt, 'exclaim_text')
        return horsies.Ok(f'{value}!')

    @horsies.task('dat01_negate_flag', execution=execution, timeout=BODY_TIMEOUT)
    async def negate_flag(attempt: horsies.AsyncAttempt, value: bool) -> horsies.TaskResult[bool]:
        await begin(attempt, 'negate_flag')
        return horsies.Ok(not value)

    @horsies.task('dat01_reverse_numbers', execution=execution, timeout=BODY_TIMEOUT)
    async def reverse_numbers(attempt: horsies.AsyncAttempt, value: list[int]) -> horsies.TaskResult[list[int]]:
        await begin(attempt, 'reverse_numbers')
        return horsies.Ok(list(reversed(value)))

    @horsies.task('dat01_bump_table', execution=execution, timeout=BODY_TIMEOUT)
    async def bump_table(attempt: horsies.AsyncAttempt, value: dict[str, int]) -> horsies.TaskResult[dict[str, int]]:
        await begin(attempt, 'bump_table')
        return horsies.Ok({key: count + 1 for key, count in value.items()})

    @horsies.task('dat01_sort_pair', execution=execution, timeout=BODY_TIMEOUT)
    async def sort_pair(attempt: horsies.AsyncAttempt, value: tuple[int, ...]) -> horsies.TaskResult[tuple[int, ...]]:
        await begin(attempt, 'sort_pair')
        return horsies.Ok(tuple(sorted(value)))

    @horsies.task('dat01_upper_unique', execution=execution, timeout=BODY_TIMEOUT)
    async def upper_unique(attempt: horsies.AsyncAttempt, value: frozenset[str]) -> horsies.TaskResult[frozenset[str]]:
        await begin(attempt, 'upper_unique')
        return horsies.Ok(frozenset(item.upper() for item in value))

    @horsies.task('dat01_verify_contact', execution=execution, timeout=BODY_TIMEOUT)
    async def verify_contact(attempt: horsies.AsyncAttempt, value: Contact) -> horsies.TaskResult[Contact]:
        await begin(attempt, 'verify_contact')
        return horsies.Ok(value.model_copy(update={'verified': True, 'labels': [*value.labels, SEEN_TAG]}))

    @horsies.task('dat01_age_customer', execution=execution, timeout=BODY_TIMEOUT)
    async def age_customer(attempt: horsies.AsyncAttempt, value: Customer) -> horsies.TaskResult[Customer]:
        await begin(attempt, f'age_customer:{value.customer_id}')
        return horsies.Ok(
            replace(
                value,
                age=value.age + STEP_AGE_YEARS,
                balance=value.balance + STEP_INCREMENT_CENTS,
                joined=value.joined + STEP_JOINED_SHIFT,
                grace=value.grace + STEP_GRACE,
                tags=[*value.tags, SEEN_TAG],
                history=(*value.history, Interaction(at=SEEN_AT, channel=Channel.MAIL)),
                notes=f'{value.notes}{SEEN_NOTE}',
            )
        )

    @horsies.task('dat01_reject_customer', execution=execution, timeout=BODY_TIMEOUT)
    async def reject_customer(attempt: horsies.AsyncAttempt, value: Customer) -> horsies.TaskResult[Cleared, DataRejected]:
        await begin(attempt, 'reject_customer')
        return horsies.Err(
            DataRejected(
                customer_id=value.customer_id,
                tier=value.tier,
                violations=(
                    Violation(field=REJECT_FIELD, limit=REJECT_LIMIT, seen_at=REJECT_CHECKED_AT),
                    Violation(field='age', limit=Decimal(value.age), seen_at=REJECT_CHECKED_AT),
                ),
                context={'scores': list(value.scores), 'empty': []},
                contact=value.contact,
                checked_at=REJECT_CHECKED_AT,
            )
        )

    @horsies.task('dat01_report', execution=execution, timeout=BODY_TIMEOUT)
    async def report(attempt: horsies.AsyncAttempt, value: ReportIn) -> horsies.TaskResult[ReportOut, UnexpectedOutcome]:
        await begin(attempt, 'report')
        match value.rejection:
            case DataRejected() as rejected:
                return horsies.Ok(ReportOut(echoed=value.echoed, rejection=rejected))
            case other:
                return horsies.Err(UnexpectedOutcome(seen=type(other).__name__))

    @horsies.task('dat01_relay_blob', execution=execution, timeout=BODY_TIMEOUT)
    async def relay_blob(attempt: horsies.AsyncAttempt, value: BlobIn) -> horsies.TaskResult[BlobOut]:
        await begin(attempt, 'relay_blob')
        return horsies.Ok(BlobOut(blob=value.blob))

    @horsies.task('dat01_text_length', execution=execution, timeout=BODY_TIMEOUT)
    async def text_length(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[int]:
        await begin(attempt, f'text_length:{len(value)}')
        return horsies.Ok(len(value))

    @horsies.task('dat01_inflate_text', execution=execution, timeout=BODY_TIMEOUT)
    async def inflate_text(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[str]:
        await begin(attempt, f'inflate_text:{value}')
        return horsies.Ok('a' * value)

    steps = (
        double_int, halve_float, exclaim_text, negate_flag, reverse_numbers, bump_table, sort_pair, upper_unique,
        verify_contact, age_customer, reject_customer, report, relay_blob,
    )

    @horsies.durable_function('dat01_echo_all', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, other_targets=steps)
    async def echo_all(ctx: horsies.AsyncWorkflowContext, value: EchoIn) -> horsies.WorkflowResult[EchoOut]:
        calls: tuple[tuple[Any, object], ...] = (
            (double_int, value.number), (halve_float, value.ratio), (exclaim_text, value.text),
            (negate_flag, value.flag), (reverse_numbers, value.numbers), (bump_table, value.table),
            (sort_pair, value.pair), (upper_unique, value.unique), (verify_contact, value.contact),
            (age_customer, value.customer_full), (age_customer, value.customer_sparse),
        )
        results: list[Any] = []
        for task, item in calls:
            step = await ctx.run_step(
                # SAFETY: each call pairs its task with an input of that task's type; the list holds tasks of different types
                cast('Any', task), cast('Any', item),
                among=(
                    double_int, halve_float, exclaim_text, negate_flag, reverse_numbers, bump_table, sort_pair, upper_unique,
                    verify_contact, age_customer,
                ),
            )
            match step:
                case horsies.Completed(done):
                    results.append(done)
                case horsies.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected step outcome: {other!r}')
        number, ratio, text, flag, numbers, table, pair, unique, contact, full, sparse = results
        return horsies.Ok(
            EchoOut(
                number=number, ratio=ratio, text=text, flag=flag, numbers=numbers, table=table, pair=pair,
                unique=unique, contact=contact, customer_full=full, customer_sparse=sparse,
            )
        )

    @horsies.durable_function('dat01_reject_flow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, other_targets=steps)
    async def reject_flow(ctx: horsies.AsyncWorkflowContext, value: RejectIn) -> horsies.WorkflowResult[Cleared, DataRejected]:
        match await ctx.run_step(reject_customer, value.customer):
            case horsies.Completed(cleared):
                return horsies.Ok(cleared)
            case DataRejected() as rejected:
                return horsies.Err(rejected)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.durable_function('dat01_blob_session', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, other_targets=steps)
    async def blob_session(ctx: horsies.AsyncWorkflowContext, value: BlobIn) -> horsies.WorkflowResult[BlobOut]:
        match await ctx.run_step(relay_blob, value):
            case horsies.Completed(out):
                return horsies.Ok(out)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.graph(
        'dat01_customer_import', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(_check_import(),),
    )
    def customer_import(g: horsies.GraphBuilder, value: ImportIn) -> horsies.GraphEnd[ReportOut]:
        echo = g.child('echo', echo_all, value.echo)
        reject = g.child('reject', reject_flow, value.reject)
        done = g.task(
            'report', report, ReportIn(echoed=echo.value(), rejection=reject.outcome()),
            waits_for=horsies.AllOf(echo, reject.ended()),
        )
        return g.end(output=done, completes_when=horsies.AllOf(done))

    @horsies.graph(
        'dat01_blob_relay', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(BlobIn(blob='check'),),
    )
    def blob_relay(g: horsies.GraphBuilder, value: BlobIn) -> horsies.GraphEnd[BlobOut]:
        relay = g.child('relay', blob_session, value)
        return g.end(output=relay, completes_when=horsies.AllOf(relay))

    definitions = horsies.Definitions(
        tasks=(*steps, text_length, inflate_text),
        workflows=(echo_all, reject_flow, blob_session, customer_import, blob_relay),
        cluster=horsies.Cluster(stored_value_limit_bytes=STORED_VALUE_LIMIT_BYTES),
    )
    return Program(
        definitions=definitions, customer_import=customer_import, blob_relay=blob_relay, echo_all=echo_all,
        reject_flow=reject_flow, reject_customer=reject_customer, text_length=text_length, inflate_text=inflate_text,
        report_task=report,
    )


def _check_import() -> ImportIn:
    """The input that `horsies check` builds the graph with: any valid value."""
    customer = Customer(
        customer_id=uuid.UUID(int=1), name='check', age=1, balance=Decimal('1'), credit=1.0, active=True, tier=Tier.GOLD,
        rank=Rank.LOW, joined=SEEN_AT, birthday=date(2000, 1, 1), call_window=time(9), grace=timedelta(0), avatar=b'',
        tags=[], scores=(), labels=frozenset(), attributes={}, addresses=(), contact=Contact(email='c@example.test'),
        history=(),
    )
    echo = EchoIn(
        number=1, ratio=1.0, text='check', flag=True, numbers=[], table={}, pair=(), unique=frozenset(),
        contact=Contact(email='c@example.test'), customer_full=customer, customer_sparse=customer,
    )
    return ImportIn(echo=echo, reject=RejectIn(customer=customer))


def _app() -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'dat01-shared-async',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=SEATS, max_drain_time=MAX_DRAIN_TIME),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )
    return worker_app(program().definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == 'app_shared_async':
        return _app()
    raise AttributeError(name)
