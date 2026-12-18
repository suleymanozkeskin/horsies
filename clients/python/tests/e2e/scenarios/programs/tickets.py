# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-01: support tickets.

Durable function ticket opens a ticket (a task that waits at the gate `open_<ticket>`), then takes four customer
replies in order: each time it waits for the signal CustomerReply of its own match key (the ticket id) and logs the reply
in a task. The log of the fourth reply waits at the gate `last_<ticket>`, so a ticket stays open while the harness sends
more replies. The run returns the transcript: the four reply texts in the order that it took them.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app (locator
`tests.e2e.scenarios.programs.tickets:app_<mode>`).
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

REPLIES_PER_TICKET: Final = 4
REPLY_WINDOW: Final = timedelta(minutes=10)
"""The until bound of each wait for a reply: above the recovery of a killed worker (about two minutes), so that only
a reply ends a wait during the scenario."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=30)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 2


def open_gate(ticket_id: str) -> str:
    return f'open_{ticket_id}'


def last_gate(ticket_id: str) -> str:
    return f'last_{ticket_id}'


@dataclass(frozen=True)
class TicketIn:
    ticket_id: str


@dataclass(frozen=True)
class Opened:
    ticket_id: str


@dataclass(frozen=True)
class LogIn:
    ticket_id: str
    number: int
    text: str


@dataclass(frozen=True)
class Logged:
    ticket_id: str
    number: int


@dataclass(frozen=True)
class Transcript:
    ticket_id: str
    texts: tuple[str, ...]


class NoReply(horsies.Error, code='NO_REPLY'):
    ticket_id: str


@horsies.signal('sig01_customer_reply', buffer_limit=8)
@dataclass(frozen=True)
class CustomerReply(horsies.Signal):
    text: str


def _open_ticket(facts: ledger.AttemptFacts, value: TicketIn) -> horsies.TaskResult[Opened]:
    ledger.record_start('open', value.ticket_id, facts)
    closed = ledger.wait_gate(open_gate(value.ticket_id))
    if closed is not None:
        raise RuntimeError(f'open {value.ticket_id}: the gate {closed.gate} was never opened')
    return horsies.Ok(Opened(ticket_id=value.ticket_id))


def _log_reply(facts: ledger.AttemptFacts, value: LogIn) -> horsies.TaskResult[Logged]:
    key = f'{value.ticket_id}:{value.number}'
    ledger.record_start('log', key, facts)
    if value.number == REPLIES_PER_TICKET:
        closed = ledger.wait_gate(last_gate(value.ticket_id))
        if closed is not None:
            raise RuntimeError(f'log {key}: the gate {closed.gate} was never opened')
    ledger.apply_effect('log_reply', key, facts)
    return horsies.Ok(Logged(ticket_id=value.ticket_id, number=value.number))


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    ticket: horsies.DurableFunction[TicketIn, Transcript, NoReply]
    open_ticket: horsies.Task[TicketIn, Opened, Any]
    log_reply: horsies.Task[LogIn, Logged, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    if mode.blocking:

        @horsies.task('sig01_open_ticket', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def open_ticket(attempt: horsies.Attempt, value: TicketIn) -> horsies.TaskResult[Opened]:
            return _open_ticket(facts_of(attempt), value)

        @horsies.task('sig01_log_reply', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def log_reply(attempt: horsies.Attempt, value: LogIn) -> horsies.TaskResult[Logged]:
            return _log_reply(facts_of(attempt), value)

    else:

        @horsies.task('sig01_open_ticket', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def open_ticket(attempt: horsies.AsyncAttempt, value: TicketIn) -> horsies.TaskResult[Opened]:
            return await asyncio.to_thread(_open_ticket, facts_of(attempt), value)

        @horsies.task('sig01_log_reply', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def log_reply(attempt: horsies.AsyncAttempt, value: LogIn) -> horsies.TaskResult[Logged]:
            return await asyncio.to_thread(_log_reply, facts_of(attempt), value)

    if mode.blocking:

        @horsies.durable_function(
            'sig01_ticket', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(CustomerReply,)
        )
        def ticket(ctx: horsies.WorkflowContext, value: TicketIn) -> horsies.WorkflowResult[Transcript, NoReply]:
            match ctx.run_step(open_ticket, value):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted() as failure:
                    return failure
            texts: list[str] = []
            for number in range(1, REPLIES_PER_TICKET + 1):
                match ctx.wait_first(CustomerReply.arrival(match_key=value.ticket_id), until=REPLY_WINDOW):
                    case horsies.First(horsies.SignalReceived(payload=CustomerReply(text=text))):
                        pass
                    case horsies.TimeReached():
                        return horsies.Err(NoReply(ticket_id=value.ticket_id))
                match ctx.run_step(log_reply, LogIn(ticket_id=value.ticket_id, number=number, text=text)):
                    case horsies.Completed():
                        texts.append(text)
                    case horsies.NotCompleted() as failure:
                        return failure
            return horsies.Ok(Transcript(ticket_id=value.ticket_id, texts=tuple(texts)))

    else:

        @horsies.durable_function(
            'sig01_ticket', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(CustomerReply,)
        )
        async def ticket(
            ctx: horsies.AsyncWorkflowContext, value: TicketIn
        ) -> horsies.WorkflowResult[Transcript, NoReply]:
            match await ctx.run_step(open_ticket, value):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted() as failure:
                    return failure
            texts: list[str] = []
            for number in range(1, REPLIES_PER_TICKET + 1):
                match await ctx.wait_first(CustomerReply.arrival(match_key=value.ticket_id), until=REPLY_WINDOW):
                    case horsies.First(horsies.SignalReceived(payload=CustomerReply(text=text))):
                        pass
                    case horsies.TimeReached():
                        return horsies.Err(NoReply(ticket_id=value.ticket_id))
                match await ctx.run_step(log_reply, LogIn(ticket_id=value.ticket_id, number=number, text=text)):
                    case horsies.Completed():
                        texts.append(text)
                    case horsies.NotCompleted() as failure:
                        return failure
            return horsies.Ok(Transcript(ticket_id=value.ticket_id, texts=tuple(texts)))

    definitions = horsies.Definitions(tasks=(open_ticket, log_reply), workflows=(ticket,))
    return Program(mode=mode, definitions=definitions, ticket=ticket, open_ticket=open_ticket, log_reply=log_reply)


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'sig01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
