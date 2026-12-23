# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-01: support tickets.

Durable function ticket opens a ticket (a task that waits at the gate `open_<ticket>`), then takes four customer
replies in order: each time it waits for the signal CustomerReply of its own match key (the ticket id) and logs the reply
in a task. The log of the fourth reply waits at the gate `last_<ticket>`, so a ticket stays open while the harness sends
more replies. The run returns the transcript: the four reply texts in the order that it took them.

Durable function take_notes opens a ticket in the same way, then waits for one note (the signal CustomerNote) for each
match key of its input, in order, and returns the texts that the waits took.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app (locator
`tests.e2e.scenarios.programs.tickets:app_<mode>`).
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, cast

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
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
BUFFERED_NOTE_WINDOW: Final = timedelta(seconds=5)
"""The until bound of each wait for a note. Every note is buffered before the first wait opens, so a wait ends at once;
only a wait that takes none of them reaches the bound."""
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


@horsies.signal('sig01_customer_reply', buffer_limit=8, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class CustomerReply(horsies.Signal):
    text: str


@horsies.signal('sig01_customer_note', buffer_limit=4)
@dataclass(frozen=True)
class CustomerNote(horsies.Signal):
    text: str


@horsies.signal('sig01_customer_note', buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class KeyedCustomerNote(CustomerNote):
    """The same signal, as another program declares it: with a match key. The engine keeps the two forms apart."""


def note_arrival(match_key: str | None) -> horsies.SignalArrival[horsies.SignalReceived[CustomerNote]]:
    """The wait for a note with this match key, or for a note with none."""
    if match_key is None:
        return CustomerNote.arrival()
    # SAFETY: a `KeyedCustomerNote` is a `CustomerNote`, and the wait only gives the payload to its reader.
    return cast('horsies.SignalArrival[horsies.SignalReceived[CustomerNote]]', KeyedCustomerNote.arrival(match_key=match_key))


@dataclass(frozen=True)
class NotesIn:
    ticket_id: str
    match_keys: tuple[str | None, ...]
    """The match key of each wait for a note, in order; None: a wait with no match key."""


@dataclass(frozen=True)
class Notes:
    texts: tuple[str, ...]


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
    take_notes: horsies.DurableFunction[NotesIn, Notes, NoReply]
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
            'sig01_ticket', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
            signals=(CustomerReply, CustomerNote),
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

        @horsies.durable_function(
            'sig01_take_notes', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
            signals=(CustomerNote, CustomerReply),
        )
        def take_notes(ctx: horsies.WorkflowContext, value: NotesIn) -> horsies.WorkflowResult[Notes, NoReply]:
            match ctx.run_step(open_ticket, TicketIn(ticket_id=value.ticket_id)):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted() as failure:
                    return failure
            texts: list[str] = []
            for match_key in value.match_keys:
                match ctx.wait_first(note_arrival(match_key), until=BUFFERED_NOTE_WINDOW):
                    case horsies.First(horsies.SignalReceived(payload=CustomerNote(text=text))):
                        texts.append(text)
                    case horsies.TimeReached():
                        return horsies.Err(NoReply(ticket_id=value.ticket_id))
            return horsies.Ok(Notes(texts=tuple(texts)))

    else:

        @horsies.durable_function(
            'sig01_ticket', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
            signals=(CustomerReply, CustomerNote),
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

        @horsies.durable_function(
            'sig01_take_notes', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
            signals=(CustomerNote, CustomerReply),
        )
        async def take_notes(
            ctx: horsies.AsyncWorkflowContext, value: NotesIn
        ) -> horsies.WorkflowResult[Notes, NoReply]:
            match await ctx.run_step(open_ticket, TicketIn(ticket_id=value.ticket_id)):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted() as failure:
                    return failure
            texts: list[str] = []
            for match_key in value.match_keys:
                match await ctx.wait_first(note_arrival(match_key), until=BUFFERED_NOTE_WINDOW):
                    case horsies.First(horsies.SignalReceived(payload=CustomerNote(text=text))):
                        texts.append(text)
                    case horsies.TimeReached():
                        return horsies.Err(NoReply(ticket_id=value.ticket_id))
            return horsies.Ok(Notes(texts=tuple(texts)))

    definitions = horsies.Definitions(tasks=(open_ticket, log_reply), workflows=(ticket, take_notes))
    return Program(
        mode=mode, definitions=definitions, ticket=ticket, take_notes=take_notes,
        open_ticket=open_ticket, log_reply=log_reply,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'sig01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
