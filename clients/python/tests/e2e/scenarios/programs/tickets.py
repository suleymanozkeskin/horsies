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

import perennial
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


class NoReply(perennial.Error, code='NO_REPLY'):
    ticket_id: str


@perennial.signal('sig01_customer_reply', buffer_limit=8, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class CustomerReply(perennial.Signal):
    text: str


@perennial.signal('sig01_customer_note', buffer_limit=4)
@dataclass(frozen=True)
class CustomerNote(perennial.Signal):
    text: str


@perennial.signal('sig01_customer_note', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class KeyedCustomerNote(CustomerNote):
    """The same signal, as another program declares it: with a match key. The engine keeps the two forms apart."""


def note_arrival(match_key: str | None) -> perennial.SignalArrival[perennial.SignalReceived[CustomerNote]]:
    """The wait for a note with this match key, or for a note with none."""
    if match_key is None:
        return CustomerNote.arrival()
    # SAFETY: a `KeyedCustomerNote` is a `CustomerNote`, and the wait only gives the payload to its reader.
    return cast('perennial.SignalArrival[perennial.SignalReceived[CustomerNote]]', KeyedCustomerNote.arrival(match_key=match_key))


@dataclass(frozen=True)
class NotesIn:
    ticket_id: str
    match_keys: tuple[str | None, ...]
    """The match key of each wait for a note, in order; None: a wait with no match key."""


@dataclass(frozen=True)
class Notes:
    texts: tuple[str, ...]


def _open_ticket(facts: ledger.AttemptFacts, value: TicketIn) -> perennial.TaskResult[Opened]:
    ledger.record_start('open', value.ticket_id, facts)
    closed = ledger.wait_gate(open_gate(value.ticket_id))
    if closed is not None:
        raise RuntimeError(f'open {value.ticket_id}: the gate {closed.gate} was never opened')
    return perennial.Ok(Opened(ticket_id=value.ticket_id))


def _log_reply(facts: ledger.AttemptFacts, value: LogIn) -> perennial.TaskResult[Logged]:
    key = f'{value.ticket_id}:{value.number}'
    ledger.record_start('log', key, facts)
    if value.number == REPLIES_PER_TICKET:
        closed = ledger.wait_gate(last_gate(value.ticket_id))
        if closed is not None:
            raise RuntimeError(f'log {key}: the gate {closed.gate} was never opened')
    ledger.apply_effect('log_reply', key, facts)
    return perennial.Ok(Logged(ticket_id=value.ticket_id, number=value.number))


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    ticket: perennial.DurableFunction[TicketIn, Transcript, NoReply]
    take_notes: perennial.DurableFunction[NotesIn, Notes, NoReply]
    open_ticket: perennial.Task[TicketIn, Opened, Any]
    log_reply: perennial.Task[LogIn, Logged, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    if mode.blocking:

        @perennial.task('sig01_open_ticket', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def open_ticket(attempt: perennial.Attempt, value: TicketIn) -> perennial.TaskResult[Opened]:
            return _open_ticket(facts_of(attempt), value)

        @perennial.task('sig01_log_reply', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def log_reply(attempt: perennial.Attempt, value: LogIn) -> perennial.TaskResult[Logged]:
            return _log_reply(facts_of(attempt), value)

    else:

        @perennial.task('sig01_open_ticket', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def open_ticket(attempt: perennial.AsyncAttempt, value: TicketIn) -> perennial.TaskResult[Opened]:
            return await asyncio.to_thread(_open_ticket, facts_of(attempt), value)

        @perennial.task('sig01_log_reply', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def log_reply(attempt: perennial.AsyncAttempt, value: LogIn) -> perennial.TaskResult[Logged]:
            return await asyncio.to_thread(_log_reply, facts_of(attempt), value)

    if mode.blocking:

        @perennial.durable_function(
            'sig01_ticket', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            signals=(CustomerReply, CustomerNote),
        )
        def ticket(ctx: perennial.WorkflowContext, value: TicketIn) -> perennial.WorkflowResult[Transcript, NoReply]:
            match ctx.run_step(open_ticket, value):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            texts: list[str] = []
            for number in range(1, REPLIES_PER_TICKET + 1):
                match ctx.wait(CustomerReply.arrival(match_key=value.ticket_id), until=REPLY_WINDOW):
                    case perennial.SignalReceived(payload=CustomerReply(text=text)):
                        pass
                    case perennial.TimeReached():
                        return perennial.Err(NoReply(ticket_id=value.ticket_id))
                match ctx.run_step(log_reply, LogIn(ticket_id=value.ticket_id, number=number, text=text)):
                    case perennial.Completed():
                        texts.append(text)
                    case perennial.NotCompleted() as failure:
                        return failure
            return perennial.Ok(Transcript(ticket_id=value.ticket_id, texts=tuple(texts)))

        @perennial.durable_function(
            'sig01_take_notes', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            signals=(CustomerNote, CustomerReply),
        )
        def take_notes(ctx: perennial.WorkflowContext, value: NotesIn) -> perennial.WorkflowResult[Notes, NoReply]:
            match ctx.run_step(open_ticket, TicketIn(ticket_id=value.ticket_id)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            texts: list[str] = []
            for match_key in value.match_keys:
                match ctx.wait(note_arrival(match_key), until=BUFFERED_NOTE_WINDOW):
                    case perennial.SignalReceived(payload=CustomerNote(text=text)):
                        texts.append(text)
                    case perennial.TimeReached():
                        return perennial.Err(NoReply(ticket_id=value.ticket_id))
            return perennial.Ok(Notes(texts=tuple(texts)))

    else:

        @perennial.durable_function(
            'sig01_ticket', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            signals=(CustomerReply, CustomerNote),
        )
        async def ticket(
            ctx: perennial.AsyncWorkflowContext, value: TicketIn
        ) -> perennial.WorkflowResult[Transcript, NoReply]:
            match await ctx.run_step(open_ticket, value):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            texts: list[str] = []
            for number in range(1, REPLIES_PER_TICKET + 1):
                match await ctx.wait(CustomerReply.arrival(match_key=value.ticket_id), until=REPLY_WINDOW):
                    case perennial.SignalReceived(payload=CustomerReply(text=text)):
                        pass
                    case perennial.TimeReached():
                        return perennial.Err(NoReply(ticket_id=value.ticket_id))
                match await ctx.run_step(log_reply, LogIn(ticket_id=value.ticket_id, number=number, text=text)):
                    case perennial.Completed():
                        texts.append(text)
                    case perennial.NotCompleted() as failure:
                        return failure
            return perennial.Ok(Transcript(ticket_id=value.ticket_id, texts=tuple(texts)))

        @perennial.durable_function(
            'sig01_take_notes', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            signals=(CustomerNote, CustomerReply),
        )
        async def take_notes(
            ctx: perennial.AsyncWorkflowContext, value: NotesIn
        ) -> perennial.WorkflowResult[Notes, NoReply]:
            match await ctx.run_step(open_ticket, TicketIn(ticket_id=value.ticket_id)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            texts: list[str] = []
            for match_key in value.match_keys:
                match await ctx.wait(note_arrival(match_key), until=BUFFERED_NOTE_WINDOW):
                    case perennial.SignalReceived(payload=CustomerNote(text=text)):
                        texts.append(text)
                    case perennial.TimeReached():
                        return perennial.Err(NoReply(ticket_id=value.ticket_id))
            return perennial.Ok(Notes(texts=tuple(texts)))

    definitions = perennial.Definitions(tasks=(open_ticket, log_reply), workflows=(ticket, take_notes))
    return Program(
        mode=mode, definitions=definitions, ticket=ticket, take_notes=take_notes,
        open_ticket=open_ticket, log_reply=log_reply,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'sig01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
