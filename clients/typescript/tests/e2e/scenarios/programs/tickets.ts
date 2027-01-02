// Scenario SIG-01: support tickets.
//
// Durable function ticket opens a ticket (a task that waits at the gate `open_<ticket>`), then takes four customer
// replies in order: each time it waits for the signal CustomerReply of its own match key (the ticket id) and logs the
// reply in a task. The log of the fourth reply waits at the gate `last_<ticket>`, so a ticket stays open while the
// harness sends more replies. The run returns the transcript: the four reply texts in the order that it took them.
//
// Durable function takeNotes opens a ticket in the same way, then waits for one note (the signal CustomerNote) for each
// wait of its input, in order, and returns the texts that the waits took.

import {
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  RETENTION,
  executionOf,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const REPLIES_PER_TICKET = 4;

export const REPLY_WINDOW = Duration.minutes(10);

/** The until bound of each wait for a reply: above the recovery of a killed worker, so that only a reply ends a wait
 * during the scenario. */
export const WORKFLOW_DEADLINE = Duration.minutes(30);
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 2;

/** The until bound of each wait for a note. Every note is buffered before the first wait opens, so a wait ends at once;
 * only a wait that takes none of them reaches the bound. */
export const BUFFERED_NOTE_WINDOW = Duration.seconds(5);

export function openGate(ticketId: string): string {
  return `open_${ticketId}`;
}

export function lastGate(ticketId: string): string {
  return `last_${ticketId}`;
}

export const NoReply = defineError("NO_REPLY", h.object({ ticketId: h.string() }));

export const CustomerReply = defineSignal({
  name: "sig01_customer_reply",
  payload: h.object({ text: h.string() }),
  bufferLimit: 8,
  matchKey: "REQUIRED",
});

export const CustomerNote = defineSignal({
  name: "sig01_customer_note",
  payload: h.object({ text: h.string() }),
  bufferLimit: 4,
});

/** The same signal, as another program declares it: with a match key. The engine keeps the two forms apart. */
export const KeyedCustomerNote = defineSignal({
  name: CustomerNote.name,
  payload: h.object({ text: h.string() }),
  bufferLimit: 4,
  matchKey: "REQUIRED",
});

export interface TicketIn {
  readonly ticketId: string;
}

/** One wait for a note: with this match key, or with none. */
export interface NoteWait {
  readonly matchKey?: string | undefined;
}

export interface NotesIn {
  readonly ticketId: string;
  readonly waits: readonly NoteWait[];
}

export interface Notes {
  readonly texts: readonly string[];
}

export interface LogIn {
  readonly ticketId: string;
  readonly number: number;
  readonly text: string;
}

export interface Transcript {
  readonly ticketId: string;
  readonly texts: readonly string[];
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly ticket: DurableFunctionDefinition<TicketIn, Transcript, ReturnType<typeof NoReply>>;
  readonly takeNotes: DurableFunctionDefinition<NotesIn, Notes, ReturnType<typeof NoReply>>;
  readonly openTicket: TaskDefinition<TicketIn, { readonly ticketId: string }, never>;
  readonly logReply: TaskDefinition<LogIn, { readonly ticketId: string; readonly number: number }, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const openTicket = defineTask({
    name: "sig01_open_ticket",
    input: h.object({ ticketId: h.string() }),
    output: h.object({ ticketId: h.string() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const logReply = defineTask({
    name: "sig01_log_reply",
    input: h.object({ ticketId: h.string(), number: h.int(), text: h.string() }),
    output: h.object({ ticketId: h.string(), number: h.int() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const ticket = defineDurableFunction({
    name: "sig01_ticket",
    version: 1,
    input: h.object({ ticketId: h.string() }),
    output: h.object({ ticketId: h.string(), texts: h.array(h.string()) }),
    errors: [NoReply],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [CustomerReply, CustomerNote],
  });

  const takeNotes = defineDurableFunction({
    name: "sig01_take_notes",
    version: 1,
    input: h.object({ ticketId: h.string(), waits: h.array(h.object({ matchKey: h.optional(h.string()) })) }),
    output: h.object({ texts: h.array(h.string()) }),
    errors: [NoReply],
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [CustomerNote, CustomerReply],
  });

  const openBody = implement(openTicket, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("open", value.ticketId, facts);
    const closed = await ledger.waitGate(openGate(value.ticketId));

    if (closed !== undefined) {
      throw new Error(`open ${value.ticketId}: the gate ${closed.gate} was never opened`);
    }

    return ok({ ticketId: value.ticketId });
  });

  const logBody = implement(logReply, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = `${value.ticketId}:${String(value.number)}`;

    await ledger.recordStart("log", key, facts);

    if (value.number === REPLIES_PER_TICKET) {
      const closed = await ledger.waitGate(lastGate(value.ticketId));

      if (closed !== undefined) {
        throw new Error(`log ${key}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect("log_reply", key, facts);

    return ok({ ticketId: value.ticketId, number: value.number });
  });

  const ticketBody = implement(ticket, async (ctx, value) => {
    const opened = await ctx.runStep(openTicket, value);

    if (opened.kind !== "COMPLETED") {
      return opened;
    }

    const texts: string[] = [];

    for (let number = 1; number <= REPLIES_PER_TICKET; number += 1) {
      const first = await ctx.wait(CustomerReply.arrival({ matchKey: value.ticketId }), {
        until: REPLY_WINDOW,
      });

      if (first.kind !== "SIGNAL_RECEIVED") {
        return err(NoReply({ ticketId: value.ticketId }));
      }

      const text = first.payload.text;
      const logged = await ctx.runStep(logReply, { ticketId: value.ticketId, number, text });

      if (logged.kind === "COMPLETED") {
        texts.push(text);
      } else {
        return logged;
      }
    }

    return ok({ ticketId: value.ticketId, texts });
  });

  const takeNotesBody = implement(takeNotes, async (ctx, value) => {
    const opened = await ctx.runStep(openTicket, { ticketId: value.ticketId });

    if (opened.kind !== "COMPLETED") {
      return opened;
    }

    const texts: string[] = [];

    for (const { matchKey } of value.waits) {
      const arrival = matchKey === undefined ? CustomerNote.arrival() : KeyedCustomerNote.arrival({ matchKey });
      const first = await ctx.wait(arrival, { until: BUFFERED_NOTE_WINDOW });

      if (first.kind !== "SIGNAL_RECEIVED") {
        return err(NoReply({ ticketId: value.ticketId }));
      }

      texts.push(first.payload.text);
    }

    return ok({ texts });
  });

  const definitions = scenarioDefinitions({
    tasks: [openBody, logBody],
    workflows: [ticketBody, takeNotesBody],
  });

  const result: Program = {
    mode,
    definitions,
    ticket,
    takeNotes,
    openTicket,
    logReply,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `sig01-${mode}`;
}
