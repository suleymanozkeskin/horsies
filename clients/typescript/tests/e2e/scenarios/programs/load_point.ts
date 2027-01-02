// Scenario DUR-07: the wait_all load point.
//
// Durable function `load_point` starts one queued step `member` per member (1,000), waits on all of them with
// `waitAllList`, and returns every member outcome in order. Each member body records its start, waits at the gate
// `load_point_hold`, and applies its effect once. A member whose input sets `finish` also waits at the gate
// `load_point_finish` after the hold gate: the two-worker kill variant holds all but one member at that second gate
// after the first member ended, kills one worker while they wait, and then opens the gate.
//
// The worker has one shared async process with one seat per member, so all 1,000 bodies run at once. Each worker child
// polls the gates with one database connection and limits the ledger connections of its bodies with `DB_SLOTS`: the
// scenario stays far below the server's 300 connections.

import { performance } from "node:perf_hooks";

import { Client } from "pg";

import {
  Retry,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type Pending,
  RunDeadline,
  type TaskDefinition,
  type WorkflowContext,
} from "../../../../perennial/src/index.ts";
import type { StepOutcome } from "../../../../perennial/src/sets.ts";

import { WORKFLOW_POLICY_LINGER_SECONDS } from "../../../../perennial/src/_catalog/defaults.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  factsOf,
  scenarioDefinitions,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";

export const MEMBER_COUNT = 1_000;
/** The member count that the wait_all wake promise names. */

export const WAKE_UP_LINGER_MS = WORKFLOW_POLICY_LINGER_SECONDS * 1_000;
/** How long a wake-up of the run keeps its claim after the last member end while members are in flight: the default,
 * which the worker of this program uses. */

export const HOLD_GATE = "load_point_hold";
/** The gate that every member stands at once the run started all of them. */

export const FINISH_GATE = "load_point_finish";
/** The second gate of the kill variant: the members other than the first one wait here while the kill lands. */

export const SEGMENT_STEPS = 2_000;
/** Steps per segment: 1,000 member steps and the one wait_all step fit in one segment. The default 1,000 would roll the
 * segment at the wait and add wake-ups that belong to the segment roll, not to the wait. */

export const SEATS = MEMBER_COUNT;
/** Seats of the one shared async process: one per member, so every member runs at once. */

export const DB_SLOTS = 16;
/** Bodies of one worker process that may hold a ledger connection at once. Named after the measured peak connections
 * of the scenario (see the report); it keeps the load point below the server maximum of 300 connections. */

export const MEMBER_ATTEMPTS = 3;
/** Attempts of a member body: one, plus a retry for each of two possible worker losses. */

export interface MemberIn {
  readonly index: number;
  readonly finish: boolean;
}

export interface Member {
  readonly index: number;
}

export interface LoadIn {
  readonly members: number;
  readonly finish: boolean;
}

export interface LoadDone {
  readonly count: number;
  readonly members: readonly number[];
}

/** A FIFO permit pool: at most `limit` bodies of the process hold a ledger connection at once. */
class SlotPool {
  private readonly waiters: (() => void)[] = [];
  private active = 0;
  private readonly limit: number;

  constructor(limit: number) {
    this.limit = limit;
  }

  async use<T>(work: () => Promise<T>): Promise<T> {
    if (this.active >= this.limit) {
      await new Promise<void>((resolve) => {
        this.waiters.push(resolve);
      });
    } else {
      this.active += 1;
    }

    try {
      return await work();
    } finally {
      const next = this.waiters.shift();

      if (next !== undefined) {
        next();
      } else {
        this.active -= 1;
      }
    }
  }
}

const dbSlots = new SlotPool(DB_SLOTS);
const gatePromises = new Map<string, Promise<void>>();

/** Wait until the harness opens `gate`. One poller connection per worker process serves every member at the gate. */
async function waitGate(gate: string): Promise<void> {
  const existing = gatePromises.get(gate);

  if (existing !== undefined) {
    return await existing;
  }

  const watching = (async (): Promise<void> => {
    const url = process.env[ledger.DATABASE_URL_VARIABLE];

    if (url === undefined || url.length === 0) {
      throw new Error(`ledger: ${ledger.DATABASE_URL_VARIABLE} is not set in this process (the harness sets it)`);
    }

    const client = new Client({ connectionString: url });

    await client.connect();

    const deadline = performance.now() + ledger.GATE_BOUND_MS;

    try {
      while (performance.now() < deadline) {
        const found = await client.query("SELECT 1 FROM e2e_gates WHERE gate = $1", [gate]);

        if (found.rows.length > 0) {
          return;
        }

        await new Promise<void>((resolve) => {
          setTimeout(resolve, ledger.GATE_POLL_MS);
        });
      }

      throw new Error(`the gate ${gate} was never opened within ${String(ledger.GATE_BOUND_MS)} ms`);
    } finally {
      await client.end();
    }
  })();

  gatePromises.set(gate, watching);

  return await watching;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly loadPoint: DurableFunctionDefinition<LoadIn, LoadDone, never>;
  readonly member: TaskDefinition<MemberIn, Member, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = mode === "shared_thread" ? "SHARED_THREAD" : "SHARED_ASYNC";

  const member = defineTask({
    name: "dur07_member",
    input: h.object({ index: h.int(), finish: h.bool() }),
    output: h.object({ index: h.int() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.fixed({ maxAttempts: MEMBER_ATTEMPTS, delay: RETRY_DELAY, on: [...LOSS_CODES] }),
    retention: RETENTION,
  });

  const loadPoint = defineDurableFunction({
    name: "dur07_load_point",
    version: 1,
    input: h.object({ members: h.int(), finish: h.bool() }),
    output: h.object({ count: h.int(), members: h.array(h.int()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    maxStepsPerSegment: SEGMENT_STEPS,
    retention: RETENTION,
  });

  const memberBody = implement(member, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = String(value.index);

    await dbSlots.use(() => ledger.recordStart("member", key, facts));
    await waitGate(HOLD_GATE);

    if (value.finish) {
      await waitGate(FINISH_GATE);
    }

    await dbSlots.use(() => ledger.applyEffect("member", key, facts));

    return ok({ index: value.index });
  });

  const loadPointBody = implement(loadPoint, async (ctx: WorkflowContext, value) => {
    const pending: Pending<StepOutcome<Member, never>>[] = [];

    for (let index = 0; index < value.members; index += 1) {
      pending.push(await ctx.startStep(member, { index, finish: value.finish && index !== 0 }));
    }

    const outcomes = await ctx.waitAllList(pending);
    const members: number[] = [];

    for (const outcome of outcomes) {
      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }

      members.push(outcome.value.index);
    }

    return ok({ count: outcomes.length, members });
  });

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: [memberBody], workflows: [loadPointBody] }),
    loadPoint,
    member,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { sharedSeats: SEATS };
}

export function workerName(mode: Mode): string {
  return `dur07-${mode}`;
}
