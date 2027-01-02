// Scenario DUR-03, the places of a per-creating-run limit: which waiting member gets a place, and what wakes the creating
// run.
//
// The durable function `startMembers` starts `MEMBERS` steps of the task `member`, in the order of their numbers, and waits
// for all of them. The run limit `dur03_member_places` gives `PLACES` places to the members of one creating run; the others
// wait. Each member stands at a gate of its own, `dur03_member:<number>`, so a scenario ends one member at a time.
//
// The worker has a seat for every member, so only the limit holds a member back. The members run on isolated seats and the
// wake-ups on shared async seats.

import {
  Retry,
  RunDeadline,
  RunLimit,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type Pending,
  type TaskDefinition,
  type Worker,
} from "../../../../perennial/src/index.ts";
import type { StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  MAX_DRAIN_TIME,
  RETENTION,
  SHUTDOWN_WAIT_LIMIT,
  WAKE_UP_CRASH_LIMIT,
  WORKFLOW_DEADLINE,
  factsOf,
  scenarioDefinitions,
} from "./common.ts";

export const LIMIT_NAME = "dur03_member_places";
export const PLACES = 3;
export const MEMBERS = 8;

export const LIMIT = RunLimit(LIMIT_NAME, { initialMaxOpen: PLACES, whenFull: "WAIT" });

export function memberGate(number: number): string {
  return `dur03_member:${String(number)}`;
}

export interface MemberIn {
  readonly number: number;
}

export interface StartIn {
  readonly members: number;
}

export interface AllEnded {
  readonly numbers: readonly number[];
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly member: TaskDefinition<MemberIn, MemberIn, never>;
  readonly startMembers: DurableFunctionDefinition<StartIn, AllEnded, never>;
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const numbered = h.object({ number: h.int() });

  const member = defineTask({
    name: "dur03_member",
    input: numbered,
    output: numbered,
    execution: "ISOLATED",
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
    runLimit: LIMIT.perCreatingRun(),
  });

  const memberBody = implement(member, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = String(value.number);

    await ledger.recordStart("member", key, facts);
    const closed = await ledger.waitGate(memberGate(value.number));

    if (closed !== undefined) {
      throw new Error(`member ${key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("member", key, facts);

    return ok({ number: value.number });
  });

  const startMembers = defineDurableFunction({
    name: "dur03_start_members",
    version: 1,
    input: h.object({ members: h.int() }),
    output: h.object({ numbers: h.array(h.int()) }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const startMembersBody = implement(startMembers, async (ctx, value) => {
    const members: Pending<StepOutcome<MemberIn, never>>[] = [];

    for (let number = 1; number <= value.members; number += 1) {
      members.push(await ctx.startStep(member, { number }));
    }

    const numbers: number[] = [];

    for (const outcome of await ctx.waitAllList(members)) {
      if (outcome.kind !== "COMPLETED") {
        return outcome;
      }

      numbers.push(outcome.value.number);
    }

    return ok({ numbers });
  });

  cached = {
    definitions: scenarioDefinitions({ tasks: [memberBody], workflows: [startMembersBody] }),
    member,
    startMembers,
  };

  return cached;
}

/** A worker with a task seat for every member. */
export function worker(): Worker {
  return {
    name: "dur03-seat-for-every-member",
    isolated: { count: MEMBERS },
    sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: MAX_DRAIN_TIME },
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT },
    shutdownWaitLimit: SHUTDOWN_WAIT_LIMIT,
  };
}
