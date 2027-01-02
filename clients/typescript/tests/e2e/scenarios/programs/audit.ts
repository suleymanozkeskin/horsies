// Scenario CMP-03: supplier audit.
//
// Graph audit_suppliers runs eight child workflow runs, five child graphs and three child durable functions, each
// built to end one way, then a node `tally` that waits for every child to end and reports how each one ended:
// - g_ok (graph): completes.
// - g_join (graph): a node fails with a declared error, so the end join cannot hold: EndJoinNotMet.
// - g_failed (graph): waits for a signal; the operator fails it: FAILED_BY_OPERATOR.
// - g_cancel (graph): waits for a signal; the operator cancels it: CANCELLED_BY_OPERATOR.
// - g_late (graph): a sleep node of 30 s under a child deadline of 3 s: WORKFLOW_RUN_DEADLINE_PASSED.
// - d_failed (durable): returns the failed outcome of a step that raised: FAILED_OUTCOME_RETURNED.
// - d_cancel (durable): waits for a signal; the operator cancels it: CANCELLED_BY_OPERATOR.
// - d_late (durable): waits for a signal under a child deadline of 3 s: WORKFLOW_RUN_DEADLINE_PASSED.

import {
  AllOf,
  Duration,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineSignal,
  defineTask,
  err,
  h,
  implement,
  ok,
  outcomesOf,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  RunDeadline,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const HOLD_WINDOW = Duration.minutes(5);

/** The wait of a child that holds for an operator: far above the run time of the scenario. */
export const CHILD_DEADLINE = Duration.seconds(3);
export const NAP = Duration.seconds(30);

/** The sleep node of g_late: far above CHILD_DEADLINE, so only the deadline ends the child. */
export const SEATS_PER_SHARED_PROCESS = 8;
export const ISOLATED_PROCESSES = 2;
export const AUDIT_ID = "audit";
/** The business key of the tally effect. */

export const GRAPH_CHILDREN = ["g_ok", "g_join", "g_failed", "g_cancel", "g_late"] as const;
export const DURABLE_CHILDREN = ["d_failed", "d_cancel", "d_late"] as const;

export const BadWork = defineError("BAD_WORK", h.object({ name: h.string() }));

export const Hold = defineSignal({
  name: "cmp03_hold",
  payload: h.object({ reason: h.string() }),
  bufferLimit: 1,
});

const BODY_TIMEOUT = Duration.seconds(60);

export function describeOutcome(outcome: { readonly kind: string; readonly [key: string]: unknown }): string {
  if (outcome.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (outcome.kind === "NOT_COMPLETED") {
    const reason = outcome["reason"] as { readonly kind: string; readonly code?: string };

    if (reason.kind === "END_JOIN_NOT_MET") {
      return "FAILED EndJoinNotMet";
    }

    if (reason.kind === "BUILT_IN_FAILURE") {
      return `FAILED ${String(reason.code)}`;
    }

    if (reason.kind === "FAILED_OUTCOME_RETURNED") {
      return `FAILED ${String(reason.code)}`;
    }

    if (reason.kind === "CANCELLED") {
      return `CANCELLED ${String(reason.code)}`;
    }

    if (reason.kind === "DEADLINE_PASSED") {
      return `DEADLINE_PASSED ${String(reason.code)}`;
    }
  }

  return `OTHER ${JSON.stringify(outcome)}`;
}

export interface WorkDone {
  readonly name: string;
}

export interface Tally {
  readonly auditId: string;
  readonly ends: readonly (readonly string[])[];
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly auditSuppliers: GraphDefinition<{ readonly auditId: string }, Tally>;
  readonly okGraph: GraphDefinition<{ readonly name: string }, WorkDone>;
  readonly joinGraph: GraphDefinition<{ readonly name: string }, WorkDone>;
  readonly holdGraph: GraphDefinition<{ readonly name: string }, WorkDone>;
  readonly napGraph: GraphDefinition<{ readonly name: string }, WorkDone>;
  readonly failDurable: DurableFunctionDefinition<{ readonly name: string }, WorkDone, never>;
  readonly holdDurable: DurableFunctionDefinition<{ readonly name: string }, WorkDone, never>;
  readonly okWork: TaskDefinition<{ readonly name: string }, WorkDone, never>;
  readonly badWork: TaskDefinition<{ readonly name: string }, WorkDone, ReturnType<typeof BadWork>>;
  readonly explode: TaskDefinition<{ readonly name: string }, WorkDone, never>;
  readonly tallyTask: TaskDefinition<any, Tally, never>;
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);

  const queueTask = (name: string) =>
    defineTask({
      name,
      input: h.object({ name: h.string() }),
      output: h.object({ name: h.string() }),
      execution,
      timeout: BODY_TIMEOUT,
      retry: Retry.none(),
      retention: RETENTION,
    });

  const okWork = queueTask("cmp03_ok_work");

  const badWork = defineTask({
    name: "cmp03_bad_work",
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    errors: [BadWork],
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const explode = queueTask("cmp03_explode");

  const checkInputs = [{ name: "check" }] as const;

  const okGraph = defineGraph({
    name: "cmp03_ok_graph",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const joinGraph = defineGraph({
    name: "cmp03_join_graph",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const holdGraph = defineGraph({
    name: "cmp03_hold_graph",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Hold],
  });

  const napGraph = defineGraph({
    name: "cmp03_nap_graph",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const failDurable = defineDurableFunction({
    name: "cmp03_fail_durable",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const holdDurable = defineDurableFunction({
    name: "cmp03_hold_durable",
    version: 1,
    input: h.object({ name: h.string() }),
    output: h.object({ name: h.string() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Hold],
  });

  const tallyTask = defineTask({
    name: "cmp03_tally",
    input: h.object({
      auditId: h.string(),
      graphNames: h.array(h.string()),
      graphOutcomes: h.array(h.nodeOutcome(okGraph)),
      durableNames: h.array(h.string()),
      durableOutcomes: h.array(h.nodeOutcome(failDurable)),
    }),
    output: h.object({
      auditId: h.string(),
      ends: h.array(h.array(h.string())),
    }),
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const auditSuppliers = defineGraph({
    name: "cmp03_audit_suppliers",
    version: 1,
    input: h.object({ auditId: h.string() }),
    output: h.object({
      auditId: h.string(),
      ends: h.array(h.array(h.string())),
    }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const okWorkBody = implement(okWork, async (_attempt, value) => ok({ name: value.name }));

  const badWorkBody = implement(badWork, async (_attempt, value) =>
    err(BadWork({ name: value.name }))
  );

  const explodeBody = implement(explode, async (_attempt, value) => {
    throw new Error(`explode ${value.name} on purpose`);
  });

  const tallyBody = implement(tallyTask, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("tally", value.auditId, facts);
    await ledger.applyEffect("tally", value.auditId, facts);
    const graphOutcomes = value.graphOutcomes as unknown as readonly { readonly kind: string; readonly [key: string]: unknown }[];
    const durableOutcomes = value.durableOutcomes as unknown as readonly { readonly kind: string; readonly [key: string]: unknown }[];

    const ends: [string, string][] = value.graphNames.map((name, index) => {
      const outcome = graphOutcomes[index];

      return [name, outcome === undefined ? "OTHER undefined" : describeOutcome(outcome)];
    });

    value.durableNames.forEach((name, index) => {
      const outcome = durableOutcomes[index];

      ends.push([name, outcome === undefined ? "OTHER undefined" : describeOutcome(outcome)]);
    });

    return ok({ auditId: value.auditId, ends });
  });

  const okGraphBody = implement(okGraph, {
    checkInputs: [...checkInputs],
    build(g, value) {
      const work = g.task("work", okWork, value);

      return g.end({ output: work, completesWhen: AllOf([work]) });
    },
  });

  const joinGraphBody = implement(joinGraph, {
    checkInputs: [...checkInputs],
    build(g, value) {
      const bad = g.task("bad", badWork, value);
      const seal = g.task("seal", okWork, value, { waitsFor: AllOf([bad]) });

      return g.end({ output: seal, completesWhen: AllOf([seal]) });
    },
  });

  const holdGraphBody = implement(holdGraph, {
    checkInputs: [...checkInputs],
    build(g, value) {
      const hold = g.signalWait("hold", Hold, { until: HOLD_WINDOW });
      const finish = g.task("finish", okWork, value, { waitsFor: AllOf([hold]) });

      return g.end({ output: finish, completesWhen: AllOf([finish]) });
    },
  });

  const napGraphBody = implement(napGraph, {
    checkInputs: [...checkInputs],
    build(g, value) {
      const nap = g.sleep("nap", NAP);
      const finish = g.task("finish", okWork, value, { waitsFor: AllOf([nap]) });

      return g.end({ output: finish, completesWhen: AllOf([finish]) });
    },
  });

  const failDurableBody = implement(failDurable, async (ctx, value) => {
    const result = await ctx.runStep(explode, value);

    if (result.kind === "COMPLETED") {
      return ok(result.value);
    }

    return result;
  });

  const holdDurableBody = implement(holdDurable, async (ctx, value) => {
    const first = await ctx.wait(Hold.arrival(), { until: HOLD_WINDOW });

    if (first.kind === "SIGNAL_RECEIVED") {
      return ok({ name: value.name });
    }

    return ok({ name: `${value.name} expired` });
  });

  const auditBody = implement(auditSuppliers, {
    checkInputs: [{ auditId: "check" }],
    build(g, value) {
      const gOk = g.child("g_ok", okGraph, { name: "g_ok" });
      const gJoin = g.child("g_join", joinGraph, { name: "g_join" });
      const gFailed = g.child("g_failed", holdGraph, { name: "g_failed" });
      const gCancel = g.child("g_cancel", holdGraph, { name: "g_cancel" });
      const gLate = g.child("g_late", napGraph, { name: "g_late" }, { deadline: CHILD_DEADLINE });
      const dFailed = g.child("d_failed", failDurable, { name: "d_failed" });
      const dCancel = g.child("d_cancel", holdDurable, { name: "d_cancel" });
      const dLate = g.child("d_late", holdDurable, { name: "d_late" }, { deadline: CHILD_DEADLINE });
      const graphNodes = [gOk, gJoin, gFailed, gCancel, gLate] as const;
      const durableNodes = [dFailed, dCancel, dLate] as const;

      const tally = g.task(
        "tally",
        tallyTask,
        {
          auditId: value.auditId,
          graphNames: [...GRAPH_CHILDREN],
          graphOutcomes: outcomesOf(graphNodes),
          durableNames: [...DURABLE_CHILDREN],
          durableOutcomes: outcomesOf(durableNodes),
        },
        {
          waitsFor: AllOf(membersOf([
            ...graphNodes.map((node) => node.ended()),
            ...durableNodes.map((node) => node.ended()),
          ])),
        },
      );

      return g.end({ output: tally, completesWhen: AllOf([tally]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [okWorkBody, badWorkBody, explodeBody, tallyBody],
    workflows: [
      auditBody,
      okGraphBody,
      joinGraphBody,
      holdGraphBody,
      napGraphBody,
      failDurableBody,
      holdDurableBody,
    ],
  });

  const result: Program = {
    mode,
    definitions,
    auditSuppliers,
    okGraph,
    joinGraph,
    holdGraph,
    napGraph,
    failDurable,
    holdDurable,
    okWork,
    badWork,
    explode,
    tallyTask,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `cmp03-${mode}`;
}


