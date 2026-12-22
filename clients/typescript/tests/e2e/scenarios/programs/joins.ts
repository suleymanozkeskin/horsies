// Scenario GRF-02: join edge cases.
//
// Graphs of tasks, each built from a label (every effect is keyed `<label>:<node>`):
// - `quorum_graph`: p1 and p2 raise, p3 waits at the gate `slow:<label>`; `after` waits for QuorumOf(3, p1, p2, p3): it is
//   skipped when two parents have failed, before p3 ends. The graph ends FAILED (its end join needs `after`) after p3 finished.
// - `any_graph`: a1, a2 and a3 raise; `after` waits for AnyOf(a1, a2, a3) and is skipped. The graph ends FAILED.
// - `end_any_graph`: a raises, b and `out` complete; the graph completes when AllOf(out, AnyOf(a, b)) holds (the output node
//   must be required by the end join, so the AnyOf stands beside it).
// - `end_quorum_graph`: a raises, b, c and `out` complete; the graph completes when AllOf(out, QuorumOf(2, a, b, c)) holds.
// - `late_graph`: `blocker` (queue `grf02_first`, priority 1) holds the only seat for `BLOCKER_HOLD`; `late` has
//   `Deadline.firstAttempt(LATE_START_BY)`: its deadline passes before a seat is free. The graph ends FAILED.
// - `retry_graph`: `flaky` returns the declared error `Late` and retries after `RETRY_AFTER`, but its
//   `Deadline.everyAttempt(RETRY_START_BY)` ends before the retry would begin; `after` is skipped.
// - `fan_graph`: 50 parents into one join node `fan`, then `final`. The graph completes.

import {
  AllOf,
  AnyOf,
  Deadline,
  Duration,
  Queue,
  QuorumOf,
  Retry,
  defineError,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const FAN_WIDTH = 50;
export const BLOCKER_HOLD = Duration.seconds(3);

/** How long `blocker` holds the only seat. */
export const LATE_START_BY = Duration.seconds(1);

/** The start-by time of `late`: below `BLOCKER_HOLD`, so the deadline passes while the seat is busy. */
export const RETRY_AFTER = Duration.seconds(4);

/** The retry delay of `flaky`: above `RETRY_START_BY`, so the retry would begin after its deadline. */
export const RETRY_START_BY = Duration.seconds(2);
export const ISOLATED_PROCESSES = 4;
export const SEATS_PER_SHARED_PROCESS = 6;
export const FIRST_QUEUE = Queue("grf02_first", { priority: 1 });
/** The queue of `blocker`: a higher priority than the default queue, so `blocker` takes the seat before `late`. */

export function slowGate(label: string): string {
  return `slow:${label}`;
}

export const Late = defineError("GRF02_LATE", h.object({ node: h.string() }));

export interface GraphIn {
  readonly label: string;
}

export interface NodeIn {
  readonly label: string;
  readonly node: string;
}

export interface NodeOut {
  readonly node: string;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly okNode: TaskDefinition<NodeIn, NodeOut, never>;
  readonly boomNode: TaskDefinition<NodeIn, NodeOut, never>;
  readonly slowNode: TaskDefinition<NodeIn, NodeOut, never>;
  readonly blockerNode: TaskDefinition<NodeIn, NodeOut, never>;
  readonly lateNode: TaskDefinition<NodeIn, NodeOut, never>;
  readonly flakyNode: TaskDefinition<NodeIn, NodeOut, ReturnType<typeof Late>>;
  readonly quorumGraph: GraphDefinition<GraphIn, NodeOut>;
  readonly anyGraph: GraphDefinition<GraphIn, NodeOut>;
  readonly endAnyGraph: GraphDefinition<GraphIn, NodeOut>;
  readonly endQuorumGraph: GraphDefinition<GraphIn, NodeOut>;
  readonly lateGraph: GraphDefinition<GraphIn, NodeOut>;
  readonly retryGraph: GraphDefinition<GraphIn, NodeOut>;
  readonly fanGraph: GraphDefinition<GraphIn, NodeOut>;
}

export function keyOf(value: NodeIn): string {
  return `${value.label}:${value.node}`;
}

function sleep(ms: number): Promise<void> {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

const graphInputSchema = h.object({ label: h.string() });
const nodeInputSchema = h.object({ label: h.string(), node: h.string() });
const nodeOutputSchema = h.object({ node: h.string() });

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const flakyRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_AFTER, on: [Late] });

  const okNode = defineTask({
    name: "grf02_ok",
    input: nodeInputSchema,
    output: nodeOutputSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const boomNode = defineTask({
    name: "grf02_boom",
    input: nodeInputSchema,
    output: nodeOutputSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const slowNode = defineTask({
    name: "grf02_slow",
    input: nodeInputSchema,
    output: nodeOutputSchema,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const blockerNode = defineTask({
    name: "grf02_blocker",
    input: nodeInputSchema,
    output: nodeOutputSchema,
    execution,
    timeout: GATED_BODY_TIMEOUT,
    queue: FIRST_QUEUE,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const lateNode = defineTask({
    name: "grf02_late",
    input: nodeInputSchema,
    output: nodeOutputSchema,
    execution,
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const flakyNode = defineTask({
    name: "grf02_flaky",
    input: nodeInputSchema,
    output: nodeOutputSchema,
    errors: [Late],
    execution,
    timeout: BODY_TIMEOUT,
    retry: flakyRetry,
    retention: RETENTION,
  });

  const okBody = implement(okNode, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value);

    await ledger.recordStart("ok", key, facts);
    await ledger.applyEffect("ok", key, facts);

    return ok({ node: value.node });
  });

  const boomBody = implement(boomNode, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value);

    await ledger.recordStart("boom", key, facts);

    throw new Error(`${key} raised`);
  });

  const slowBody = implement(slowNode, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value);

    await ledger.recordStart("slow", key, facts);

    const closed = await ledger.waitGateOrStop(
      slowGate(value.label),
      () => attempt.stopRequest().kind === "STOP_REQUESTED",
    );

    if (closed !== undefined) {
      if (closed.kind === "GATE_TIMED_OUT") {
        throw new Error(`${key}: the gate ${closed.gate} was never opened`);
      }

      return ok({ node: value.node });
    }

    await ledger.applyEffect("slow", key, facts);

    return ok({ node: value.node });
  });

  const blockerBody = implement(blockerNode, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value);

    await ledger.recordStart("blocker", key, facts);
    await sleep(BLOCKER_HOLD.microseconds / 1_000);
    await ledger.applyEffect("blocker", key, facts);

    return ok({ node: value.node });
  });

  const lateBody = implement(lateNode, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);
    const key = keyOf(value);

    await ledger.recordStart("late", key, facts);
    await ledger.applyEffect("late", key, facts);

    return ok({ node: value.node });
  });

  const flakyBody = implement(flakyNode, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("flaky", keyOf(value), facts);

    return err(Late({ node: value.node }));
  });

  function nodeIn(value: GraphIn, node: string): NodeIn {
    return { label: value.label, node };
  }

  function graph(name: string): GraphDefinition<GraphIn, NodeOut> {
    return defineGraph({
      name,
      version: 1,
      input: graphInputSchema,
      output: nodeOutputSchema,
      execution,
      deadline: WORKFLOW_DEADLINE,
      retention: RETENTION,
    });
  }

  const quorumGraph = graph("grf02_quorum_graph");

  const quorumBody = implement(quorumGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const p1 = g.task("p1", boomNode, nodeIn(value, "p1"));
      const p2 = g.task("p2", boomNode, nodeIn(value, "p2"));
      const p3 = g.task("p3", slowNode, nodeIn(value, "p3"));
      const after = g.task("after", okNode, nodeIn(value, "after"), { waitsFor: QuorumOf(3, [p1, p2, p3]) });

      return g.end({ output: after, completesWhen: AllOf([after]) });
    },
  });

  const anyGraph = graph("grf02_any_graph");

  const anyBody = implement(anyGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const a1 = g.task("a1", boomNode, nodeIn(value, "a1"));
      const a2 = g.task("a2", boomNode, nodeIn(value, "a2"));
      const a3 = g.task("a3", boomNode, nodeIn(value, "a3"));
      const after = g.task("after", okNode, nodeIn(value, "after"), { waitsFor: AnyOf([a1, a2, a3]) });

      return g.end({ output: after, completesWhen: AllOf([after]) });
    },
  });

  const endAnyGraph = graph("grf02_end_any_graph");

  const endAnyBody = implement(endAnyGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const a = g.task("a", boomNode, nodeIn(value, "a"));
      const b = g.task("b", okNode, nodeIn(value, "b"));
      const out = g.task("out", okNode, nodeIn(value, "out"));

      return g.end({ output: out, completesWhen: AllOf([out, AnyOf([a, b])]) });
    },
  });

  const endQuorumGraph = graph("grf02_end_quorum_graph");

  const endQuorumBody = implement(endQuorumGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const a = g.task("a", boomNode, nodeIn(value, "a"));
      const b = g.task("b", okNode, nodeIn(value, "b"));
      const c = g.task("c", okNode, nodeIn(value, "c"));
      const out = g.task("out", okNode, nodeIn(value, "out"));

      return g.end({ output: out, completesWhen: AllOf([out, QuorumOf(2, [a, b, c])]) });
    },
  });

  const lateGraph = graph("grf02_late_graph");

  const lateGraphBody = implement(lateGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const blocker = g.task("blocker", blockerNode, nodeIn(value, "blocker"));

      const late = g.task("late", lateNode, nodeIn(value, "late"), {
        deadline: Deadline.firstAttempt({ startBy: LATE_START_BY }),
      });

      return g.end({ output: blocker, completesWhen: AllOf([blocker, late]) });
    },
  });

  const retryGraph = graph("grf02_retry_graph");

  const retryBody = implement(retryGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const flaky = g.task("flaky", flakyNode, nodeIn(value, "flaky"), {
        deadline: Deadline.everyAttempt({ startBy: RETRY_START_BY }),
      });

      const after = g.task("after", okNode, nodeIn(value, "after"), { waitsFor: AllOf([flaky]) });

      return g.end({ output: after, completesWhen: AllOf([after]) });
    },
  });

  const fanGraph = graph("grf02_fan_graph");

  const fanBody = implement(fanGraph, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const parents = Array.from({ length: FAN_WIDTH }, (_, n) =>
        g.task(`p${String(n)}`, okNode, nodeIn(value, `p${String(n)}`))
      );

      const fan = g.join("fan", AllOf(membersOf(parents)));
      const final = g.task("final", okNode, nodeIn(value, "final"), { waitsFor: AllOf([fan]) });

      return g.end({ output: final, completesWhen: AllOf([final]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [okBody, boomBody, slowBody, blockerBody, lateBody, flakyBody],
    workflows: [quorumBody, anyBody, endAnyBody, endQuorumBody, lateGraphBody, retryBody, fanBody],
  });

  const result: Program = {
    mode,
    definitions,
    okNode,
    boomNode,
    slowNode,
    blockerNode,
    lateNode,
    flakyNode,
    quorumGraph,
    anyGraph,
    endAnyGraph,
    endQuorumGraph,
    lateGraph,
    retryGraph,
    fanGraph,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode, oneSeat: boolean): WorkerProfileOptions {
  return {
    isolated: oneSeat ? 1 : ISOLATED_PROCESSES,
    sharedSeats: oneSeat ? 1 : SEATS_PER_SHARED_PROCESS,
  };
}

export function workerName(mode: Mode, oneSeat: boolean): string {
  return `grf02-${oneSeat ? "one-seat-" : ""}${mode}`;
}
