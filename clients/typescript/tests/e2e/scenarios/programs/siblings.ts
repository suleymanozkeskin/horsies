// Scenario GRF-02: sibling nodes of every kind that one wake-up makes ready.
//
// Every node of the graph `siblings` after the task node `gate` waits for that node, so the wake-up that takes the end of
// `gate` makes them all ready. Tasks, child runs, a join, a timer and a signal wait are declared in turn: no order by
// kind is the order of their declaration (`DECLARED`).
//
// Each task and each child run asks for the one place of the run limit `grf02_turns` when it is dispatched, so the line
// of the limit is the order of the dispatch. The first holder stands at the gate `turns` in a step: nothing moves while
// the test reads the line.

import {
  AllOf,
  Duration,
  RunDeadline,
  RunLimit,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type TaskDefinition,
} from "../../../../perennial/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  GATED_BODY_TIMEOUT,
  RETENTION,
  WORKFLOW_DEADLINE,
  factsOf,
  scenarioDefinitions,
  type Mode,
  type WorkerProfileOptions,
} from "./common.ts";

export const READY_GATE = "ready";
/** The gate of the node that every sibling waits for. */

export const TURNS_GATE = "turns";
/** The gate of the step or node that a child run of `siblings` holds its place with. */

export const TIMER = Duration.seconds(1);
/** The length of the timer node. Nothing depends on it: the run waits longer for its signal. */

export const SIGNAL_WINDOW = Duration.minutes(5);
/** The bound of the signal wait: far above the scenario, so only the signal ends it. */

export const ISOLATED_PROCESSES = 1;
/** The smallest count of the worker profile: no work of the program is isolated. */

export const SEATS_PER_SHARED_PROCESS = 8;
/** Room for the step that holds the turn at its gate and for the wake-ups of the graph and of its three child runs. */

export const TURNS_LIMIT_NAME = "grf02_turns";
export const TURNS = RunLimit(TURNS_LIMIT_NAME, { initialMaxOpen: 1, whenFull: "WAIT" });

export const DECLARED = [
  "flow_first",
  "task_first",
  "joined",
  "timer",
  "graph_middle",
  "signal",
  "task_last",
  "flow_last",
] as const;
/** The siblings in the order of their declaration. */

export const LIMITED = ["flow_first", "task_first", "graph_middle", "task_last", "flow_last"] as const;
/** The siblings that make a run, in the order of their declaration: each asks for the place of `grf02_turns`. */

export const Go = defineSignal({ name: "grf02_go", payload: h.object({ note: h.string() }), bufferLimit: 1 });

export interface SiblingsIn {
  readonly label: string;
}

export interface Turn {
  readonly node: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly takeTurn: TaskDefinition<Turn, Turn, never>;
  readonly turnFlow: DurableFunctionDefinition<Turn, Turn, never>;
  readonly turnGraph: GraphDefinition<Turn, Turn>;
  readonly siblings: GraphDefinition<SiblingsIn, Turn>;
}

const siblingsInSchema = h.object({ label: h.string() });
const turnSchema = h.object({ node: h.string() });

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const openGate = defineTask({
    name: "grf02_open_gate",
    input: siblingsInSchema,
    output: siblingsInSchema,
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
  });

  const takeTurn = defineTask({
    name: "grf02_take_turn",
    input: turnSchema,
    output: turnSchema,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retention: RETENTION,
    runLimit: TURNS,
  });

  // The name of the constant has the form of the registered name, so the client finds the one step of `turnFlow`. With another
  // name `scenarioDefinitions` gives the function every task as a possible step. One of them takes the run limit that the
  // function holds, and the check refuses that as a wait cycle.
  const grf02HoldTurn = defineTask({
    name: "grf02_hold_turn",
    input: turnSchema,
    output: turnSchema,
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retention: RETENTION,
  });

  const turnFlow = defineDurableFunction({
    name: "grf02_turn_flow",
    version: 1,
    input: turnSchema,
    output: turnSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    runLimit: TURNS,
  });

  const turnGraph = defineGraph({
    name: "grf02_turn_graph",
    version: 1,
    input: turnSchema,
    output: turnSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    runLimit: TURNS,
  });

  const siblings = defineGraph({
    name: "grf02_siblings",
    version: 1,
    input: siblingsInSchema,
    output: turnSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
    signals: [Go],
  });

  const openGateBody = implement(openGate, async (attempt: Attempt, value) => {
    await ledger.recordStart("gate", value.label, factsOf(attempt));

    const closed = await ledger.waitGate(READY_GATE);

    if (closed !== undefined) {
      throw new Error(`the gate ${closed.gate} was never opened`);
    }

    return ok(value);
  });

  const takeTurnBody = implement(takeTurn, async (attempt: Attempt, value) => {
    await ledger.recordStart("turn", value.node, factsOf(attempt));
    await ledger.applyEffect("turn", value.node, factsOf(attempt));

    return ok(value);
  });

  const holdTurnBody = implement(grf02HoldTurn, async (attempt: Attempt, value) => {
    await ledger.recordStart("turn", value.node, factsOf(attempt));

    const closed = await ledger.waitGate(TURNS_GATE);

    if (closed !== undefined) {
      throw new Error(`${value.node}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("turn", value.node, factsOf(attempt));

    return ok(value);
  });

  const turnFlowBody = implement(turnFlow, async (ctx, value) => {
    const held = await ctx.runStep(grf02HoldTurn, value);

    return held.kind === "COMPLETED" ? ok(held.value) : held;
  });

  const turnGraphBody = implement(turnGraph, {
    checkInputs: [{ node: "check" }],
    build(g, value) {
      const held = g.task("held", grf02HoldTurn, value);

      return g.end({ output: held, completesWhen: AllOf([held]) });
    },
  });

  const siblingsBody = implement(siblings, {
    checkInputs: [{ label: "check" }],
    build(g, value) {
      const ready = AllOf([g.task("gate", openGate, value)]);
      const flowFirst = g.child("flow_first", turnFlow, { node: "flow_first" }, { waitsFor: ready });
      const taskFirst = g.task("task_first", takeTurn, { node: "task_first" }, { waitsFor: ready });
      const joined = g.join("joined", ready);
      const timer = g.sleep("timer", TIMER, { waitsFor: ready });
      const graphMiddle = g.child("graph_middle", turnGraph, { node: "graph_middle" }, { waitsFor: ready });
      const signal = g.signalWait("signal", Go, { until: SIGNAL_WINDOW, waitsFor: ready });
      const taskLast = g.task("task_last", takeTurn, { node: "task_last" }, { waitsFor: ready });
      const flowLast = g.child("flow_last", turnFlow, { node: "flow_last" }, { waitsFor: ready });

      return g.end({
        output: flowLast,
        completesWhen: AllOf([flowFirst, taskFirst, joined, timer, graphMiddle, signal, taskLast, flowLast]),
      });
    },
  });

  cached = {
    definitions: scenarioDefinitions({
      tasks: [openGateBody, takeTurnBody, holdTurnBody],
      workflows: [turnFlowBody, turnGraphBody, siblingsBody],
    }),
    takeTurn,
    turnFlow,
    turnGraph,
    siblings,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(): string {
  return "grf02-siblings";
}
