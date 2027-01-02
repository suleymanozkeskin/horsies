// Scenario MOD-01: render jobs whose page body kills its own child process.
//
// The durable function `render_job` starts four `render_page` steps together and waits for all of them. The graph
// `render_sheet` has three independent `render_node` nodes. Every body of one program runs on one seat kind (the mode of
// the plan), so on a shared mode the pages and the nodes share one child process.
//
// Page 3 kills its own child process in its first attempt: it waits at the gate `render-kill`, starts a helper process
// that inherits its stdio descriptors and sleeps (so the helper keeps the child's pipes open after the child died), and
// sends SIGKILL to itself. Every other body of the first attempts waits at the gate `render-release`, so it is a seat
// occupant of the child at that moment. The helper's pid goes to a file in the folder that the environment variable
// `E2E_HELPER_FOLDER` names (the harness reads it; the ledger does not carry process ids of helpers).

import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import path from "node:path";

import {
  AllOf,
  Retry,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type Pending,
  RunDeadline,
  type TaskDefinition,
  type TaskImplementation,
  type WorkflowImplementation,
} from "../../../../perennial/src/index.ts";
import type { StepOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  executionOf,
  factsOf,
  membersOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const KILL_GATE = "render-kill";
export const RELEASE_GATE = "render-release";
export const HELPER_FOLDER_VARIABLE = "E2E_HELPER_FOLDER";
export const HELPER_LIFETIME_MS = 120_000;
export const PAGES_PER_JOB = 4;
export const KILLING_PAGE = 3;
export const NODES_PER_SHEET = 3;
export const SEATS_PER_SHARED_PROCESS = 12;

/** Seats of the one shared child process: four pages, three nodes and the wake-ups of both runs. */
export const ISOLATED_PROCESSES = 10;
/** Isolated child processes: the seven bodies of the retries run alone at the same time (they wait at the release
 * gate), and the isolated mode runs its two wake-ups beside them. */

export interface RenderIn {
  readonly job: string;
}

export interface Rendered {
  readonly job: string;
  readonly pages: readonly number[];
}

export interface SheetIn {
  readonly job: string;
}

export interface PageIn {
  readonly job: string;
  readonly page: number;
}

export interface Page {
  readonly job: string;
  readonly page: number;
}

export interface NodeIn {
  readonly job: string;
  readonly node: number;
}

export interface NodeDone {
  readonly job: string;
  readonly node: number;
}

export interface Program {
  readonly mode: Mode;
  readonly definitions: DefinitionsType;
  readonly renderJob: DurableFunctionDefinition<RenderIn, Rendered, never>;
  readonly renderSheet: GraphDefinition<SheetIn, NodeDone>;
  readonly renderPage: TaskDefinition<PageIn, Page, never>;
  readonly renderNode: TaskDefinition<NodeIn, NodeDone, never>;
}

export function pageKey(job: string, page: number): string {
  return `${job}:${String(page)}`;
}

export function nodeKey(job: string, node: number): string {
  return `${job}:n${String(node)}`;
}

/** Start a helper process that holds the stdio descriptors of this process and sleeps, write a marker file to the
 * helper folder, then kill this process with SIGKILL. The file is named by the helper's pid and holds the pid of this
 * process and the database time of the kill in milliseconds, one per line. Never returns. */
async function forkHelperThenDie(): Promise<never> {
  const folder = process.env[HELPER_FOLDER_VARIABLE];

  if (folder === undefined) {
    throw new Error(`${HELPER_FOLDER_VARIABLE} is not set in this process`);
  }

  const helper = spawn(process.execPath, ["-e", `setTimeout(() => {}, ${String(HELPER_LIFETIME_MS)})`], {
    stdio: ["ignore", "inherit", "inherit"],
  });

  if (helper.pid === undefined) {
    throw new Error("the helper process did not start");
  }

  writeFileSync(path.join(folder, String(helper.pid)), `${String(process.pid)}\n${String(await ledger.databaseTimeMillis())}`, { encoding: "utf8" });
  process.kill(process.pid, "SIGKILL");
  throw new Error("the process outlived its own SIGKILL");
}

const programs = new Map<Mode, Program>();

export function program(mode: Mode): Program {
  const existing = programs.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const execution = executionOf(mode);
  const retry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: LOSS_CODES });

  const renderPage = defineTask({
    name: "mod01_render_page",
    input: h.object({ job: h.string(), page: h.int() }),
    output: h.object({ job: h.string(), page: h.int() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry,
    retention: RETENTION,
  });

  const renderPageBody = implement(renderPage, async (attempt: Attempt, value) => {
    const key = pageKey(value.job, value.page);
    const facts = factsOf(attempt);

    await ledger.recordStart("page", key, facts);

    if (value.page === KILLING_PAGE && attempt.number === 1) {
      const closed = await ledger.waitGate(KILL_GATE);

      if (closed !== undefined) {
        throw new Error(`page ${key}: the gate ${closed.gate} was never opened`);
      }

      await forkHelperThenDie();
    }

    const closed = await ledger.waitGate(RELEASE_GATE);

    if (closed !== undefined) {
      throw new Error(`page ${key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("page", key, facts);

    return ok({ job: value.job, page: value.page });
  });

  const renderNode = defineTask({
    name: "mod01_render_node",
    input: h.object({ job: h.string(), node: h.int() }),
    output: h.object({ job: h.string(), node: h.int() }),
    execution,
    timeout: GATED_BODY_TIMEOUT,
    retry,
    retention: RETENTION,
  });

  const renderNodeBody = implement(renderNode, async (attempt: Attempt, value) => {
    const key = nodeKey(value.job, value.node);
    const facts = factsOf(attempt);

    await ledger.recordStart("node", key, facts);
    const closed = await ledger.waitGate(RELEASE_GATE);

    if (closed !== undefined) {
      throw new Error(`node ${key}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("node", key, facts);

    return ok({ job: value.job, node: value.node });
  });

  const renderJob = defineDurableFunction({
    name: "mod01_render_job",
    version: 1,
    input: h.object({ job: h.string() }),
    output: h.object({ job: h.string(), pages: h.array(h.int()) }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const renderJobBody = implement(renderJob, async (ctx, value) => {
    const pending: Pending<StepOutcome<Page, never>>[] = [];

    for (let page = 1; page <= PAGES_PER_JOB; page += 1) {
      pending.push(await ctx.startStep(renderPage, { job: value.job, page }));
    }

    const outcomes = await ctx.waitAllList(pending);
    const pages: number[] = [];

    for (const outcome of outcomes) {
      if (outcome.kind === "COMPLETED") {
        pages.push(outcome.value.page);
      } else if (outcome.kind === "NOT_COMPLETED") {
        return outcome;
      } else {
        throw new Error(`render_job: a step end that the step does not have: ${JSON.stringify(outcome)}`);
      }
    }

    return ok({ job: value.job, pages });
  });

  const renderSheet = defineGraph({
    name: "mod01_render_sheet",
    version: 1,
    input: h.object({ job: h.string() }),
    output: h.object({ job: h.string(), node: h.int() }),
    execution,
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const renderSheetBody = implement(renderSheet, {
    checkInputs: [{ job: "check" }],
    build(g, value) {
      const nodes = [];

      for (let node = 1; node <= NODES_PER_SHEET; node += 1) {
        nodes.push(g.task(`node_${String(node)}`, renderNode, { job: value.job, node }));
      }

      const last = nodes[nodes.length - 1];

      if (last === undefined) {
        throw new Error("render_sheet: no node");
      }

      return g.end({ output: last, completesWhen: AllOf(membersOf(nodes)) });
    },
  });

  const taskBodies: TaskImplementation[] = [renderPageBody, renderNodeBody];
  const workflowBodies: WorkflowImplementation[] = [renderJobBody, renderSheetBody];

  const result: Program = {
    mode,
    definitions: scenarioDefinitions({ tasks: taskBodies, workflows: workflowBodies }),
    renderJob,
    renderSheet,
    renderPage,
    renderNode,
  };

  programs.set(mode, result);

  return result;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(mode: Mode): string {
  return `mod01-${mode}`;
}
