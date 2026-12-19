// Finding the runs of a case by their path through the public app surfaces.

import * as H from "../../../horsies/src/index.ts";

import type { Palette } from "./palette.ts";
import { MAX_RUNS } from "./bounds.ts";

export const PAGE_SIZE = 1000;
export const PAGE_BOUND = 100;

export const OPEN_WORKFLOW_STATES: readonly string[] = ["ACTIVE", "ENDING", "PAUSED", "QUARANTINED"];

export interface EngineFailure {
  readonly call: string;
  readonly detail: string;
}

export interface RunHandle {
  readonly path: string;
  readonly kind: "durable" | "graph" | "task";
  readonly name: string;
  readonly workflowRef: unknown;
  readonly taskRef: unknown;
  readonly maker: string | null;
}

class RunMadeDuringIndexing {}

function isEngineFailure(value: unknown): value is EngineFailure {
  return value !== null && typeof value === "object" && (value as { readonly call?: unknown }).call !== undefined
    && (value as { readonly detail?: unknown }).detail !== undefined;
}

function asRecord(value: unknown): any {
  return value as any;
}

async function pages(app: any, filter: unknown): Promise<unknown[] | EngineFailure> {
  const items: unknown[] = [];
  let after: unknown;

  for (let page = 0; page < PAGE_BOUND; page += 1) {
    const found = await app.ops.listRuns(filter, {
      pageSize: PAGE_SIZE,
      ...(after !== undefined ? { after } : {}),
    });

    if (asRecord(found).kind !== "FOUND") {
      return { call: "ops.list_runs", detail: JSON.stringify(found) };
    }

    const value = asRecord(asRecord(found).value);

    items.push(...(value.items as unknown[]));
    after = value.nextPage;

    if (after === undefined) {
      return items;
    }
  }

  return { call: "ops.list_runs", detail: `more than ${PAGE_BOUND} pages` };
}

function workflowRefOf(pal: Palette, summary: any): unknown {
  const workflows: any = pal.workflows;

  switch (summary.form) {
    case "GRAPH":
      return workflows.graph.ref(summary.run);
    case "DURABLE_FUNCTION": {
      switch (summary.workflowVersion) {
        case 1:
          return workflows.durableV1.ref(summary.run);
        case 2:
          return workflows.durableV2.ref(summary.run);
        default:
          throw new Error(`a gen_durable of version ${String(summary.workflowVersion)}`);
      }
    }

    default:
      throw new Error(`unknown workflow form ${String(summary.form)}`);
  }
}

function pathOfRunInput(value: unknown): string {
  const rec = asRecord(value);
  const text = rec.text;

  if (typeof text !== "string") {
    throw new Error(`the input of a workflow run is not a RunIn: ${JSON.stringify(value)}`);
  }

  const run = JSON.parse(text) as { readonly path?: unknown };

  return String(run.path);
}

async function pathOfWorkflow(app: any, ref: unknown): Promise<string | EngineFailure> {
  const read = await app.input(ref);

  if (asRecord(read).kind !== "FOUND") {
    return { call: "app.input", detail: JSON.stringify(read) };
  }

  return pathOfRunInput(asRecord(read).value);
}

async function pathOfTask(app: any, ref: unknown): Promise<string | EngineFailure> {
  const read = await app.input(ref);

  if (asRecord(read).kind !== "FOUND") {
    return { call: "app.input", detail: JSON.stringify(read) };
  }

  const value = asRecord(read).value;
  const text = value.text;

  if (typeof text !== "string") {
    throw new Error(`the input of a task run is not encoded: ${JSON.stringify(value)}`);
  }

  const parsed = JSON.parse(text) as { readonly path?: unknown };

  if (typeof parsed.path !== "string") {
    throw new Error(`the input of a task run has no path: ${text}`);
  }

  return parsed.path;
}

async function markChildren(
  app: any,
  found: Map<string, RunHandle>,
  pathOfRun: Map<string, string>,
  maker: string,
  ref: unknown,
): Promise<EngineFailure | RunMadeDuringIndexing | null> {
  const children = await pages(app, H.RunFilter.childrenOf(ref as never));

  if (isEngineFailure(children)) {
    return children;
  }

  for (const item of children as any[]) {
    const runKey = item.run.toText() as string;
    const path = pathOfRun.get(runKey);

    if (path === undefined) {
      return new RunMadeDuringIndexing();
    }

    const handle = found.get(path);

    if (handle !== undefined) {
      found.set(path, { ...handle, maker });
    }
  }

  return null;
}

async function addTasks(
  app: any,
  found: Map<string, RunHandle>,
  maker: string,
  ref: unknown,
): Promise<EngineFailure | null> {
  const steps = await pages(app, H.RunFilter.stepsOf(ref as never));

  if (isEngineFailure(steps)) {
    return steps;
  }

  for (const item of steps as any[]) {
    if (item.kind !== "TASK") {
      continue;
    }

    const taskRef = H.TaskRunRef.ofId(item.run);
    const path = await pathOfTask(app, taskRef);

    if (typeof path !== "string") {
      return path;
    }

    found.set(path, {
      path,
      kind: "task",
      name: String(item.name),
      workflowRef: null,
      taskRef,
      maker,
    });
  }

  return null;
}

async function indexPass(app: any, pal: Palette): Promise<Map<string, RunHandle> | EngineFailure | RunMadeDuringIndexing> {
  const listed = await pages(app, H.RunFilter.workflowRuns());

  if (isEngineFailure(listed)) {
    return listed;
  }

  const found = new Map<string, RunHandle>();
  const makers: Array<{ readonly path: string; readonly ref: unknown }> = [];
  const pathOfRun = new Map<string, string>();

  for (const item of listed as any[]) {
    const ref = workflowRefOf(pal, item);
    const path = await pathOfWorkflow(app, ref);

    if (typeof path !== "string") {
      return path;
    }

    const kind: "durable" | "graph" = item.form === "GRAPH" ? "graph" : "durable";

    found.set(path, {
      path,
      kind,
      name: String(item.name),
      workflowRef: ref,
      taskRef: null,
      maker: null,
    });
    pathOfRun.set(item.run.toText() as string, path);
    makers.push({ path, ref });
  }

  for (const sent of pal.sendLog.records) {
    if (!found.has(sent.workPath)) {
      found.set(sent.workPath, {
        path: sent.workPath,
        kind: "task",
        name: sent.taskName,
        workflowRef: null,
        taskRef: sent.run,
        maker: sent.sender,
      });
    }
  }

  for (const maker of makers) {
    const added = await addTasks(app, found, maker.path, maker.ref);

    if (isEngineFailure(added)) {
      return added;
    }

    const marked = await markChildren(app, found, pathOfRun, maker.path, maker.ref);

    if (isEngineFailure(marked) || marked instanceof RunMadeDuringIndexing) {
      return marked;
    }
  }

  for (const started of pal.startLog.records) {
    const handle = found.get(started.childPath);

    if (handle !== undefined) {
      found.set(started.childPath, { ...handle, maker: started.sender });
    }
  }

  return found;
}

export async function indexRuns(app: any, pal: Palette): Promise<Map<string, RunHandle> | EngineFailure> {
  for (let pass = 0; pass < MAX_RUNS + 1; pass += 1) {
    const indexed = await indexPass(app, pal);

    if (!(indexed instanceof RunMadeDuringIndexing)) {
      return indexed;
    }
  }

  return { call: "index_runs", detail: `the set of runs changed in each of ${MAX_RUNS + 1} passes` };
}

export async function openRunCount(app: any): Promise<number | EngineFailure> {
  let count = 0;

  for (const code of OPEN_WORKFLOW_STATES) {
    const found = await app.ops.listRuns(H.RunFilter.workflowRuns({ state: code as never }), { pageSize: PAGE_SIZE });

    if (asRecord(found).kind !== "FOUND") {
      return { call: "ops.list_runs", detail: JSON.stringify(found) };
    }

    count += (asRecord(asRecord(found).value).items as unknown[]).length;
  }

  const live = await app.ops.listRuns(H.RunFilter.liveTaskRuns(), { pageSize: PAGE_SIZE });

  if (asRecord(live).kind !== "FOUND") {
    return { call: "ops.list_runs", detail: JSON.stringify(live) };
  }

  const waiting = await app.ops.listRuns(H.RunFilter.taskRuns({ state: "WAITING" }), { pageSize: PAGE_SIZE });

  if (asRecord(waiting).kind !== "FOUND") {
    return { call: "ops.list_runs", detail: JSON.stringify(waiting) };
  }

  count += (asRecord(asRecord(live).value).items as unknown[]).length;
  count += (asRecord(asRecord(waiting).value).items as unknown[]).length;

  return count;
}
