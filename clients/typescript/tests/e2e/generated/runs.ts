// Finding the runs of a case by their path through the public app surfaces.

import * as H from "../../../perennial/src/index.ts";

import type { Palette } from "./palette.ts";
import { MAX_RUNS } from "./bounds.ts";

export const PAGE_SIZE = 1000;
export const PAGE_BOUND = 100;

/** The lists of the workflow runs that have not ended. */
const NOT_ENDED_WORKFLOW_RUNS: readonly H.RunFilter[] = [H.RunFilter.openWorkflowRuns(), H.RunFilter.quarantinedWorkflowRuns()];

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
      return workflows.graph.ref(summary.runId);
    case "DURABLE_FUNCTION": {
      switch (summary.workflowVersion) {
        case 1:
          return workflows.durableV1.ref(summary.runId);
        case 2:
          return workflows.durableV2.ref(summary.runId);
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
    const runKey = item.runId.toText() as string;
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

    const taskRef = H.TaskRunRef.ofId(item.runId);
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

function firstPath(value: unknown): string | null {
  if (value !== null && typeof value === "object" && !Array.isArray(value)) {
    const record = value as Record<string, unknown>;

    if (typeof record["path"] === "string") {
      return record["path"];
    }

    for (const item of Object.values(record)) {
      const found = firstPath(item);

      if (found !== null) {
        return found;
      }
    }

    return null;
  }

  if (Array.isArray(value)) {
    for (const item of value) {
      const found = firstPath(item);

      if (found !== null) {
        return found;
      }
    }
  }

  return null;
}

async function stepsOf(
  app: any,
  ref: unknown,
): Promise<Array<{ readonly number: number | null; readonly node: string | null }> | EngineFailure> {
  const listed: Array<{ readonly number: number | null; readonly node: string | null }> = [];
  let after: unknown;

  for (let page = 0; page < PAGE_BOUND; page += 1) {
    const answer = await app.steps(ref, { pageSize: PAGE_SIZE, ...(after !== undefined ? { after } : {}) });
    const kind = String(asRecord(answer).kind ?? "");

    if (kind === "NOT_READ") {
      return listed;
    }

    if (kind !== "FOUND") {
      return { call: "app.steps", detail: JSON.stringify(answer) };
    }

    const value = asRecord(asRecord(answer).value);

    for (const step of value.items as any[]) {
      const number = typeof step.number === "number" ? step.number : null;
      const node = typeof step.node === "string" ? step.node : null;

      if (number !== null || node !== null) {
        listed.push({ number, node });
      }
    }

    after = value.nextPage;

    if (after === undefined) {
      return listed;
    }
  }

  return { call: "app.steps", detail: `more than ${PAGE_BOUND} pages` };
}

async function discoverHookRuns(
  app: any,
  maker: string,
  ref: unknown,
): Promise<Map<string, RunHandle> | EngineFailure> {
  const found = new Map<string, RunHandle>();
  const steps = await stepsOf(app, ref);

  if (isEngineFailure(steps)) {
    return steps;
  }

  for (const step of steps as Array<{ readonly number: number | null; readonly node: string | null }>) {
    const options = step.node !== null ? { node: step.node } : step.number !== null ? { step: step.number } : null;

    if (options === null) {
      continue;
    }

    let answer: unknown;

    try {
      answer = await app.endHooks(ref, options);
    } catch (error) {
      const name = error instanceof Error ? error.name : "";

      if (error instanceof H.PerennialDefect || name === "PerennialDefect" || error instanceof TypeError || error instanceof RangeError) {
        continue;
      }

      throw error;
    }

    if (asRecord(answer).kind !== "FOUND") {
      continue;
    }

    const runs = asRecord(asRecord(asRecord(answer).value).runs) as unknown;

    for (const hookId of runs as any[]) {
      if (asRecord(hookId).kind !== "TASK_RUN_ID") {
        continue;
      }

      const taskRef = H.TaskRunRef.ofId(hookId as never);
      const read = await app.input(taskRef);

      if (asRecord(read).kind !== "FOUND") {
        continue;
      }

      const value = asRecord(asRecord(read).value);

      if (typeof value.text !== "string") {
        continue;
      }

      let data: unknown;

      try {
        data = JSON.parse(value.text) as unknown;
      } catch {
        continue;
      }

      const subject = firstPath(data);

      if (subject === null) {
        continue;
      }

      const path = `${subject}.hook`;

      found.set(path, {
        path,
        kind: "task",
        name: "gen_hook_task",
        workflowRef: null,
        taskRef,
        maker: subject,
      });
    }
  }

  return found;
}

async function indexPass(app: any, pal: Palette): Promise<Map<string, RunHandle> | EngineFailure | RunMadeDuringIndexing> {
  const listed = new Map<string, H.RunSummary>();

  // The ended runs are read last: a run that ends between the lists is in two of them, and its ended row counts.
  for (const filter of [...NOT_ENDED_WORKFLOW_RUNS, H.RunFilter.endedWorkflowRuns({ children: "INCLUDED" })]) {
    const rows = await pages(app, filter);

    if (isEngineFailure(rows)) {
      return rows;
    }

    for (const row of rows as readonly H.RunSummary[]) {
      listed.set(row.runId.toText(), row);
    }
  }

  const found = new Map<string, RunHandle>();
  const makers: Array<{ readonly path: string; readonly ref: unknown }> = [];
  const pathOfRun = new Map<string, string>();

  for (const item of listed.values()) {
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
    pathOfRun.set(item.runId.toText() as string, path);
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

  for (const hook of pal.hookLog.records) {
    if (!found.has(hook.path)) {
      found.set(hook.path, {
        path: hook.path,
        kind: "task",
        name: "gen_hook_task",
        workflowRef: null,
        taskRef: hook.run,
        maker: hook.subject,
      });
    }
  }

  for (const maker of makers) {
    const discovered = await discoverHookRuns(app, maker.path, maker.ref);

    if (isEngineFailure(discovered)) {
      return discovered;
    }

    for (const [path, handle] of (discovered as Map<string, RunHandle>).entries()) {
      if (!found.has(path)) {
        found.set(path, handle);
      }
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

  for (const filter of NOT_ENDED_WORKFLOW_RUNS) {
    const found = await app.ops.listRuns(filter, { pageSize: PAGE_SIZE });

    if (asRecord(found).kind !== "FOUND") {
      return { call: "ops.list_runs", detail: JSON.stringify(found) };
    }

    count += (asRecord(asRecord(found).value).items as unknown[]).length;
  }

  const live = await app.ops.listRuns(H.RunFilter.openTaskRuns({ states: ["CLAIMED", "RUNNING", "CANCELLING"] }), { pageSize: PAGE_SIZE });

  if (asRecord(live).kind !== "FOUND") {
    return { call: "ops.list_runs", detail: JSON.stringify(live) };
  }

  const waiting = await app.ops.listRuns(H.RunFilter.openTaskRuns({ states: ["WAITING"] }), { pageSize: PAGE_SIZE });

  if (asRecord(waiting).kind !== "FOUND") {
    return { call: "ops.list_runs", detail: JSON.stringify(waiting) };
  }

  count += (asRecord(asRecord(live).value).items as unknown[]).length;
  count += (asRecord(asRecord(waiting).value).items as unknown[]).length;

  return count;
}
