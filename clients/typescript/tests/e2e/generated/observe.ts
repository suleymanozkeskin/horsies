// The observation of a driven case: every run by path, every read surface, the ledger, history kinds and attempts,
// in the JSON forms of the Python model.

import * as H from "../../../perennial/src/index.ts";

import { GEN_VERSION } from "./bounds.ts";
import { durableBodies, durableSpecAt } from "./case.ts";
import type { Case, StopSteps } from "./case.ts";
import type { Driven } from "./driver.ts";
import { canonicalJson } from "./json.ts";
import type { JsonObject, JsonValue } from "./json.ts";
import * as ledger from "./ledger.ts";
import type { Palette } from "./palette.ts";
import { PAGE_BOUND, PAGE_SIZE, indexRuns } from "./runs.ts";
import type { EngineFailure, RunHandle } from "./runs.ts";
import { GEN_PUBLISHED } from "./signals.ts";
import { unmodelled, valueJson, viewOfOutcome } from "./views.ts";
import { isInstant } from "../../../perennial/src/engine/value_kinds.ts";
import type { Instant } from "../../../perennial/src/engine/value_kinds.ts";

export const SCHEMA_VERSION = 1;
const NO_WAIT = H.Duration.microseconds(0);
const UNREADABLE: JsonObject = { end: "UNREADABLE" };

function asRecord(value: unknown): any {
  return value as any;
}

function isRecord(value: unknown): value is any {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function observationText(observation: JsonObject): string {
  return canonicalJson(observation);
}

export function endOfOutcome(outcome: unknown): JsonObject {
  const rec = asRecord(outcome);
  const kind = String(rec.kind ?? "");

  if (kind === "COMPLETED") {
    return { end: "COMPLETED", value: valueJson(rec.value) };
  }

  if (kind === "STILL_OPEN") {
    return { end: "OPEN" };
  }

  if (kind === "NOT_COMPLETED" && String(asRecord(rec.reason).kind ?? "") === "CANCELLED") {
    const view = viewOfOutcome(outcome);

    if (view.class === "cancelled" && (view.cause === "parent_ended" || view.cause === "operator")) {
      return { end: "CANCELLED", cause: view.cause };
    }

    return { end: "CANCELLED", cause: unmodelled(outcome) };
  }

  return { end: "FAILED", view: viewOfOutcome(outcome) };
}

function trailOfEnd(outcome: unknown): JsonValue[] | null {
  if (!isRecord(outcome)) {
    return null;
  }

  if (outcome.kind !== "GEN_ERROR" || !Array.isArray(outcome.trail)) {
    return null;
  }

  return outcome.trail.map((entry: any) => {
    if (typeof entry !== "string") {
      return valueJson(entry);
    }

    try {
      return JSON.parse(entry) as JsonValue;
    } catch {
      return entry;
    }
  });
}

function stateJson(read: unknown): JsonObject {
  const rec = asRecord(read);

  if (String(rec.kind ?? "") !== "FOUND") {
    return { state: "UNREADABLE", text: JSON.stringify(read) };
  }

  const value = asRecord(rec.value);
  const status = asRecord(value.state);
  const kind = String(status.kind ?? "");
  const isTask = "taskName" in value;
  const found: JsonObject = {};

  if (isTask) {
    if (kind === "OPEN") {
      found.state = "TaskRunOpen";
    } else {
      found.state = "RunEnded";
      found.end = String(status.end);
    }

    return found;
  }

  switch (kind) {
    case "OPEN":
      found.state = "WorkflowRunOpen";
      break;
    case "PAUSED":
      found.state = "WorkflowRunPaused";
      break;
    case "QUARANTINED":
      found.state = "WorkflowRunQuarantined";
      break;
    case "QUARANTINED_WHILE_PAUSED":
      found.state = "WorkflowRunQuarantinedWhilePaused";
      break;
    default:
      found.state = "RunEnded";
      found.end = String(status.end);
      break;
  }

  return found;
}

function causeJson(cause: unknown): JsonValue {
  if (cause === null || cause === undefined) {
    return null;
  }

  if (typeof cause === "string") {
    return cause;
  }

  if (cause !== null && typeof cause === "object" && !Array.isArray(cause)) {
    const causeRec = cause as { readonly kind?: unknown };

    if (causeRec.kind === "DECLARED_ERROR_CODE") {
      return "DeclaredErrorCode";
    }

    if (causeRec.kind === "STOPPED_AT_STOP_REQUEST") {
      return "StoppedAtStopRequest";
    }
  }

  return String(cause);
}

function historyEventJson(event: unknown): JsonObject {
  const rec = asRecord(event);
  const kind = String(rec.kind ?? "");

  switch (kind) {
    case "WORKFLOW_RUN_STARTED_EVENT":
      return {
        event: "WorkflowRunStarted",
        workflow_name: rec.workflowName,
        workflow_version: rec.workflowVersion,
      };
    case "WORKFLOW_RUN_ENDED_EVENT": {
      const ended = asRecord(rec.ended);

      return {
        event: "WorkflowRunEnded",
        end: ended.end,
        cause: ended.end === "COMPLETED" ? null : causeJson(ended.cause),
      };
    }

    case "SIGNAL_ACCEPTED_EVENT":
      return { event: "SignalAccepted", signal: rec.signal, delivery: rec.delivery };
    case "SIGNAL_CONSUMED_EVENT":
      return { event: "SignalConsumed", signal: rec.signal, step: rec.step };
    case "SIGNAL_NOT_CONSUMED_AT_END_EVENT":
      return { event: "SignalNotConsumedAtEnd", signal: rec.signal };
    case "WAKE_UP_ENDED_EVENT":
      return {
        event: "WakeUpEnded",
        generation: rec.generation,
        steps_recorded: rec.stepsRecorded,
        ended_how: rec.endedHow,
        exit_kind: rec.exitKind ?? null,
        exit_value: rec.exitValue ?? null,
      };
    case "WORKFLOW_RUN_STATE_CHANGED_EVENT":
      return { event: "WorkflowRunStateChanged", state: rec.state, cause: rec.cause };
    case "WORKFLOW_RUN_QUARANTINED_EVENT":
      return { event: "WorkflowRunQuarantined", reason: rec.reason };
    case "COMMAND_APPLIED_EVENT": {
      const found: JsonObject = {
        event: "CommandApplied",
        command: rec.command,
        reason: rec.reason ?? "",
      };

      if (rec.issuedBy === undefined) {
        found.issued_by = null;
      }

      return found;
    }

    case "END_REQUESTED_EVENT":
      return { event: "EndRequested", reason: rec.reason };
    case "END_HOOK_NOT_STARTED_EVENT":
      return {
        event: "EndHookNotStarted",
        step: rec.step ?? null,
        hook: rec.hook,
        code: rec.code,
      };
    case "STEP_RECORDED_EVENT":
      return { event: "StepRecorded", step: rec.step, kind: rec.stepKind, state: rec.state };
    case "CHILD_STEP_KEPT_RUNNING_EVENT":
      return { event: "ChildStepKeptRunning", step: rec.step };
    case "DUPLICATE_INBOX_ITEM_DROPPED_EVENT":
      return { event: "DuplicateInboxItemDropped", item_kind: rec.itemKind };
    case "VERSION_MOVED_EVENT":
      return { event: "VersionMoved", version: rec.version };
    case "VERSION_MOVE_REFUSED_EVENT":
      return { event: "VersionMoveRefused", version: rec.version, detail: rec.detail };
    default:
      return { event: kind };
  }
}

function stepJson(step: unknown): JsonObject {
  const rec = asRecord(step);
  const state = String(rec.state ?? "");
  const node = rec.node ?? null;

  if (state === "PENDING" || state === "READY" || state === "STARTED") {
    return {
      event: "StepOpen",
      number: rec.number,
      node,
      kind: rec.kind,
      state,
    };
  }

  if (state === "ENDED") {
    return {
      event: "StepEnded",
      number: rec.number,
      node,
      kind: rec.kind,
      end: rec.end,
    };
  }

  if (state === "SKIPPED") {
    return {
      event: "StepSkipped",
      number: rec.number,
      node,
      kind: rec.kind,
      state: "SKIPPED",
    };
  }

  return {
    event: "StepKeptRunning",
    number: rec.number,
    node,
    kind: rec.kind,
    state: "KEPT_RUNNING",
  };
}

type ReadDefects = JsonObject[];

async function readOrDefect<T>(
  defects: ReadDefects,
  call: string,
  subject: string,
  make: () => Promise<T>,
): Promise<T | undefined> {
  try {
    return await make();
  } catch (error) {
    const rec = isRecord(error) ? error : {};
    const name = String(rec.name ?? (error instanceof Error ? error.name : ""));

    if (error instanceof H.PerennialDefect || name === "PerennialDefect") {
      defects.push({
        call,
        subject,
        text: error instanceof Error ? error.message : String(error),
      });

      return undefined;
    }

    throw error;
  }
}

async function history(
  app: any,
  ref: unknown,
  defects: ReadDefects,
  subject: string,
): Promise<JsonObject[] | EngineFailure | null> {
  const events: JsonObject[] = [];
  let after: unknown;

  for (let page = 0; page < PAGE_BOUND; page += 1) {
    const found = await readOrDefect(defects, "app.history", subject, () =>
      app.history(ref, { pageSize: PAGE_SIZE, ...(after !== undefined ? { after } : {}) }),
    );

    if (found === undefined) {
      return null;
    }

    if (asRecord(found).kind !== "FOUND") {
      return { call: "app.history", detail: JSON.stringify(found) };
    }

    const value = asRecord(asRecord(found).value);

    for (const item of value.items as any[]) {
      events.push(historyEventJson(item.event));
    }

    after = value.nextPage;

    if (after === undefined) {
      return events;
    }
  }

  return { call: "app.history", detail: `more than ${PAGE_BOUND} pages` };
}

async function steps(
  app: any,
  ref: unknown,
  defects: ReadDefects,
  subject: string,
): Promise<JsonObject[] | EngineFailure | null> {
  const items: JsonObject[] = [];
  let after: unknown;

  for (let page = 0; page < PAGE_BOUND; page += 1) {
    const found = await readOrDefect(defects, "app.steps", subject, () =>
      app.steps(ref, { pageSize: PAGE_SIZE, ...(after !== undefined ? { after } : {}) }),
    );

    if (found === undefined) {
      return null;
    }

    const kind = String(asRecord(found).kind ?? "");

    if (kind === "NOT_READ") {
      const reason = asRecord(asRecord(found).reason);
      const reasonKind = String(reason.kind ?? "");

      if (reasonKind === "GRAPH_NOT_BUILT_YET") {
        return items;
      }

      if (reasonKind === "DEPLOY_ERROR") {
        defects.push({
          call: "app.steps",
          subject,
          text: `DeployError ${String(reason.code)}: ${String(reason.detail)}`,
        });

        return null;
      }
    }

    if (kind !== "FOUND") {
      return { call: "app.steps", detail: JSON.stringify(found) };
    }

    const value = asRecord(asRecord(found).value);

    for (const step of value.items as unknown[]) {
      items.push(stepJson(step));
    }

    after = value.nextPage;

    if (after === undefined) {
      return items;
    }
  }

  return { call: "app.steps", detail: `more than ${PAGE_BOUND} pages` };
}

function attemptErrorCode(error: unknown): string {
  const rec = asRecord(error);
  const code = String(rec.code ?? "");

  if (code !== "GEN_ERROR") {
    return code;
  }

  const data = isRecord(rec.data) ? rec.data : null;

  if (data !== null && typeof data.text === "string") {
    try {
      const parsed: unknown = JSON.parse(data.text);

      if (isRecord(parsed) && typeof parsed.error_code === "string") {
        return parsed.error_code;
      }
    } catch {
      return code;
    }
  }

  const direct = declaredCode(error);

  if (direct !== null) {
    return direct;
  }

  return code;
}

function declaredCode(value: unknown): string | null {
  if (!isRecord(value)) {
    return null;
  }

  if (typeof value.error_code === "string") {
    return value.error_code;
  }

  const data = value.data;

  if (isRecord(data) && typeof data.text === "string") {
    try {
      const parsed: unknown = JSON.parse(data.text);

      if (isRecord(parsed) && typeof parsed.error_code === "string") {
        return parsed.error_code;
      }
    } catch {
      return null;
    }
  }

  return null;
}

function attemptJson(attempt: unknown): JsonObject {
  const rec = asRecord(attempt);
  const found: JsonObject = { n: rec.number ?? null };

  if (String(rec.kind ?? "") !== "ENDED") {
    found.end = "open";

    return found;
  }

  const end = asRecord(rec.end);
  const endKind = String(end.kind ?? "");

  switch (endKind) {
    case "ATTEMPT_COMPLETED":
      found.end = "completed";
      break;
    case "ATTEMPT_FAILED":
      found.end = "failed";
      found.error_code = attemptErrorCode(end.error);
      break;
    case "ATTEMPT_ENDED_BY_ENGINE":
      found.end = "ended_by_engine";
      found.code = String(end.code);
      break;
    case "ATTEMPT_CANCELLED":
      found.end = "cancelled";
      found.cause = String(end.cause);
      break;
    default:
      found.end = "open";
      break;
  }

  return found;
}

async function publishedOf(app: any, ref: unknown, defects: ReadDefects, subject: string): Promise<JsonObject> {
  const found = await readOrDefect(defects, "app.published", subject, () => app.published(ref, GEN_PUBLISHED));

  if (found === undefined) {
    return { state: "UNREADABLE", text: "None" };
  }

  const rec = asRecord(found);

  if (rec.kind === "PUBLISHED") {
    return { state: "published", text: asRecord(rec.value).text };
  }

  if (rec.kind === "NOT_PUBLISHED_YET") {
    return { state: "none" };
  }

  return { state: "UNREADABLE", text: JSON.stringify(found) };
}

async function observeWorkflow(app: any, handle: RunHandle, defects: ReadDefects): Promise<JsonObject | EngineFailure> {
  const ref = handle.workflowRef;
  const ended = await readOrDefect(defects, "app.wait", handle.path, () => app.wait(ref, { maxWait: NO_WAIT }));
  const hist = await history(app, ref, defects, handle.path);

  if (hist !== null && !Array.isArray(hist)) {
    return hist;
  }

  const stepList = await steps(app, ref, defects, handle.path);

  if (stepList !== null && !Array.isArray(stepList)) {
    return stepList;
  }

  const state = await readOrDefect(defects, "app.state", handle.path, () => app.state(ref));
  const published = handle.kind === "graph" ? null : await publishedOf(app, ref, defects, handle.path);
  const version = asRecord(ref).workflowVersion ?? asRecord(ref).workflow_version ?? null;

  return {
    form: handle.kind,
    name: handle.name,
    version,
    maker: handle.maker,
    end: ended === undefined ? UNREADABLE : endOfOutcome(ended),
    trail: ended === undefined ? null : trailOfEnd(ended),
    state: state === undefined ? null : stateJson(state),
    history: hist,
    steps: stepList,
    published,
  };
}

export function readsJson(records: readonly { readonly path: string; readonly position: number; readonly kind: string; readonly answer: string }[]): JsonObject[] {
  const grouped = new Map<string, { readonly path: string; readonly position: number; readonly kind: string; readonly answers: string[] }>();

  for (const record of records) {
    const key = `${record.path}\u0000${String(record.position)}\u0000${record.kind}`;
    const existing = grouped.get(key);

    if (existing === undefined) {
      grouped.set(key, {
        path: record.path,
        position: record.position,
        kind: record.kind,
        answers: [record.answer],
      });
    } else {
      existing.answers.push(record.answer);
    }
  }

  const ordered = [...grouped.values()].sort((left, right) => {
    if (left.path !== right.path) {
      return left.path < right.path ? -1 : 1;
    }

    if (left.position !== right.position) {
      return left.position - right.position;
    }

    return left.kind < right.kind ? -1 : left.kind > right.kind ? 1 : 0;
  });

  return ordered.map((item) => ({
    path: item.path,
    position: item.position,
    kind: item.kind,
    executions: item.answers.length,
    distinct: new Set(item.answers).size,
    record: item.kind === "record" ? item.answers[0] ?? null : null,
  }));
}

async function observeTask(
  app: any,
  handle: RunHandle,
  defects: ReadDefects,
  firstBegins: Map<string, Instant>,
): Promise<JsonObject | EngineFailure> {
  const ref = handle.taskRef;
  const ended = await readOrDefect(defects, "app.wait", handle.path, () => app.wait(ref, { maxWait: NO_WAIT }));
  const attempts = await readOrDefect(defects, "app.attempts", handle.path, () => app.attempts(ref));
  const state = await readOrDefect(defects, "app.state", handle.path, () => app.state(ref));

  if (attempts !== undefined && asRecord(attempts).kind !== "FOUND") {
    return { call: "app.attempts", detail: JSON.stringify(attempts) };
  }

  let attemptsOut: JsonObject[] | null = null;

  if (attempts !== undefined) {
    const list = asRecord(attempts).value as readonly unknown[];

    for (const attempt of list) {
      const rec = asRecord(attempt);

      if (rec.number === 1 && isInstant(rec.beganAt)) {
        firstBegins.set(handle.path, rec.beganAt);
      }
    }

    attemptsOut = list.map((attempt) => attemptJson(attempt));
  }

  let view: JsonObject;

  if (ended === undefined) {
    view = { class: "unreadable" };
  } else if (String(asRecord(ended).kind) === "STILL_OPEN") {
    view = { class: "open" };
  } else {
    view = viewOfOutcome(ended);
  }

  return {
    name: handle.name,
    maker: handle.maker,
    end: ended === undefined ? UNREADABLE : endOfOutcome(ended),
    view,
    state: state === undefined ? null : stateJson(state),
    attempts: attemptsOut,
  };
}

/// The rank of each run by the microsecond at which its first attempt began. Runs that begin in one microsecond tie.
export function beginRanksOf(firstBegins: Map<string, Instant>): JsonObject {
  const instants = [...new Set([...firstBegins.values()].map((began) => Number(began.epochMicroseconds)))].sort((a, b) => a - b);
  const position = new Map<number, number>();

  instants.forEach((instant, index) => position.set(instant, index));

  const paths = [...firstBegins.keys()].sort();
  const found: JsonObject = {};

  for (const path of paths) {
    const began = firstBegins.get(path);

    if (began !== undefined) {
      found[path] = position.get(Number(began.epochMicroseconds)) ?? 0;
    }
  }

  return found;
}

async function ledgerJson(url: string): Promise<JsonObject> {
  const numbers = new Map<string, number>();

  const numberOf = (key: string): number => {
    const existing = numbers.get(key);

    if (existing !== undefined) {
      return existing;
    }

    const next = numbers.size;

    numbers.set(key, next);

    return next;
  };

  const starts = (await ledger.detailedBodyStarts(url)).map((d) => ({
    step_kind: d.body,
    path: d.key,
    attempt: d.attempt,
    operation: numberOf(d.operationKey),
    has_run_id: d.taskRunId !== null,
    input_digest: d.inputDigest === null ? null : (JSON.parse(d.inputDigest) as JsonValue),
  }));

  const effects = (await ledger.effects(url)).map((e) => ({
    step_kind: e.effect,
    path: e.key,
    attempt: e.attempt,
    operation: numberOf(e.operationKey),
  }));

  const repeats = (await ledger.repeats(url)).map((r) => ({
    step_kind: r.effect,
    path: r.key,
    attempt: r.attempt,
    operation: numberOf(r.operationKey),
  }));

  const dbRows = await ledger.dbRowCounts(url);

  return { starts, effects, repeats, db_rows: dbRows };
}

/** A `StopSteps` records no view in its body: the views are the final views of the stopped steps, as the observer reads
 * them. Every completed end value that is the summary of a durable run gets them: the end value of the durable run
 * itself, and the end value of a graph that repeats it as its output. */
function stopViews(case_: Case, runs: Record<string, JsonObject>, works: Record<string, JsonObject>): void {
  for (const run of Object.values(runs)) {
    const end = run.end;

    if (!isRecord(end) || end.end !== "COMPLETED") {
      continue;
    }

    const value = end.value;

    if (isRecord(value) && Array.isArray(value.entries)) {
      fillSummaryStopViews(case_, value, works);
    }
  }
}

/** Sets `views` on the `StopSteps` entries of the durable run summary `summary`, named by its `path`. */
function fillSummaryStopViews(case_: Case, summary: JsonObject, works: Record<string, JsonObject>): void {
  const path = summary.path;

  if (typeof path !== "string") {
    throw new Error("a run summary with entries has no path text");
  }

  const spec = durableSpecAt(case_.program, path);

  if (spec === null) {
    return;
  }

  const lastBody = durableBodies(spec).at(-1) ?? [];
  const labelToPath = new Map<string, string>();

  for (const stmt of lastBody) {
    if (stmt.t === "StartStep") {
      labelToPath.set(stmt.label, stmt.work.path);
    }
  }

  const entries = summary.entries;

  if (!Array.isArray(entries)) {
    throw new Error(`${path}: the summary entries are not a list`);
  }

  for (const entry of entries) {
    if (!isRecord(entry)) {
      continue;
    }

    const stmt = lastBody[Number(entry.i)];

    if (stmt === undefined || stmt.t !== "StopSteps") {
      continue;
    }

    entry.views = (stmt as StopSteps).labels.map((label) => {
      const workPath = labelToPath.get(label);

      if (workPath === undefined) {
        throw new Error(`${path}: stop label ${label} names no step`);
      }

      const work = works[workPath];

      if (work === undefined) {
        throw new Error(`${path}: no task run for stopped step ${workPath}`);
      }

      return work.view as JsonValue;
    });
  }
}

export async function observe(
  case_: Case,
  pal: Palette,
  app: any,
  url: string,
  driven: Driven,
): Promise<JsonObject | EngineFailure> {
  const indexed = await indexRuns(app, pal);

  if (!(indexed instanceof Map)) {
    return indexed;
  }

  const runs: Record<string, JsonObject> = {};
  const works: Record<string, JsonObject> = {};
  const defects: ReadDefects = [];
  const firstBegins = new Map<string, Instant>();
  const paths = [...indexed.keys()].sort();

  for (const path of paths) {
    const handle = indexed.get(path);

    if (handle === undefined) {
      continue;
    }

    const observed = handle.kind === "task"
      ? await observeTask(app, handle, defects, firstBegins)
      : await observeWorkflow(app, handle, defects);

    if (!isRecord(observed) || (observed as { readonly call?: unknown }).call !== undefined) {
      return observed as unknown as EngineFailure;
    }

    if (handle.kind === "task") {
      works[path] = observed;
    } else {
      runs[path] = observed;
    }
  }

  stopViews(case_, runs, works);

  const openRuns = Object.entries({ ...runs, ...works })
    .filter(([, run]) => isRecord(run.end) && run.end.end === "OPEN")
    .map(([path]) => path)
    .sort();

  return {
    schema: SCHEMA_VERSION,
    seed: case_.seed,
    gen_version: GEN_VERSION,
    mode: case_.mode,
    runtime: case_.runtime,
    drive: {
      started_how: driven.started_how,
      send_started_how: driven.send_started_how,
      steps: driven.steps,
      ended_all: driven.ended_all,
      windows: driven.windows.map((w) => ({
        window: w.window,
        working_steps: w.working_steps,
        advances: w.advances,
      })),
    },
    faults: driven.faults.map((f) => ({
      step_index: f.step_index,
      point: f.point,
      armed_at_step: f.armed_at_step,
      fired_at_step: f.fired_at_step,
      superseded: f.superseded,
    })),
    events: driven.events.map((e) => ({
      index: e.index,
      window: e.window,
      outcome: e.outcome,
      answer: e.answer,
    })),
    runs,
    works,
    ledger: await ledgerJson(url),
    begin_ranks: beginRanksOf(firstBegins),
    reads: readsJson(pal.readLog.records),
    open_runs: openRuns,
    read_defects: defects,
  };
}
