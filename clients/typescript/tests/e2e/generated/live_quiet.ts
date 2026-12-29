// The quiet state of a live run: every open run waits for an outside cause and no task run is open.

import * as H from "../../../perennial/src/index.ts";

import type { Palette } from "./palette.ts";
import { PAGE_BOUND, PAGE_SIZE, indexRuns } from "./runs.ts";
import type { EngineFailure, RunHandle } from "./runs.ts";
import { isInstant } from "../../../perennial/src/engine/value_kinds.ts";
import type { Instant } from "../../../perennial/src/engine/value_kinds.ts";

export interface Quiet {
  readonly kind: "quiet";
  readonly openRuns: readonly string[];
}

export interface Busy {
  readonly kind: "busy";
  readonly subject: string;
  readonly cause: string;
}

export interface QuietDefect {
  readonly kind: "quiet_defect";
  readonly call: string;
  readonly subject: string;
  readonly text: string;
}

export type QuietRead = Quiet | Busy | QuietDefect | EngineFailure;

const WAITING_WAKE_UP_ENDS: ReadonlySet<string> = new Set(["SUSPENDED", "RE_ARMED", "QUARANTINED_WORKFLOW_RUN"]);
const IN_FLIGHT_CODES: ReadonlySet<string> = new Set(["CLAIMED", "RUNNING", "CANCELLING"]);

function asRecord(value: unknown): any {
  return value as any;
}

function isEngineFailure(value: unknown): value is EngineFailure {
  return value !== null && typeof value === "object" && (value as { readonly call?: unknown }).call !== undefined
    && (value as { readonly detail?: unknown }).detail !== undefined;
}

function isDefect(error: unknown): boolean {
  const name = error instanceof Error ? error.name : "";

  return error instanceof H.PerennialDefect || name === "PerennialDefect";
}

async function pageTaskRuns(app: any): Promise<any[] | EngineFailure> {
  const items: any[] = [];
  let after: unknown;

  for (let page = 0; page < PAGE_BOUND; page += 1) {
    const found = await app.ops.listRuns(H.RunFilter.openTaskRuns(), {
      pageSize: PAGE_SIZE,
      ...(after !== undefined ? { after } : {}),
    });

    if (asRecord(found).kind !== "FOUND") {
      return { call: "ops.list_runs", detail: JSON.stringify(found) };
    }

    const value = asRecord(asRecord(found).value);

    items.push(...(value.items as any[]));
    after = value.nextPage;

    if (after === undefined) {
      return items;
    }
  }

  return { call: "ops.list_runs", detail: `more than ${PAGE_BOUND} pages` };
}

async function openTaskRuns(app: any): Promise<string[] | EngineFailure> {
  const listed = await pageTaskRuns(app);

  if (isEngineFailure(listed)) {
    return listed;
  }

  const found: string[] = [];

  for (const item of listed as any[]) {
    if (item.kind !== "TASK") {
      continue;
    }

    const state = asRecord(item.state);
    const code = String(state.code ?? "");

    if (state.kind === "OPEN" && code === "WAITS_FOR_WORKFLOW_RUN") {
      continue;
    }

    found.push(`${String(item.name)} ${String(state.text ?? code)}`);
  }

  return found;
}

export async function inFlightTaskRuns(app: any): Promise<number | EngineFailure> {
  const listed = await pageTaskRuns(app);

  if (isEngineFailure(listed)) {
    return listed;
  }

  let count = 0;

  for (const item of listed as any[]) {
    if (item.kind !== "TASK") {
      continue;
    }

    const state = asRecord(item.state);

    if (state.kind === "OPEN" && IN_FLIGHT_CODES.has(String(state.code ?? ""))) {
      count += 1;
    }
  }

  return count;
}

interface HistoryEntry {
  readonly at: Instant;
  readonly event: any;
}

async function readHistory(app: any, handle: RunHandle): Promise<HistoryEntry[] | QuietDefect | EngineFailure> {
  const ref = handle.workflowRef;
  const events: HistoryEntry[] = [];
  let after: unknown;

  for (let page = 0; page < PAGE_BOUND; page += 1) {
    let found: unknown;

    try {
      found = await app.history(ref, { pageSize: PAGE_SIZE, ...(after !== undefined ? { after } : {}) });
    } catch (error) {
      if (isDefect(error)) {
        return {
          kind: "quiet_defect",
          call: "app.history",
          subject: handle.path,
          text: error instanceof Error ? error.message : String(error),
        };
      }

      throw error;
    }

    if (asRecord(found).kind !== "FOUND") {
      return { call: "app.history", detail: JSON.stringify(found) };
    }

    const value = asRecord(asRecord(found).value);

    for (const item of value.items as any[]) {
      events.push({ at: asRecord(item).at as Instant, event: asRecord(item).event });
    }

    after = value.nextPage;

    if (after === undefined) {
      return events;
    }
  }

  return { call: "app.history", detail: `more than ${PAGE_BOUND} pages` };
}

async function taskEndTime(app: any, handle: RunHandle): Promise<Instant | null | QuietDefect | EngineFailure> {
  let found: unknown;

  try {
    found = await app.attempts(handle.taskRef);
  } catch (error) {
    if (isDefect(error)) {
      return {
        kind: "quiet_defect",
        call: "app.attempts",
        subject: handle.path,
        text: error instanceof Error ? error.message : String(error),
      };
    }

    throw error;
  }

  if (asRecord(found).kind !== "FOUND") {
    return { call: "app.attempts", detail: JSON.stringify(found) };
  }

  let latest: Instant | null = null;

  for (const attempt of asRecord(found).value as any[]) {
    if (asRecord(attempt).kind !== "ENDED") {
      continue;
    }

    const end = asRecord(asRecord(attempt).end);
    const endedAt = end.endedAt as Instant | undefined;

    if (isInstant(endedAt) && (latest === null || endedAt.toDate().getTime() > latest.toDate().getTime())) {
      latest = endedAt;
    }
  }

  return latest;
}

interface Sweep {
  readonly openTasks: readonly string[];
  readonly histories: ReadonlyMap<string, readonly HistoryEntry[]>;
  readonly taskEnds: ReadonlyMap<string, Instant | null>;
  readonly makers: ReadonlyMap<string, string | null>;
}

function fingerprint(sweep: Sweep): string {
  return JSON.stringify({
    openTasks: [...sweep.openTasks].sort(),
    histories: [...sweep.histories.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([path, events]) => [path, events.length]),
    taskEnds: [...sweep.taskEnds.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([path, ended]) => [path, ended === null ? null : ended.toDate().getTime()]),
  });
}

async function sweep(app: any, pal: Palette): Promise<Sweep | QuietDefect | EngineFailure> {
  const indexed = await indexRuns(app, pal);

  if (!(indexed instanceof Map)) {
    return indexed;
  }

  const histories = new Map<string, readonly HistoryEntry[]>();
  const taskEnds = new Map<string, Instant | null>();
  const makers = new Map<string, string | null>();
  const paths = [...indexed.keys()].sort();

  for (const path of paths) {
    const handle = indexed.get(path);

    if (handle === undefined) {
      continue;
    }

    makers.set(path, handle.maker);

    if (handle.workflowRef !== null) {
      const read = await readHistory(app, handle);

      if (!Array.isArray(read)) {
        return read;
      }

      histories.set(path, read);
    } else {
      const endedAt = await taskEndTime(app, handle);

      if (isInstant(endedAt) || endedAt === null) {
        taskEnds.set(path, endedAt);
      } else {
        return endedAt;
      }
    }
  }

  const openTasks = await openTaskRuns(app);

  if (isEngineFailure(openTasks)) {
    return openTasks;
  }

  return { openTasks: openTasks as string[], histories, taskEnds, makers };
}

export function judgeSweep(sweepValue: Sweep): Quiet | Busy {
  if (sweepValue.openTasks.length > 0) {
    return { kind: "busy", subject: "task runs", cause: sweepValue.openTasks.join("; ") };
  }

  const ends = new Map<string, Instant | null>();

  for (const [path, events] of sweepValue.histories) {
    let ended: Instant | null = null;

    for (const entry of events) {
      if (entry.event.kind === "WORKFLOW_RUN_ENDED_EVENT") {
        ended = entry.at;
        break;
      }
    }

    ends.set(path, ended);
  }

  const causes = new Map<string, Instant[]>();

  for (const path of sweepValue.histories.keys()) {
    causes.set(path, []);
  }

  for (const [path, events] of sweepValue.histories) {
    for (const entry of events) {
      if (entry.event.kind === "SIGNAL_ACCEPTED_EVENT") {
        causes.get(path)?.push(entry.at);
      }
    }
  }

  for (const [path, maker] of sweepValue.makers) {
    if (maker === null) {
      continue;
    }

    const endedAt = sweepValue.taskEnds.has(path) ? sweepValue.taskEnds.get(path) : ends.get(path);

    if (endedAt !== null && endedAt !== undefined && causes.has(maker)) {
      causes.get(maker)?.push(endedAt);
    }
  }

  const waiting = new Set<string>();
  const paths = [...sweepValue.histories.keys()].sort();

  for (const path of paths) {
    const ended = ends.get(path);

    if (ended !== null && ended !== undefined) {
      continue;
    }

    const events = sweepValue.histories.get(path) ?? [];

    if (events.length === 0) {
      return { kind: "busy", subject: path, cause: "the run has no history" };
    }

    const last = events[events.length - 1];

    if (last === undefined || last.event.kind !== "WAKE_UP_ENDED_EVENT") {
      return { kind: "busy", subject: path, cause: "the last history event is not a wake-up end" };
    }

    const endedHow = String(last.event.endedHow);

    if (!WAITING_WAKE_UP_ENDS.has(endedHow)) {
      return { kind: "busy", subject: path, cause: `the last wake-up ended ${endedHow}` };
    }

    if (endedHow === "QUARANTINED_WORKFLOW_RUN") {
      waiting.add(path);
      continue;
    }

    const causeTimes = causes.get(path) ?? [];

    if (causeTimes.length > 0) {
      const latestCause = Math.max(...causeTimes.map((date) => date.toDate().getTime()));
      const beganAt = (last.event.beganAt as Instant).toDate().getTime();

      if (beganAt <= latestCause) {
        return { kind: "busy", subject: path, cause: "a cause came after the last wake-up began" };
      }
    }

    waiting.add(path);
  }

  return { kind: "quiet", openRuns: [...waiting].sort() };
}

function isProblem(value: unknown): value is QuietDefect | EngineFailure {
  return value !== null && typeof value === "object" && !Array.isArray(value) && !(value instanceof Map)
    && ((value as { readonly kind?: unknown }).kind === "quiet_defect" || isEngineFailure(value));
}

export async function readQuiet(app: any, pal: Palette): Promise<QuietRead> {
  const first = await sweep(app, pal);

  if (isProblem(first)) {
    return first;
  }

  const judged = judgeSweep(first as Sweep);

  if (judged.kind === "busy") {
    return judged;
  }

  const second = await sweep(app, pal);

  if (isProblem(second)) {
    return second;
  }

  if (fingerprint(first as Sweep) !== fingerprint(second as Sweep)) {
    return { kind: "busy", subject: "runs", cause: "the state changed between two reads" };
  }

  return judged;
}
