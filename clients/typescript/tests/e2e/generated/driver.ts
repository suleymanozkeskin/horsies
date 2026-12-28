// The driver of a case on the TypeScript test runtime: the time grid, outside events and faults.

import * as H from "../../../perennial/src/index.ts";

import {
  EVENT_HEADROOM_SECONDS,
  IDLE_STEPS,
  MAX_WINDOWS,
  RUN_TO_IDLE_REAL_SECONDS_MAXIMUM,
  SETTLE_STEP_SECONDS,
  SETTLE_ZONE_SECONDS,
  TIME_UNIT_SECONDS,
  WINDOW_REAL_SECONDS_MAXIMUM,
} from "./bounds.ts";
import { runInput, workInputOf } from "./case.ts";
import type { Case, Event, Fault, RepeatStart, SendKey, SendSignal } from "./case.ts";
import type { Palette } from "./palette.ts";
import { KEY_KEEP_LONG_UNITS } from "./tasks.ts";
import { indexRuns, openRunCount } from "./runs.ts";
import type { EngineFailure, RunHandle } from "./runs.ts";
import type { Instant } from "../../../perennial/src/engine/value_kinds.ts";

export interface FaultReport {
  readonly step_index: number;
  readonly point: string;
  readonly armed_at_step: number | null;
  readonly fired_at_step: number | null;
  readonly superseded: boolean;
}

export type DeliveryOutcome =
  | "delivered"
  | "buffered"
  | "duplicate"
  | "conflict"
  | "buffer_full"
  | "run_ended"
  | "run_ending"
  | "not_sent"
  | "replayed"
  | "key_conflict"
  | "maybe_started"
  | "applied"
  | "already_in_target_state"
  | "run_already_ended"
  | "not_allowed_in_state"
  | "move_recorded"
  | "version_not_registered"
  | "version_move_changes_run_limit"
  | "version_move_drops_buffered_signal";

export type StartedHow = "started" | "replayed" | "maybe_started";

export type SendStartedHow = "sent" | "replayed" | "maybe_started";

export interface EventReport {
  readonly index: number;
  readonly window: number;
  readonly outcome: DeliveryOutcome;
  readonly answer: string;
}

export interface WindowReport {
  readonly window: number;
  readonly working_steps: number;
  readonly advances: number;
  readonly real_seconds: number;
}

export interface Driven {
  readonly kind: "driven";
  readonly root: RunHandle;
  readonly started_how: StartedHow;
  readonly send_started_how: SendStartedHow | null;
  readonly steps: number;
  readonly windows: readonly WindowReport[];
  readonly faults: readonly FaultReport[];
  readonly events: readonly EventReport[];
  readonly ended_all: boolean;
}

export interface GridViolation {
  readonly kind: "grid_violation";
  readonly window: number;
  readonly cause: "step_cap" | "work_after_zone" | "work_after_idle" | "window_too_slow" | "run_to_idle_too_slow" | "clock_behind";
  readonly detail: string;
}

export interface DriverEngineFailure extends EngineFailure {
  readonly kind: "driver_engine_failure";
}

export type DriveResult = Driven | GridViolation | DriverEngineFailure;

function asRecord(value: unknown): any {
  return value as any;
}

function engineFailure(call: string, detail: string): DriverEngineFailure {
  return { kind: "driver_engine_failure", call, detail };
}

function isEngineFailure(value: unknown): value is DriverEngineFailure {
  return value !== null && typeof value === "object" && (value as { readonly kind?: unknown }).kind === "driver_engine_failure";
}

class StepCap {}

class Counter {
  steps = 0;
  pending: Array<{ readonly index: number; readonly fault: Fault }>;
  armed: { readonly index: number; readonly fault: Fault } | null = null;
  readonly reports: FaultReport[];
  baseline: ReadonlySet<string> = new Set();
  /** The latest test time after a window start at which a step did work, over all windows so far. */
  latestWorkMs = 0;

  constructor(faults: readonly Fault[]) {
    this.pending = faults
      .map((fault, index) => ({ index, fault }))
      .sort((left, right) => left.fault.step_index - right.fault.step_index || left.index - right.index);
    this.reports = faults.map((fault) => ({
      step_index: fault.step_index,
      point: fault.point,
      armed_at_step: null,
      fired_at_step: null,
      superseded: false,
    }));
  }

  takeDue(): Array<{ readonly index: number; readonly fault: Fault }> {
    const due = this.pending.filter((item) => item.fault.step_index === this.steps);

    this.pending = this.pending.filter((item) => item.fault.step_index !== this.steps);

    return due;
  }

  mark(index: number, flags: { readonly armed?: boolean; readonly fired?: boolean; readonly superseded?: boolean }): void {
    const report = this.reports[index];

    if (report === undefined) {
      return;
    }

    this.reports[index] = {
      step_index: report.step_index,
      point: report.point,
      armed_at_step: flags.armed === true ? this.steps : report.armed_at_step,
      fired_at_step: flags.fired === true ? this.steps : report.fired_at_step,
      superseded: flags.superseded === true ? true : report.superseded,
    };
  }
}

async function liveWorkerIds(app: any): Promise<ReadonlySet<string> | DriverEngineFailure> {
  const health = await app.ops.health();

  if (asRecord(health).kind !== "FOUND") {
    return engineFailure("ops.health", JSON.stringify(health));
  }

  const workers = asRecord(asRecord(health).value).workers as any[];

  return new Set(
    workers
      .filter((worker) => worker.state === "LIVE")
      .map((worker) => String(worker.id.toText())),
  );
}

function signalPayload(kind: SendSignal): unknown {
  switch (kind.signal) {
    case "GenNote":
      return { text: kind.payload };
    case "GenTight":
      return { word: kind.payload };
    case "GenAsk":
      return { question: kind.payload };
  }
}

function signalDefinition(pal: Palette, kind: SendSignal): unknown {
  const signals = kind.match_key === null ? pal.signals : pal.keyedSignals;

  switch (kind.signal) {
    case "GenNote":
      return signals.GenNote;
    case "GenTight":
      return signals.GenTight;
    case "GenAsk":
      return signals.GenAsk;
    default:
      throw new Error(`unknown signal ${String(kind.signal)}`);
  }
}

function deliveryWord(delivery: unknown): DeliveryOutcome {
  switch (delivery) {
    case "DELIVERED":
      return "delivered";
    case "BUFFERED":
      return "buffered";
    case "DUPLICATE":
      return "duplicate";
    default:
      throw new Error(`unknown signal delivery ${String(delivery)}`);
  }
}

function deliveryOf(answer: unknown): { readonly outcome: DeliveryOutcome; readonly answer: string } {
  const rec = asRecord(answer);
  const kind = String(rec.kind ?? "");

  if (kind === "SIGNALED") {
    return { outcome: deliveryWord(asRecord(rec.sent).delivery), answer: "Signaled" };
  }

  if (kind === "NOT_SIGNALED") {
    const reasonKind = String(asRecord(rec.reason).kind ?? "");

    switch (reasonKind) {
      case "SIGNAL_BUFFER_FULL":
        return { outcome: "buffer_full", answer: "NotSignaled" };
      case "SIGNAL_DEDUP_KEY_CONFLICT":
        return { outcome: "conflict", answer: "NotSignaled" };
      case "RUN_ALREADY_ENDED":
        return { outcome: "run_ended", answer: "NotSignaled" };
      case "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING":
        return { outcome: "run_ending", answer: "NotSignaled" };
      default:
        throw new Error(`a signal answer that the driver has no delivery word for: ${JSON.stringify(answer)}`);
    }
  }

  throw new Error(`a signal answer that the driver has no delivery word for: ${JSON.stringify(answer)}`);
}

function commandWord(answer: unknown): { readonly outcome: DeliveryOutcome; readonly answer: string } {
  const rec = asRecord(answer);
  const kind = String(rec.kind ?? "");

  if (kind === "APPLIED") {
    return { outcome: "applied", answer: "Applied" };
  }

  if (kind === "ALREADY_IN_TARGET_STATE") {
    return { outcome: "already_in_target_state", answer: "AlreadyInTargetState" };
  }

  if (kind === "NOT_APPLIED") {
    const reasonKind = String(asRecord(rec.reason).kind ?? "");

    if (reasonKind === "RUN_ALREADY_ENDED") {
      return { outcome: "run_already_ended", answer: "NotApplied" };
    }

    if (reasonKind === "COMMAND_NOT_ALLOWED_IN_STATE") {
      return { outcome: "not_allowed_in_state", answer: "NotApplied" };
    }
  }

  throw new Error(`a command answer that the driver has no word for: ${JSON.stringify(answer)}`);
}

function moveWord(answer: unknown): { readonly outcome: DeliveryOutcome; readonly answer: string } {
  const rec = asRecord(answer);
  const kind = String(rec.kind ?? "");

  if (kind === "VERSION_MOVE_RECORDED") {
    return { outcome: "move_recorded", answer: "VersionMoveRecorded" };
  }

  if (kind === "NOT_APPLIED") {
    const reasonKind = String(asRecord(rec.reason).kind ?? "");

    if (reasonKind === "RUN_ALREADY_ENDED") {
      return { outcome: "run_already_ended", answer: "NotApplied" };
    }

    if (reasonKind === "COMMAND_NOT_ALLOWED_IN_STATE") {
      return { outcome: "not_allowed_in_state", answer: "NotApplied" };
    }
  }

  throw new Error(`a move-to-version answer that the driver has no word for: ${JSON.stringify(answer)}`);
}

export async function sendEvent(app: any, pal: Palette, index: number, event: Event): Promise<EventReport | DriverEngineFailure> {
  const kind = event.kind;
  const indexed = await indexRuns(app, pal);

  if (!(indexed instanceof Map)) {
    return { ...indexed, kind: "driver_engine_failure" };
  }

  const target = indexed.get(kind.path);

  if (target === undefined || target.workflowRef === null) {
    return { index, window: event.window, outcome: "not_sent", answer: `no run at ${kind.path}` };
  }

  switch (kind.t) {
    case "SendSignal": {
      const signalDef = signalDefinition(pal, kind);
      const options: any = {};

      if (kind.match_key !== null) {
        options.matchKey = kind.match_key;
      }

      if (kind.dedup_key !== null) {
        options.dedupKey = kind.dedup_key;
      }

      const answer = await app.signal(target.workflowRef, signalDef, signalPayload(kind), options);
      const mapped = deliveryOf(answer);

      return { index, window: event.window, outcome: mapped.outcome, answer: mapped.answer };
    }

    case "CancelRun": {
      const answer = await app.cancel(target.workflowRef, {
        runningSteps: kind.running_steps,
        reason: "generated case",
      });

      const mapped = commandWord(answer);

      return { index, window: event.window, outcome: mapped.outcome, answer: mapped.answer };
    }

    case "PauseRun": {
      const answer = await app.pause(target.workflowRef, { reason: "generated case" });
      const mapped = commandWord(answer);

      return { index, window: event.window, outcome: mapped.outcome, answer: mapped.answer };
    }

    case "ResumeRun": {
      const answer = await app.resume(target.workflowRef, { reason: "generated case" });
      const mapped = commandWord(answer);

      return { index, window: event.window, outcome: mapped.outcome, answer: mapped.answer };
    }

    case "MoveToVersion": {
      if (target.kind !== "durable") {
        throw new Error(`a version move of a non-durable run ${kind.path}`);
      }

      const answer = await app.moveToVersion(target.workflowRef, {
        version: kind.version,
        reason: "generated case",
      });

      const mapped = moveWord(answer);

      return { index, window: event.window, outcome: mapped.outcome, answer: mapped.answer };
    }

    case "RepeatStart":
      throw new Error("a repeat of the root start is sent by repeatStart");
  }
}

function rootKey(case_: Case): H.Once {
  return H.Once(`gen-root-${case_.seed}`, { keep: H.Duration.hours(KEY_KEEP_LONG_UNITS) });
}

function onceOfKey(key: SendKey): H.Once {
  if (key.keep === "forever") {
    return H.Once.forever(key.text);
  }

  return H.Once(key.text, { keep: H.Duration.hours(KEY_KEEP_LONG_UNITS) });
}

function rootWorkflow(case_: Case, pal: Palette): unknown {
  if (case_.program.t === "Durable") {
    return case_.program.version === 1 ? pal.workflows.durableV1 : pal.workflows.durableV2;
  }

  return pal.workflows.graph;
}

export async function callRootStart(app: any, pal: Palette, case_: Case): Promise<unknown> {
  const workflow = rootWorkflow(case_, pal);
  const input = runInput(case_.program);

  switch (case_.root_start.t) {
    case "PlainStart":
      return await app.start(workflow, input);
    case "KeyedStart":
      return await app.startKeyed(workflow, input, { key: rootKey(case_) });
  }
}

async function startRoot(runtime: any, case_: Case, pal: Palette): Promise<unknown> {
  if (case_.root_start.t === "KeyedStart" && case_.root_start.lose_first_reply) {
    runtime.loseNextReply("START");
  }

  return await callRootStart(runtime.app, pal, case_);
}

export async function repeatStart(app: any, pal: Palette, case_: Case, index: number, event: Event): Promise<EventReport> {
  const kind = event.kind as RepeatStart;
  const given = runInput(case_.program);
  const sent = kind.same_input ? given : { text: `${given.text} ` };
  const answer = asRecord(await app.startKeyed(rootWorkflow(case_, pal), sent, { key: rootKey(case_) }));
  const answerKind = String(answer.kind ?? "");
  let outcome: DeliveryOutcome = "not_sent";

  if (answerKind === "ALREADY_STARTED") {
    outcome = "replayed";
  } else if (answerKind === "KEY_CONFLICT") {
    outcome = "key_conflict";
  } else if (answerKind === "MAYBE_KEYED_STARTED") {
    outcome = "maybe_started";
  }

  const answerName: Readonly<Record<string, string>> = {
    STARTED: "Started",
    ALREADY_STARTED: "AlreadyStarted",
    KEY_CONFLICT: "KeyConflict",
    NOT_STARTED: "NotStarted",
    MAYBE_KEYED_STARTED: "MaybeKeyedStarted",
  };

  return { index, window: event.window, outcome, answer: answerName[answerKind] ?? answerKind };
}

async function runToIdle(runtime: any, counter: Counter): Promise<number | DriverEngineFailure | StepCap> {
  let worked = 0;

  for (let step = 0; step < IDLE_STEPS; step += 1) {
    const failure = await armDue(runtime, counter);

    if (failure !== null) {
      return failure;
    }

    const stepped = await runtime.runNext();

    if (asRecord(stepped).kind !== "OK") {
      return engineFailure("test_runtime.step", JSON.stringify(asRecord(stepped).error));
    }

    counter.steps += 1;
    const noted = await noteFired(runtime, counter);

    if (noted !== null) {
      return noted;
    }

    if (asRecord(stepped).value !== true) {
      return worked;
    }

    worked += 1;
  }

  return new StepCap();
}

async function armDue(runtime: any, counter: Counter): Promise<DriverEngineFailure | null> {
  const due = counter.takeDue();

  if (due.length === 0) {
    return null;
  }

  if (counter.armed !== null) {
    counter.mark(counter.armed.index, { superseded: true });
    counter.armed = null;
  }

  for (const item of due.slice(0, -1)) {
    counter.mark(item.index, { armed: true, superseded: true });
  }

  const last = due[due.length - 1];

  if (last === undefined) {
    return null;
  }

  const baseline = await liveWorkerIds(runtime.app);

  if (!(baseline instanceof Set)) {
    return baseline as DriverEngineFailure;
  }

  counter.baseline = baseline;
  runtime.crashAt(last.fault.point as H.CrashPoint);
  counter.armed = last;
  counter.mark(last.index, { armed: true });

  return null;
}

async function noteFired(runtime: any, counter: Counter): Promise<DriverEngineFailure | null> {
  if (counter.armed === null || counter.armed.fault.point === "CHILD_PROCESS_DIES_IN_BODY") {
    return null;
  }

  const now = await liveWorkerIds(runtime.app);

  if (!(now instanceof Set)) {
    return now as DriverEngineFailure;
  }

  const baseline = counter.baseline;
  let changed = now.size !== baseline.size;

  if (!changed) {
    for (const id of now) {
      if (!baseline.has(id)) {
        changed = true;
        break;
      }
    }
  }

  if (changed) {
    counter.mark(counter.armed.index, { fired: true });
    counter.armed = null;
    counter.baseline = now;
  }

  return null;
}

function overrunOf(realMs: number, boundMs: number): number | null {
  return realMs > boundMs ? realMs - boundMs : null;
}

/** Whether a fault is due at one of the next `count` steps. */
function faultDueWithin(counter: Counter, count: number): boolean {
  return counter.pending.some(
    (item) => item.fault.step_index >= counter.steps && item.fault.step_index < counter.steps + count,
  );
}

/** How many settle steps the next advance of the clock takes: 1, or all that are left of the zone. All that are left when
 * nothing was due in a whole step past the latest work: a fast retry, a lease and a recovery are due within one step, and a
 * timer of whole units is due as late in its window as the work that made it. The steps between still count as engine steps,
 * so a fault keeps its step; when a fault is due at one of them, the driver takes them one by one. The rule of `idle_settle_steps` in the Python driver. */
function idleSettleSteps(elapsedMs: number, worked: number, counter: Counter): number {
  const left = Math.ceil((SETTLE_ZONE_SECONDS * 1000 - elapsedMs) / (SETTLE_STEP_SECONDS * 1000));

  return worked > 0 || elapsedMs <= counter.latestWorkMs || left <= 1 || faultDueWithin(counter, left - 1) ? 1 : left;
}

async function settle(
  runtime: any,
  counter: Counter,
  window: number,
  windowStarted: number,
): Promise<WindowReport | DriverEngineFailure | GridViolation> {
  let elapsedMs = 0;
  let working = 0;
  let advances = 0;
  let steps = 1;

  for (;;) {
    const idleStarted = performance.now();
    const worked = await runToIdle(runtime, counter);

    const idleOverrun = overrunOf(
      performance.now() - idleStarted,
      RUN_TO_IDLE_REAL_SECONDS_MAXIMUM * 1000,
    );

    if (idleOverrun !== null) {
      return {
        kind: "grid_violation",
        window,
        cause: "run_to_idle_too_slow",
        detail: `one run to idle took ${String(idleOverrun)} ms more than ${String(RUN_TO_IDLE_REAL_SECONDS_MAXIMUM * 1000)} ms of real time`,
      };
    }

    if (worked instanceof StepCap) {
      return {
        kind: "grid_violation",
        window,
        cause: "step_cap",
        detail: `${String(IDLE_STEPS)} engine steps in one run to idle`,
      };
    }

    if (isEngineFailure(worked)) {
      return worked;
    }

    working += worked as number;

    if ((worked as number) > 0 && steps > 1) {
      return {
        kind: "grid_violation",
        window,
        cause: "work_after_idle",
        detail: `work at ${String(elapsedMs)} ms after the window start, after an advance over ${String(steps)} steps`,
      };
    }

    if ((worked as number) > 0) {
      counter.latestWorkMs = Math.max(counter.latestWorkMs, elapsedMs);
    }

    if ((worked as number) > 0 && elapsedMs >= (SETTLE_ZONE_SECONDS + SETTLE_STEP_SECONDS) * 1000) {
      return {
        kind: "grid_violation",
        window,
        cause: "work_after_zone",
        detail: `work at ${String(elapsedMs)} ms after the window start`,
      };
    }

    if (worked === 0 && elapsedMs >= SETTLE_ZONE_SECONDS * 1000) {
      break;
    }

    steps = idleSettleSteps(elapsedMs, worked as number, counter);
    const advanced = await runtime.clock.advance(H.Duration.seconds(SETTLE_STEP_SECONDS * steps));

    if (asRecord(advanced).kind !== "OK") {
      return engineFailure("clock.advance", JSON.stringify(asRecord(advanced).error));
    }

    counter.steps += steps - 1;
    elapsedMs += SETTLE_STEP_SECONDS * steps * 1000;
    advances += steps;
  }

  const realMs = performance.now() - windowStarted;
  const windowOverrun = overrunOf(realMs, WINDOW_REAL_SECONDS_MAXIMUM * 1000);

  if (windowOverrun !== null) {
    return {
      kind: "grid_violation",
      window,
      cause: "window_too_slow",
      detail: `${String(realMs)} ms of real time in one window: ${String(windowOverrun)} ms more than ${String(WINDOW_REAL_SECONDS_MAXIMUM * 1000)} ms`,
    };
  }

  return {
    window,
    working_steps: working,
    advances,
    real_seconds: Math.round(realMs / 1000),
  };
}

async function jumpTo(runtime: any, targetMs: number, window: number): Promise<DriverEngineFailure | GridViolation | null> {
  const now = await runtime.clock.now();

  if (asRecord(now).kind !== "OK") {
    return engineFailure("clock.now", JSON.stringify(asRecord(now).error));
  }

  const ahead = targetMs - (asRecord(now).value as Instant).toDate().getTime();

  if (ahead <= 0) {
    return {
      kind: "grid_violation",
      window,
      cause: "clock_behind",
      detail: `the clock is ${String(-ahead)} ms past the start of the window`,
    };
  }

  const advanced = await runtime.clock.advance(H.Duration.milliseconds(ahead));

  if (asRecord(advanced).kind !== "OK") {
    return engineFailure("clock.advance", JSON.stringify(asRecord(advanced).error));
  }

  return null;
}

async function startRootSend(
  case_: Case,
  pal: Palette,
  runtime: any,
): Promise<SendStartedHow | null | DriverEngineFailure> {
  const root = case_.root_send;

  if (root === null) {
    return null;
  }

  if (root.lose_first_reply) {
    runtime.loseNextReply("SEND");
  }

  const task = pal.tasks.byName[root.work.palette_task];

  const answer = await runtime.app.sendKeyed(
    task,
    workInputOf(root.work, "queued"),
    { key: onceOfKey(root.key) },
  );

  const rec = asRecord(answer);
  const kind = String(rec.kind ?? "");

  if (kind === "SENT" || kind === "ALREADY_SENT") {
    pal.sendLog.records.push({
      sender: "caller",
      workPath: root.work.path,
      taskName: root.work.palette_task,
      run: rec.run as never,
    });

    return kind === "ALREADY_SENT" ? "replayed" : "sent";
  }

  if (kind === "MAYBE_KEYED_SENT") {
    return "maybe_started";
  }

  return engineFailure("app.send_keyed", JSON.stringify(answer));
}

export async function drive(case_: Case, pal: Palette, runtime: any): Promise<DriveResult> {
  const counter = new Counter(case_.faults);
  const base = await runtime.clock.now();

  if (asRecord(base).kind !== "OK") {
    return engineFailure("clock.now", JSON.stringify(asRecord(base).error));
  }

  const failure = await armDue(runtime, counter);

  if (failure !== null) {
    return failure;
  }

  const started = await startRoot(runtime, case_, pal);
  const startedRec = asRecord(started);
  const startedKind = String(startedRec.kind ?? "");
  let startedHow: StartedHow;

  if (startedKind === "STARTED") {
    startedHow = "started";
  } else if (startedKind === "ALREADY_STARTED") {
    startedHow = "replayed";
  } else if (startedKind === "MAYBE_STARTED" || startedKind === "MAYBE_KEYED_STARTED") {
    startedHow = "maybe_started";
  } else {
    return engineFailure("app.start", JSON.stringify(started));
  }

  const sendStarted = await startRootSend(case_, pal, runtime);

  if (isEngineFailure(sendStarted)) {
    return sendStarted;
  }

  return await windows(
    case_,
    pal,
    runtime,
    counter,
    (asRecord(base).value as Instant).toDate().getTime(),
    startedRec.run,
    startedHow,
    sendStarted,
  );
}

async function windows(
  case_: Case,
  pal: Palette,
  runtime: any,
  counter: Counter,
  baseMs: number,
  rootRef: unknown,
  startedHow: StartedHow,
  sendStartedHow: SendStartedHow | null,
): Promise<DriveResult> {
  const reports: WindowReport[] = [];
  const events: EventReport[] = [];
  const lastEventWindow = Math.max(0, ...case_.events.map((event) => event.window));
  let endedAll = false;

  for (let window = 0; window < MAX_WINDOWS; window += 1) {
    const windowStarted = performance.now();
    const windowStartMs = baseMs + TIME_UNIT_SECONDS * 1000 * window;
    const windowEvents = [...case_.events.entries()].filter(([, event]) => event.window === window);

    if (window > 0 && windowEvents.length > 0) {
      const jumpFailure = await jumpTo(runtime, windowStartMs - EVENT_HEADROOM_SECONDS * 1000, window);

      if (jumpFailure !== null) {
        return jumpFailure;
      }
    }

    for (const [index, event] of windowEvents) {
      const sent = event.kind.t === "RepeatStart"
        ? await repeatStart(runtime.app, pal, case_, index, event)
        : await sendEvent(runtime.app, pal, index, event);

      if (isEngineFailure(sent)) {
        return sent;
      }

      events.push(sent);
    }

    if (window > 0) {
      const jumpFailure = await jumpTo(runtime, windowStartMs, window);

      if (jumpFailure !== null) {
        return jumpFailure;
      }
    }

    const settled = await settle(runtime, counter, window, windowStarted);

    if (isEngineFailure(settled) || (settled as GridViolation).kind === "grid_violation") {
      return settled as DriveResult;
    }

    reports.push(settled as WindowReport);
    const openRuns = await openRunCount(runtime.app);

    if (typeof openRuns !== "number") {
      return { ...openRuns, kind: "driver_engine_failure" };
    }

    endedAll = openRuns === 0;

    if (endedAll && window >= lastEventWindow) {
      break;
    }
  }

  const indexed = await indexRuns(runtime.app, pal);

  if (!(indexed instanceof Map)) {
    return { ...indexed, kind: "driver_engine_failure" };
  }

  const rootId = String(asRecord(asRecord(rootRef).id).toText());
  let root: RunHandle | undefined;

  for (const handle of indexed.values()) {
    if (handle.workflowRef !== null && String(asRecord(asRecord(handle.workflowRef).id).toText()) === rootId) {
      root = handle;
      break;
    }
  }

  if (root === undefined) {
    return engineFailure("index_runs", `no root run at id ${rootId}`);
  }

  return {
    kind: "driven",
    root,
    started_how: startedHow,
    send_started_how: sendStartedHow,
    steps: counter.steps,
    windows: reports,
    faults: case_.faults.map((_, index) => counter.reports[index] as FaultReport),
    events,
    ended_all: endedAll,
  };
}
