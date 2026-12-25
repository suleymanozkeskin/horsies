// The durable and graph interpreters of the palette: the program is data and every call is an explicit arm.

import {
  AllOf,
  AnyOf,
  Duration,
  EndHook,
  Once,
  QuorumOf,
  type JoinMembers,
  defineDurableFunction,
  defineGraph,
  err,
  h,
  implement,
  ok,
  outcomesOf,
  valuesOf,
} from "../../../horsies/src/index.ts";

import {
  GenError,
  KEY_KEEP_LONG_UNITS,
  NodeValueSchema,
  inlineAllowed,
} from "./tasks.ts";
import type { ModePlan, PaletteTaskName } from "./tasks.ts";
import {
  GEN_PATCH,
  GEN_PUBLISHED,
  GenAsk,
  GenNote,
  GenTight,
  KeyedGenAsk,
  KeyedGenNote,
  KeyedGenTight,
  RunInSchema,
  RunSummarySchema,
} from "./signals.ts";
import {
  BodyRaised,
  ReadLog,
  RunState,
  SendLog,
  StartLog,
} from "./support.ts";
import type { SendRecord } from "./support.ts";
import {
  parseDurableText,
  parseGraphText,
  runInput,
} from "./case.ts";
import type {
  Graph,
  Join,
  Member,
  Node,
  OnFail,
  Run,
  SendKey,
  Stmt,
  Work,
} from "./case.ts";
import { canonicalJson } from "./json.ts";
import type { JsonObject } from "./json.ts";
import { payloadText, viewOfOutcome } from "./views.ts";
import { isInstant } from "../../../horsies/src/engine/value_kinds.ts";

interface WorkflowLogs {
  readonly readLog: ReadLog;
  readonly sendLog: SendLog;
  readonly startLog: StartLog;
}

interface RunInput {
  readonly text: string;
}

function asRecord(value: unknown): any {
  return value as any;
}

function outcomeKind(outcome: unknown): string {
  return String(asRecord(outcome).kind ?? "");
}

function isCompleted(outcome: unknown): boolean {
  return outcomeKind(outcome) === "COMPLETED";
}

function entryText(entry: any): string {
  return canonicalJson(entry);
}

function trailOf(state: RunState): string[] {
  return state.entries.map((entry) => entryText(entry));
}

function onFailResult(onFail: OnFail, outcome: unknown, path: string, state: RunState): unknown | null {
  if (isCompleted(outcome)) {
    return null;
  }

  switch (onFail.t) {
    case "OnFailContinue":
      return null;
    case "OnFailReturnErr":
      return err(GenError({ error_code: onFail.code, path, trail: trailOf(state) }));
    case "OnFailReturnOutcome":
      return outcome;
  }
}

function signalArrival(signal: "GenNote" | "GenTight" | "GenAsk", matchKey: string | null): unknown {
  switch (signal) {
    case "GenNote":
      return matchKey === null ? GenNote.arrival() : KeyedGenNote.arrival({ matchKey });
    case "GenTight":
      return matchKey === null ? GenTight.arrival() : KeyedGenTight.arrival({ matchKey });
    case "GenAsk":
      return matchKey === null ? GenAsk.arrival() : KeyedGenAsk.arrival({ matchKey });
  }
}

function waitIndex(kind: string): number | null {
  const order: Readonly<Record<string, number>> = {
    FIRST: 0,
    SECOND: 1,
    THIRD: 2,
    FOURTH: 3,
    FIFTH: 4,
    SIXTH: 5,
    SEVENTH: 6,
    EIGHTH: 7,
  };

  const found = order[kind];

  return found === undefined ? null : found;
}

function onceOf(key: SendKey): unknown {
  if (key.keep === "forever") {
    return Once.forever(key.text);
  }

  return Once(key.text, { keep: Duration.hours(KEY_KEEP_LONG_UNITS) });
}

function workInputOf(work: Work, stepKind: string): {
  readonly path: string;
  readonly script: readonly { readonly behaviour: string; readonly error_code: string | null }[];
  readonly step_kind: string;
  readonly bind: readonly unknown[];
  readonly values: readonly unknown[];
  readonly outcomes: readonly unknown[];
} {
  return {
    path: work.path,
    script: work.script.map((entry) => {
      if (entry.t === "ScriptOk") {
        return { behaviour: "ok", error_code: null };
      }

      if (entry.t === "ScriptDeclaredError") {
        return { behaviour: "declared", error_code: entry.code };
      }

      return { behaviour: "raises", error_code: null };
    }),
    step_kind: stepKind,
    bind: [],
    values: [],
    outcomes: [],
  };
}

function scriptStep(entry: { readonly t: string; readonly code?: string }): { readonly behaviour: string; readonly error_code: string | null } {
  switch (entry.t) {
    case "ScriptOk":
      return { behaviour: "ok", error_code: null };
    case "ScriptDeclaredError":
      return { behaviour: "declared", error_code: entry.code ?? "" };
    default:
      return { behaviour: "raises", error_code: null };
  }
}

export interface WorkflowSet {
  readonly durableV1: unknown;
  readonly durableV2: unknown;
  readonly graph: unknown;
  readonly implementations: readonly unknown[];
}

export interface BuildOptions {
  readonly tasks: Readonly<Record<PaletteTaskName, unknown>>;
  readonly plan: ModePlan;
  readonly logs: WorkflowLogs;
}

export function buildWorkflows(options: BuildOptions): WorkflowSet {
  const { tasks, plan, logs } = options;
  const inlineOK = inlineAllowed(plan);

  const hooksOf = (work: Work): readonly unknown[] | undefined =>
    work.hook ? [EndHook.task(tasks.gen_hook_task as never)] : undefined;

  const stepOptions = (work: Work): { readonly endHooks?: readonly unknown[] | undefined } => {
    const endHooks = hooksOf(work);

    return endHooks === undefined ? {} : { endHooks: endHooks as never };
  };

  async function queuedCall(ctx: unknown, work: Work, stepIn: unknown): Promise<unknown> {
    const c = asRecord(ctx);
    const options = stepOptions(work);

    switch (work.palette_task) {
      case "gen_task_none":
        return await (c.runStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_none, stepIn, options);
      case "gen_task_declared":
        return await (c.runStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_declared, stepIn, options);
      case "gen_task_loss":
        return await (c.runStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_loss, stepIn, options);
      case "gen_task_exponential":
        return await (c.runStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_exponential, stepIn, options);
      case "gen_task_slow":
        return await (c.runStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_slow, stepIn, options);
      case "gen_task_fanout":
        return await (c.runStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_fanout, stepIn, options);
      case "gen_task_refuse":
      case "gen_task_wait":
      case "gen_db_step":
      case "gen_db_step_retry":
      case "gen_hook_task":
        throw new Error(`${work.path}: ${work.palette_task} is no queued task`);
    }
  }

  async function inlineCall(ctx: unknown, work: Work, stepIn: unknown): Promise<unknown> {
    if (!inlineOK) {
      throw new Error(`${work.path}: this mode plan allows no inline step`);
    }

    const c = asRecord(ctx);
    const options = stepOptions(work);

    switch (work.palette_task) {
      case "gen_task_none":
        return await (c.runInlineStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_none, stepIn, options);
      case "gen_task_declared":
        return await (c.runInlineStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_declared, stepIn, options);
      case "gen_task_loss":
        return await (c.runInlineStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_loss, stepIn, options);
      case "gen_task_exponential":
        return await (c.runInlineStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_exponential, stepIn, options);
      case "gen_task_slow":
        return await (c.runInlineStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_slow, stepIn, options);
      case "gen_task_fanout":
      case "gen_task_refuse":
      case "gen_task_wait":
      case "gen_db_step":
      case "gen_db_step_retry":
      case "gen_hook_task":
        throw new Error(`${work.path}: ${work.palette_task} is no inline task`);
    }
  }

  async function databaseCall(ctx: unknown, work: Work, stepIn: unknown): Promise<unknown> {
    const c = asRecord(ctx);
    const options = stepOptions(work);

    switch (work.palette_task) {
      case "gen_db_step":
        return await (c.runDatabaseStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_db_step, stepIn, options);
      case "gen_db_step_retry":
        return await (c.runDatabaseStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_db_step_retry, stepIn, options);
      case "gen_task_none":
      case "gen_task_declared":
      case "gen_task_loss":
      case "gen_task_exponential":
      case "gen_task_slow":
      case "gen_task_fanout":
      case "gen_task_refuse":
      case "gen_task_wait":
      case "gen_hook_task":
        throw new Error(`${work.path}: ${work.palette_task} is no database step`);
    }
  }

  async function startCall(ctx: unknown, work: Work): Promise<unknown> {
    const c = asRecord(ctx);
    const stepIn = workInputOf(work, "queued");
    const options = stepOptions(work);

    switch (work.palette_task) {
      case "gen_task_none":
        return await (c.startStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_none, stepIn, options);
      case "gen_task_declared":
        return await (c.startStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_declared, stepIn, options);
      case "gen_task_loss":
        return await (c.startStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_loss, stepIn, options);
      case "gen_task_exponential":
        return await (c.startStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_exponential, stepIn, options);
      case "gen_task_slow":
        return await (c.startStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_slow, stepIn, options);
      case "gen_task_fanout":
        return await (c.startStep as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_fanout, stepIn, options);
      case "gen_task_refuse":
      case "gen_task_wait":
      case "gen_db_step":
      case "gen_db_step_retry":
      case "gen_hook_task":
        throw new Error(`${work.path}: ${work.palette_task} is no queued task`);
    }
  }

  async function sendPlain(ctx: unknown, work: Work, stepIn: unknown): Promise<unknown> {
    const c = asRecord(ctx);

    switch (work.palette_task) {
      case "gen_task_none":
        return await (c.send as (t: unknown, i: unknown) => Promise<unknown>)(tasks.gen_task_none, stepIn);
      case "gen_task_declared":
        return await (c.send as (t: unknown, i: unknown) => Promise<unknown>)(tasks.gen_task_declared, stepIn);
      case "gen_task_loss":
        return await (c.send as (t: unknown, i: unknown) => Promise<unknown>)(tasks.gen_task_loss, stepIn);
      case "gen_task_exponential":
        return await (c.send as (t: unknown, i: unknown) => Promise<unknown>)(tasks.gen_task_exponential, stepIn);
      case "gen_task_slow":
        return await (c.send as (t: unknown, i: unknown) => Promise<unknown>)(tasks.gen_task_slow, stepIn);
      case "gen_task_refuse":
        return await (c.send as (t: unknown, i: unknown) => Promise<unknown>)(tasks.gen_task_refuse, stepIn);
      case "gen_task_wait":
        return await (c.send as (t: unknown, i: unknown) => Promise<unknown>)(tasks.gen_task_wait, stepIn);
      case "gen_task_fanout":
      case "gen_db_step":
      case "gen_db_step_retry":
      case "gen_hook_task":
        throw new Error(`${work.path}: ${work.palette_task} cannot be sent`);
    }
  }

  async function sendKeyed(ctx: unknown, work: Work, stepIn: unknown, once: unknown): Promise<unknown> {
    const c = asRecord(ctx);

    switch (work.palette_task) {
      case "gen_task_none":
        return await (c.sendKeyed as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_none, stepIn, { key: once });
      case "gen_task_declared":
        return await (c.sendKeyed as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_declared, stepIn, { key: once });
      case "gen_task_loss":
        return await (c.sendKeyed as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_loss, stepIn, { key: once });
      case "gen_task_exponential":
        return await (c.sendKeyed as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_exponential, stepIn, { key: once });
      case "gen_task_slow":
        return await (c.sendKeyed as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_slow, stepIn, { key: once });
      case "gen_task_refuse":
        return await (c.sendKeyed as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_refuse, stepIn, { key: once });
      case "gen_task_wait":
        return await (c.sendKeyed as (t: unknown, i: unknown, o: unknown) => Promise<unknown>)(tasks.gen_task_wait, stepIn, { key: once });
      case "gen_task_fanout":
      case "gen_db_step":
      case "gen_db_step_retry":
      case "gen_hook_task":
        throw new Error(`${work.path}: ${work.palette_task} cannot be sent`);
    }
  }

  async function sendCall(ctx: unknown, work: Work, key: SendKey | null, sender: string): Promise<string> {
    const stepIn = workInputOf(work, "queued");

    const outcome = key === null
      ? await sendPlain(ctx, work, stepIn)
      : await sendKeyed(ctx, work, stepIn, onceOf(key));

    const kind = outcomeKind(outcome);
    const rec = asRecord(outcome);

    if (kind === "SENT") {
      logs.sendLog.records.push({
        sender,
        workPath: work.path,
        taskName: work.palette_task,
        run: rec.run as SendRecord["run"],
      });

      return rec.alreadySent === true ? "replayed" : "sent";
    }

    if (kind === "KEY_CONFLICT") {
      return "key_conflict";
    }

    if (kind === "NOT_SENT" && asRecord(rec.reason).kind === "RUN_LIMIT_FULL") {
      return "run_limit_full";
    }

    return `unmodelled ${JSON.stringify(outcome)}`;
  }

  function durableOf(child: Run & { readonly t: "Durable" }): unknown {
    return child.version === 1 ? durableV1 : durableV2;
  }

  function workflowOf(child: Run): unknown {
    return child.t === "Durable" ? durableOf(child) : graph;
  }

  async function startRootCall(ctx: unknown, child: Run, key: SendKey | null, sender: string): Promise<string> {
    const c = asRecord(ctx);
    const stepIn = runInput(child);
    const definition = workflowOf(child);

    const outcome: unknown = key === null
      ? await (c.start as (w: unknown, i: unknown) => Promise<unknown>)(definition, stepIn)
      : await (c.startKeyed as (w: unknown, i: unknown, o: unknown) => Promise<unknown>)(definition, stepIn, { key: onceOf(key) });

    const kind = outcomeKind(outcome);
    const rec = asRecord(outcome);

    if (kind === "STARTED") {
      logs.startLog.records.push({ sender, childPath: child.path });

      return rec.alreadyStarted === true ? "replayed" : "started";
    }

    if (kind === "KEY_CONFLICT") {
      return "key_conflict";
    }

    return `unmodelled ${JSON.stringify(outcome)}`;
  }

  async function runChildCall(ctx: unknown, child: Run): Promise<unknown> {
    const c = asRecord(ctx);

    return await (c.runChild as (w: unknown, i: unknown) => Promise<unknown>)(workflowOf(child), runInput(child));
  }

  async function startChildCall(ctx: unknown, child: Run, keepRunning: boolean): Promise<unknown> {
    const c = asRecord(ctx);
    const whenParentEnds = keepRunning ? "KEEP_RUNNING" : "CANCEL";

    return await (c.startChild as (w: unknown, i: unknown, o: unknown) => Promise<unknown>)(
      workflowOf(child),
      runInput(child),
      { whenParentEnds },
    );
  }

  function memberOf(state: RunState, member: Member): unknown {
    if (member.t === "PendingMember") {
      return state.handles.get(member.label);
    }

    return signalArrival(member.signal, member.match_key);
  }

  function stableAnswer(value: unknown, depth = 0): unknown {
    if (depth > 16) {
      return "<deep>";
    }

    if (value === null || typeof value === "boolean" || typeof value === "number" || typeof value === "string") {
      return value;
    }

    if (typeof value === "function" || typeof value === "undefined" || typeof value === "symbol") {
      return "<none>";
    }

    if (typeof value === "object") {
      const rec = asRecord(value);

      if (typeof rec.toText === "function") {
        return rec.toText();
      }

      if (isInstant(value)) {
        return value.toJSON();
      }

      if (Array.isArray(value)) {
        return value.map((item) => stableAnswer(item, depth + 1));
      }

      const out: any = {};

      for (const key of Object.keys(rec).sort()) {
        if (typeof rec[key] !== "function") {
          out[key] = stableAnswer(rec[key], depth + 1);
        }
      }

      return out;
    }

    return String(value);
  }

  async function readCall(ctx: unknown, kind: string): Promise<string> {
    const c = asRecord(ctx);

    switch (kind) {
      case "now": {
        const answer = await (c.now as () => Promise<{ readonly toJSON?: () => string; readonly toISOString?: () => string }>)();

        if (typeof answer.toJSON === "function") {
          return answer.toJSON();
        }

        return answer.toISOString !== undefined ? answer.toISOString() : String(answer);
      }

      case "new_id":
        return String(await (c.newId as () => Promise<string>)());
      case "origin":
        return canonicalJson(stableAnswer((c.origin as () => unknown)()));
      case "root_origin":
        return canonicalJson(stableAnswer((c.rootOrigin as () => unknown)()));
      case "segment_steps_left":
        return String((c.segmentStepsLeft as () => number)());
      case "patch_applies":
        return String(await (c.patchApplies as (patch: unknown) => Promise<boolean>)(GEN_PATCH));
      default:
        throw new Error(`unknown read kind ${kind}`);
    }
  }

  async function waitFirstEntry(ctx: unknown, state: RunState, stmt: Stmt & { readonly t: "WaitFirst" }, entry: JsonObject): Promise<void> {
    const c = asRecord(ctx);
    const members = stmt.members.map((member) => memberOf(state, member));

    const answer = await (c.waitFirst as (m: readonly unknown[], o: unknown) => Promise<unknown>)(members, {
      until: Duration.hours(stmt.until),
    });

    const kind = outcomeKind(answer);

    entry.s = "wait_first";

    if (kind === "TIME_REACHED") {
      entry.winner = "TIME_REACHED";

      return;
    }

    const index = waitIndex(kind);

    if (index === null) {
      throw new Error(`unexpected wait answer ${JSON.stringify(answer)}`);
    }

    const member = stmt.members[index];

    if (member === undefined) {
      throw new Error(`wait member index ${String(index)} out of bounds`);
    }

    entry.winner = member.label;
    const inner = asRecord(answer).value;

    if (member.t === "PendingMember") {
      entry.view = viewOfOutcome(inner);
    } else {
      const received = asRecord(inner);

      if (outcomeKind(inner) !== "SIGNAL_RECEIVED") {
        throw new Error(`wait answer is not a SignalReceived: ${JSON.stringify(inner)}`);
      }

      entry.signal = member.signal;
      entry.payload = payloadText(received.payload);
    }
  }

  async function execute(ctx: unknown, state: RunState, index: number, stmt: Stmt, path: string): Promise<unknown | null> {
    const c = asRecord(ctx);
    const entry: any = { i: index };

    switch (stmt.t) {
      case "RunStep": {
        const stepIn = workInputOf(stmt.work, stmt.kind);
        let outcome: unknown;

        if (stmt.kind === "queued") {
          outcome = await queuedCall(ctx, stmt.work, stepIn);
        } else if (stmt.kind === "inline") {
          outcome = await inlineCall(ctx, stmt.work, stepIn);
        } else {
          outcome = await databaseCall(ctx, stmt.work, stepIn);
        }

        entry.s = "run_step";
        entry.view = viewOfOutcome(outcome);
        state.entries.push(entry);

        return onFailResult(stmt.on_fail, outcome, path, state);
      }

      case "StartStep":
        state.handles.set(stmt.label, await startCall(ctx, stmt.work));

        return null;
      case "StartStepList": {
        const handles: unknown[] = [];

        for (const work of stmt.works) {
          handles.push(await startCall(ctx, work));
        }

        state.handles.set(stmt.label, handles);

        return null;
      }

      case "RunChild": {
        const outcome = await runChildCall(ctx, stmt.child);

        entry.s = "run_child";
        entry.view = viewOfOutcome(outcome);
        state.entries.push(entry);

        return onFailResult(stmt.on_fail, outcome, path, state);
      }

      case "StartChild":
        state.handles.set(
          stmt.label,
          await startChildCall(ctx, stmt.child, stmt.at_parent_end === "KEEP_RUNNING"),
        );

        return null;
      case "WaitFirst":
        await waitFirstEntry(ctx, state, stmt, entry);
        state.entries.push(entry);

        return null;
      case "WaitAll": {
        const handles = stmt.labels.map((label) => state.handles.get(label));
        const outcomes = await (c.waitAll as (m: readonly unknown[]) => Promise<readonly unknown[]>)(handles);

        entry.s = "wait_all";
        entry.views = outcomes.map((outcome) => viewOfOutcome(outcome));
        state.entries.push(entry);

        return null;
      }

      case "WaitAllList": {
        const list = state.handles.get(stmt.label) as readonly unknown[];
        const outcomes = await (c.waitAllList as (m: readonly unknown[]) => Promise<readonly unknown[]>)(list);

        entry.s = "wait_all_list";
        entry.views = outcomes.map((outcome) => viewOfOutcome(outcome));
        state.entries.push(entry);

        return null;
      }

      case "StopSteps":
        await (c.stopSteps as (m: readonly unknown[]) => Promise<void>)(stmt.labels.map((label) => state.handles.get(label)));
        entry.s = "stop";
        state.entries.push(entry);

        return null;
      case "Sleep":
        await (c.sleep as (d: unknown) => Promise<void>)(Duration.hours(stmt.units));
        entry.s = "sleep";
        state.entries.push(entry);

        return null;
      case "Publish":
        await (c.publish as (p: unknown, v: unknown) => Promise<void>)(GEN_PUBLISHED, { text: stmt.text });
        entry.s = "publish";
        state.entries.push(entry);

        return null;
      case "Read": {
        const answer = await readCall(ctx, stmt.kind);

        logs.readLog.records.push({ path, position: index, kind: stmt.kind, answer });
        entry.s = "read";
        entry.kind = stmt.kind;
        state.entries.push(entry);

        return null;
      }

      case "Send":
        entry.s = "send";
        entry.answer = await sendCall(ctx, stmt.work, stmt.key, path);
        state.entries.push(entry);

        return null;
      case "StartRun":
        entry.s = "start_run";
        entry.answer = await startRootCall(ctx, stmt.child, stmt.key, path);
        state.entries.push(entry);

        return null;
      case "Record": {
        const recorded = await (c.record as (s: unknown, compute: () => string) => Promise<unknown>)(h.string(), () => stmt.text);
        const rec = asRecord(recorded);

        if (outcomeKind(recorded) !== "OK") {
          throw new Error(`ctx.record failed: ${JSON.stringify(recorded)}`);
        }

        const value = String(rec.value);

        logs.readLog.records.push({ path, position: index, kind: "record", answer: value });
        entry.s = "record";
        entry.value = value;
        state.entries.push(entry);

        return null;
      }
    }
  }

  async function interpretDurable(ctx: unknown, value: RunInput): Promise<unknown> {
    const c = asRecord(ctx);
    const spec = parseDurableText(value.text);
    const state = new RunState();

    for (const [index, stmt] of spec.body.entries()) {
      const ended = await execute(ctx, state, index, stmt, spec.path);

      if (ended !== null) {
        return ended;
      }
    }

    switch (spec.ending.t) {
      case "ReturnOk":
        return ok({ path: spec.path, entries: state.entries.map((entry) => entryText(entry)) });
      case "ReturnErr":
        return err(GenError({ error_code: spec.ending.code, path: spec.path, trail: trailOf(state) }));
      case "BodyRaises":
        throw new BodyRaised(`${spec.path}: the body raises after its last statement`);
      case "NewSegment": {
        const nextSpec: Run = {
          t: "Durable",
          path: spec.path,
          version: spec.ending.version,
          body: spec.ending.body,
          ending: spec.ending.ending,
        };

        const target = spec.ending.version === 1 ? durableV1 : durableV2;

        const made = (c.newSegment as (w: unknown, i: unknown) => unknown)(target, runInput(nextSpec)) as {
          readonly kind: string;
          readonly value?: unknown;
        };

        if (made.kind === "OK") {
          return made.value;
        }

        throw new Error(`${spec.path}: new segment refused: ${JSON.stringify(made)}`);
      }
    }
  }

  function joinOf(join: Join, nodes: Map<string, any>): unknown {
    const [first, ...rest] = join.refs.map((ref) => {
      const node = nodes.get(ref.node);

      if (node === undefined) {
        throw new Error(`no node ${ref.node}`);
      }

      return ref.ended ? node.ended() : node;
    });

    if (first === undefined) {
      throw new Error(`a ${join.t} join of the case names no member`);
    }

    const members: JoinMembers = [first, ...rest];

    switch (join.t) {
      case "AllOf":
        return AllOf(members);
      case "AnyOf":
        return AnyOf(members);
      case "QuorumOf":
        return QuorumOf(join.k, members);
    }
  }

  function waitsForOf(join: Join | null, nodes: Map<string, any>): unknown {
    return join === null ? undefined : joinOf(join, nodes);
  }

  function taskNodeInput(node: Node & { readonly t: "TaskNode" }, nodes: Map<string, any>): unknown {
    const valueNodes = node.bind.filter((bound) => bound.t === "ValueOf").map((bound) => nodes.get(bound.node));
    const outcomeNodes = node.bind.filter((bound) => bound.t !== "ValueOf").map((bound) => nodes.get(bound.node));

    const bind = node.bind.map((bound) => ({
      bound: bound.t === "ValueOf" ? "value" : "outcome",
      node: bound.node,
    }));

    return {
      path: node.work.path,
      script: node.work.script.map((entry) => scriptStep(entry)),
      step_kind: "queued",
      bind,
      values: valueNodes.length > 0 ? valuesOf(valueNodes) : [],
      outcomes: outcomeNodes.length > 0 ? outcomesOf(outcomeNodes) : [],
    };
  }

  function addTaskNode(g: any, node: Node & { readonly t: "TaskNode" }, nodes: Map<string, any>): unknown {
    const stepIn = taskNodeInput(node, nodes);
    const waitsFor = waitsForOf(node.waits_for, nodes);
    const endHooks = hooksOf(node.work);
    const options = endHooks === undefined ? { waitsFor } : { waitsFor, endHooks };

    const taskOptions = (task: unknown): unknown =>
      (g.task as (id: string, t: unknown, i: unknown, o: unknown) => unknown)(node.id, task, stepIn, options);

    switch (node.work.palette_task) {
      case "gen_task_none":
        return taskOptions(tasks.gen_task_none);
      case "gen_task_declared":
        return taskOptions(tasks.gen_task_declared);
      case "gen_task_loss":
        return taskOptions(tasks.gen_task_loss);
      case "gen_task_exponential":
        return taskOptions(tasks.gen_task_exponential);
      case "gen_task_slow":
        return taskOptions(tasks.gen_task_slow);
      case "gen_task_fanout":
        return taskOptions(tasks.gen_task_fanout);
      case "gen_task_refuse":
      case "gen_task_wait":
      case "gen_db_step":
      case "gen_db_step_retry":
      case "gen_hook_task":
        throw new Error(`${node.id}: ${node.work.palette_task} is no queued task`);
    }
  }

  function addChildNode(g: any, node: Node & { readonly t: "ChildNode" }, nodes: Map<string, any>): unknown {
    const waitsFor = waitsForOf(node.waits_for, nodes);

    if (node.child.t === "Durable") {
      return (g.child as (id: string, w: unknown, i: unknown, o: unknown) => unknown)(
        node.id,
        durableOf(node.child),
        runInput(node.child),
        { waitsFor },
      );
    }

    return (g.child as (id: string, w: unknown, i: unknown, o: unknown) => unknown)(
      node.id,
      graph,
      runInput(node.child),
      { waitsFor },
    );
  }

  function addSignalNode(g: any, node: Node & { readonly t: "SignalWaitNode" }, nodes: Map<string, any>): unknown {
    const waitsFor = waitsForOf(node.waits_for, nodes);

    const options = {
      until: Duration.hours(node.until),
      ...(node.match_key !== null ? { matchKey: node.match_key } : {}),
      waitsFor,
    };

    if (node.signal === "GenNote") {
      return (g.signalWait as (id: string, s: unknown, o: unknown) => unknown)(node.id, node.match_key === null ? GenNote : KeyedGenNote, options);
    }

    if (node.signal === "GenTight") {
      return (g.signalWait as (id: string, s: unknown, o: unknown) => unknown)(node.id, node.match_key === null ? GenTight : KeyedGenTight, options);
    }

    throw new Error(`${node.id}: a graph takes no ${node.signal} signal`);
  }

  function addNode(g: any, node: Node, nodes: Map<string, any>): unknown {
    switch (node.t) {
      case "TaskNode":
        return addTaskNode(g, node, nodes);
      case "ChildNode":
        return addChildNode(g, node, nodes);
      case "SignalWaitNode":
        return addSignalNode(g, node, nodes);
      case "SleepNode":
        return (g.sleep as (id: string, u: unknown, o: unknown) => unknown)(
          node.id,
          Duration.hours(node.units),
          { waitsFor: waitsForOf(node.waits_for, nodes) },
        );
      case "JoinNode":
        return (g.join as (id: string, j: unknown) => unknown)(node.id, joinOf(node.join, nodes));
    }
  }

  function buildGraph(g: unknown, value: RunInput): unknown {
    const spec = parseGraphText(value.text);
    const builder = asRecord(g);
    const nodes = new Map<string, any>();

    for (const node of spec.nodes) {
      nodes.set(node.id, addNode(builder, node, nodes));
    }

    return (builder.end as (r: unknown) => unknown)({
      output: nodes.get(spec.end.output),
      completesWhen: joinOf(spec.end.completes_when, nodes),
    });
  }

  const durableV1 = defineDurableFunction({
    name: "gen_durable",
    version: 1,
    input: RunInSchema,
    output: RunSummarySchema,
    errors: [GenError],
    execution: plan.durable.execution,
    deadline: null,
    signals: [GenNote, GenTight, GenAsk],
    published: [GEN_PUBLISHED],
    patches: [GEN_PATCH],
    otherTargets: [
      tasks.gen_task_none,
      tasks.gen_task_declared,
      tasks.gen_task_loss,
      tasks.gen_task_exponential,
      tasks.gen_task_slow,
      tasks.gen_task_fanout,
      tasks.gen_task_refuse,
      tasks.gen_task_wait,
      tasks.gen_db_step,
      tasks.gen_db_step_retry,
      tasks.gen_hook_task,
    ] as never,
  });

  const durableV1Impl = implement(durableV1, async (ctx: unknown, value: RunInput) => await interpretDurable(ctx, value) as never);

  const durableV2 = defineDurableFunction({
    name: "gen_durable",
    version: 2,
    input: RunInSchema,
    output: RunSummarySchema,
    errors: [GenError],
    execution: plan.durable.execution,
    deadline: null,
    signals: [GenNote, GenTight, GenAsk],
    published: [GEN_PUBLISHED],
    patches: [GEN_PATCH],
    otherTargets: [
      tasks.gen_task_none,
      tasks.gen_task_declared,
      tasks.gen_task_loss,
      tasks.gen_task_exponential,
      tasks.gen_task_slow,
      tasks.gen_task_fanout,
      tasks.gen_task_refuse,
      tasks.gen_task_wait,
      tasks.gen_db_step,
      tasks.gen_db_step_retry,
      tasks.gen_hook_task,
    ] as never,
  });

  const durableV2Impl = implement(durableV2, async (ctx: unknown, value: RunInput) => await interpretDurable(ctx, value) as never);

  const graph = defineGraph({
    name: "gen_graph",
    version: 1,
    input: RunInSchema,
    output: NodeValueSchema,
    execution: plan.graph.execution,
    deadline: null,
    signals: [GenNote, GenTight],
    otherTargets: [
      tasks.gen_task_none,
      tasks.gen_task_declared,
      tasks.gen_task_loss,
      tasks.gen_task_exponential,
      tasks.gen_task_slow,
      tasks.gen_task_fanout,
      tasks.gen_hook_task,
      durableV1,
      durableV2,
    ] as never,
  });

  const graphImpl = implement(graph, {
    checkInputs: checkInputs(),
    build: (g: unknown, value: RunInput) => buildGraph(g, value) as never,
  } as never);

  // The workflow versions a durable body runs as a child are in its step definitions (the Python body scan finds them
  // by name; this body is a helper call, so its otherTargets list names them here).
  for (const def of [durableV1, durableV2, graph]) {
    // SAFETY: a workflow definition holds the list of its other targets.
    const waits = (def as unknown as { readonly _otherTargets: unknown[] })._otherTargets;

    for (const target of [durableV1, durableV2, graph]) {
      if (!waits.includes(target)) {
        waits.push(target);
      }
    }
  }

  return {
    durableV1,
    durableV2,
    graph,
    implementations: [durableV1Impl, durableV2Impl, graphImpl],
  };
}

function checkWork(path: string, task: PaletteTaskName = "gen_task_none"): Work {
  return {
    t: "Work",
    path,
    palette_task: task,
    script: [{ t: "ScriptOk" }],
    hook: false,
  };
}

function checkInputs(): RunInput[] {
  const plain: Graph = {
    t: "Graph",
    path: "check1",
    nodes: [{ t: "TaskNode", id: "n0", work: checkWork("check1.n0"), waits_for: null, bind: [] }],
    end: { t: "GraphEnd", output: "n0", completes_when: { t: "AllOf", refs: [{ t: "Ref", node: "n0", ended: false }] } },
  };

  const joined: Graph = {
    t: "Graph",
    path: "check2",
    nodes: [
      { t: "TaskNode", id: "n0", work: checkWork("check2.n0"), waits_for: null, bind: [] },
      { t: "SleepNode", id: "n1", units: 1, waits_for: { t: "AllOf", refs: [{ t: "Ref", node: "n0", ended: false }] } },
      { t: "JoinNode", id: "n2", join: { t: "AnyOf", refs: [{ t: "Ref", node: "n0", ended: false }, { t: "Ref", node: "n1", ended: false }] } },
      {
        t: "TaskNode",
        id: "n3",
        work: checkWork("check2.n3", "gen_task_declared"),
        waits_for: { t: "AllOf", refs: [{ t: "Ref", node: "n0", ended: false }, { t: "Ref", node: "n1", ended: true }] },
        bind: [{ t: "ValueOf", node: "n0" }, { t: "OutcomeOf", node: "n1" }],
      },
    ],
    end: {
      t: "GraphEnd",
      output: "n3",
      completes_when: { t: "AllOf", refs: [{ t: "Ref", node: "n3", ended: false }, { t: "Ref", node: "n2", ended: false }] },
    },
  };

  const nested: Graph = {
    t: "Graph",
    path: "check3",
    nodes: [
      { t: "SignalWaitNode", id: "n0", signal: "GenNote", match_key: "k", until: 1, waits_for: null },
      {
        t: "ChildNode",
        id: "n1",
        child: { t: "Durable", path: "check3.n1", version: 1, body: [], ending: { t: "ReturnOk" } },
        waits_for: null,
      },
      { t: "ChildNode", id: "n2", child: plain, waits_for: { t: "AllOf", refs: [{ t: "Ref", node: "n1", ended: false }] } },
      {
        t: "TaskNode",
        id: "n3",
        work: checkWork("check3.n3", "gen_task_loss"),
        waits_for: {
          t: "QuorumOf",
          k: 2,
          refs: [{ t: "Ref", node: "n0", ended: true }, { t: "Ref", node: "n1", ended: false }, { t: "Ref", node: "n2", ended: true }],
        },
        bind: [{ t: "OutcomeOf", node: "n0" }, { t: "OutcomeOf", node: "n1" }, { t: "OutcomeOf", node: "n2" }],
      },
    ],
    end: { t: "GraphEnd", output: "n3", completes_when: { t: "AllOf", refs: [{ t: "Ref", node: "n3", ended: false }] } },
  };

  return [runInput(plain), runInput(joined), runInput(nested)];
}
