// The case text of a generated program (the TypeScript reading of the Python case types).

import { canonicalJson } from "./json.ts";
import type { JsonObject } from "./json.ts";

export type Mode = "isolated" | "shared_async" | "shared_thread" | "mixed";
export type StepKindName = "queued" | "inline" | "database";
export type SignalNameText = "GenNote" | "GenTight" | "GenAsk";
export type RunningStepsName = "LET_RUNNING_STEPS_FINISH" | "STOP_RUNNING_STEPS";
export type KeepName = "forever" | "long";
export type ReadKindName = "now" | "new_id" | "origin" | "root_origin" | "segment_steps_left";

export interface ScriptOk {
  readonly t: "ScriptOk";
}

export interface ScriptDeclaredError {
  readonly t: "ScriptDeclaredError";
  readonly code: string;
}

export interface ScriptRaises {
  readonly t: "ScriptRaises";
}

export type Behaviour = ScriptOk | ScriptDeclaredError | ScriptRaises;

export interface Work {
  readonly t: "Work";
  readonly path: string;
  readonly palette_task: string;
  readonly script: readonly Behaviour[];
}

export interface OnFailContinue {
  readonly t: "OnFailContinue";
}

export interface OnFailReturnErr {
  readonly t: "OnFailReturnErr";
  readonly code: string;
}

export interface OnFailReturnOutcome {
  readonly t: "OnFailReturnOutcome";
}

export type OnFail = OnFailContinue | OnFailReturnErr | OnFailReturnOutcome;

export interface RunStep {
  readonly t: "RunStep";
  readonly kind: StepKindName;
  readonly work: Work;
  readonly on_fail: OnFail;
}

export interface StartStep {
  readonly t: "StartStep";
  readonly label: string;
  readonly work: Work;
}

export interface StartStepList {
  readonly t: "StartStepList";
  readonly label: string;
  readonly works: readonly Work[];
  readonly limit: "per_creating_run" | "none";
}

export interface RunChild {
  readonly t: "RunChild";
  readonly child: Run;
  readonly on_fail: OnFail;
}

export interface StartChild {
  readonly t: "StartChild";
  readonly label: string;
  readonly child: Run;
  readonly at_parent_end: "CANCEL" | "KEEP_RUNNING";
}

export interface PendingMember {
  readonly t: "PendingMember";
  readonly label: string;
}

export interface ArrivalMember {
  readonly t: "ArrivalMember";
  readonly label: string;
  readonly signal: SignalNameText;
  readonly match_key: string | null;
}

export type Member = PendingMember | ArrivalMember;

export interface WaitFirst {
  readonly t: "WaitFirst";
  readonly members: readonly Member[];
  readonly until: number;
}

export interface WaitAll {
  readonly t: "WaitAll";
  readonly labels: readonly string[];
}

export interface WaitAllList {
  readonly t: "WaitAllList";
  readonly label: string;
}

export interface StopSteps {
  readonly t: "StopSteps";
  readonly labels: readonly string[];
}

export interface Sleep {
  readonly t: "Sleep";
  readonly units: number;
}

export interface Publish {
  readonly t: "Publish";
  readonly text: string;
}

export interface Read {
  readonly t: "Read";
  readonly kind: ReadKindName;
}

export interface Record {
  readonly t: "Record";
  readonly text: string;
}

export interface SendKey {
  readonly t: "SendKey";
  readonly text: string;
  readonly keep: KeepName;
}

export interface Send {
  readonly t: "Send";
  readonly work: Work;
  readonly key: SendKey | null;
}

export interface StartRun {
  readonly t: "StartRun";
  readonly child: Run;
  readonly key: SendKey | null;
}

export type Stmt =
  | RunStep
  | StartStep
  | StartStepList
  | RunChild
  | StartChild
  | WaitFirst
  | WaitAll
  | WaitAllList
  | StopSteps
  | Sleep
  | Publish
  | Read
  | Record
  | Send
  | StartRun;

export interface ReturnOk {
  readonly t: "ReturnOk";
}

export interface ReturnErr {
  readonly t: "ReturnErr";
  readonly code: string;
}

export interface BodyRaises {
  readonly t: "BodyRaises";
}

export type Ending = ReturnOk | ReturnErr | BodyRaises;

export interface Durable {
  readonly t: "Durable";
  readonly path: string;
  readonly version: 1;
  readonly body: readonly Stmt[];
  readonly ending: Ending;
}

export interface Ref {
  readonly t: "Ref";
  readonly node: string;
  readonly ended: boolean;
}

export interface AllOf {
  readonly t: "AllOf";
  readonly refs: readonly Ref[];
}

export interface AnyOf {
  readonly t: "AnyOf";
  readonly refs: readonly Ref[];
}

export interface QuorumOf {
  readonly t: "QuorumOf";
  readonly k: number;
  readonly refs: readonly Ref[];
}

export type Join = AllOf | AnyOf | QuorumOf;

export interface ValueOf {
  readonly t: "ValueOf";
  readonly node: string;
}

export interface OutcomeOf {
  readonly t: "OutcomeOf";
  readonly node: string;
}

export type Bound = ValueOf | OutcomeOf;

export interface TaskNode {
  readonly t: "TaskNode";
  readonly id: string;
  readonly work: Work;
  readonly waits_for: Join | null;
  readonly bind: readonly Bound[];
}

export interface ChildNode {
  readonly t: "ChildNode";
  readonly id: string;
  readonly child: Run;
  readonly waits_for: Join | null;
}

export interface SignalWaitNode {
  readonly t: "SignalWaitNode";
  readonly id: string;
  readonly signal: SignalNameText;
  readonly match_key: string | null;
  readonly until: number;
  readonly waits_for: Join | null;
}

export interface SleepNode {
  readonly t: "SleepNode";
  readonly id: string;
  readonly units: number;
  readonly waits_for: Join | null;
}

export interface JoinNode {
  readonly t: "JoinNode";
  readonly id: string;
  readonly join: Join;
}

export type Node = TaskNode | ChildNode | SignalWaitNode | SleepNode | JoinNode;

export interface GraphEnd {
  readonly t: "GraphEnd";
  readonly output: string;
  readonly completes_when: Join;
}

export interface Graph {
  readonly t: "Graph";
  readonly path: string;
  readonly nodes: readonly Node[];
  readonly end: GraphEnd;
}

export type Run = Durable | Graph;

export interface SendSignal {
  readonly t: "SendSignal";
  readonly path: string;
  readonly signal: SignalNameText;
  readonly payload: string;
  readonly match_key: string | null;
  readonly dedup_key: string | null;
}

export interface CancelRun {
  readonly t: "CancelRun";
  readonly path: string;
  readonly running_steps: RunningStepsName;
}

export type EventKind = SendSignal | CancelRun;

export interface Event {
  readonly t: "Event";
  readonly window: number;
  readonly kind: EventKind;
}

export interface Fault {
  readonly t: "Fault";
  readonly step_index: number;
  readonly point: string;
}

export interface Case {
  readonly gen_version: number;
  readonly seed: string;
  readonly runtime: "test_runtime" | "live";
  readonly mode: Mode;
  readonly program: Run;
  readonly events: readonly Event[];
  readonly faults: readonly Fault[];
}

export function parseCase(text: string): Case {
  const parsed: unknown = JSON.parse(text);

  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("a case text is a JSON object");
  }

  return parsed as Case;
}

export function parseRunText(text: string): Run {
  const parsed: unknown = JSON.parse(text);

  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("a run input is a JSON object");
  }

  const record = parsed as { readonly t?: unknown };
  const run = parsed as Run;

  if (record.t === "Durable" || record.t === "Graph") {
    return run;
  }

  throw new Error(`a run input has type ${JSON.stringify(record.t)}`);
}

export function parseDurableText(text: string): Durable {
  const run = parseRunText(text);

  if (run.t !== "Durable") {
    throw new Error(`expected a durable run, found ${run.t}`);
  }

  return run;
}

export function parseGraphText(text: string): Graph {
  const run = parseRunText(text);

  if (run.t !== "Graph") {
    throw new Error(`expected a graph run, found ${run.t}`);
  }

  return run;
}

export function runInput(run: Run): { readonly text: string } {
  return { text: canonicalJson(run) };
}

export function childRuns(run: Run): Run[] {
  if (run.t === "Graph") {
    return run.nodes.filter((node): node is ChildNode => node.t === "ChildNode").map((node) => node.child);
  }

  const found: Run[] = [];

  for (const stmt of run.body) {
    if (stmt.t === "RunChild" || stmt.t === "StartChild") {
      found.push(stmt.child);
    } else if (stmt.t === "StartRun" && !found.includes(stmt.child)) {
      found.push(stmt.child);
    }
  }

  return found;
}

export function iterRuns(run: Run): Array<readonly [Run, number]> {
  const stack: Array<readonly [Run, number]> = [[run, 1]];
  const found: Array<readonly [Run, number]> = [];

  while (stack.length > 0) {
    const item = stack.pop();

    if (item === undefined) {
      continue;
    }

    const [current, depth] = item;

    found.push([current, depth]);

    for (const child of childRuns(current)) {
      stack.push([child, depth + 1]);
    }
  }

  return found;
}

export function durableSpecAt(program: Run, path: string): Durable | null {
  for (const [run] of iterRuns(program)) {
    if (run.path === path && run.t === "Durable") {
      return run;
    }
  }

  return null;
}

export function workInputOf(work: Work, stepKind: StepKindName): JsonObject {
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
