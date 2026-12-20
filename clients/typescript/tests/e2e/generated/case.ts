// The case text of a generated program (the TypeScript reading of the Python case types).

import { canonicalJson } from "./json.ts";
import type { JsonObject } from "./json.ts";

export type Mode = "isolated" | "shared_async" | "shared_thread" | "mixed";

export type StepKindName = "queued" | "inline" | "database";

export type SignalNameText = "GenNote" | "GenTight" | "GenAsk";

export type PaletteTaskName =
  | "gen_task_none"
  | "gen_task_declared"
  | "gen_task_loss"
  | "gen_task_exponential"
  | "gen_task_slow"
  | "gen_task_fanout"
  | "gen_task_refuse"
  | "gen_task_wait"
  | "gen_db_step"
  | "gen_db_step_retry"
  | "gen_hook_task";

export type RunningStepsName = "LET_RUNNING_STEPS_FINISH" | "STOP_RUNNING_STEPS";

export type KeepName = "forever" | "long";

export type ReadKindName = "now" | "new_id" | "origin" | "root_origin" | "segment_steps_left" | "patch_applies";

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
  readonly palette_task: PaletteTaskName;
  readonly script: readonly Behaviour[];
  readonly hook: boolean;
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

export type FinalEnding = ReturnOk | ReturnErr | BodyRaises;

export interface NewSegment {
  readonly t: "NewSegment";
  readonly version: 1 | 2;
  readonly body: readonly Stmt[];
  readonly ending: FinalEnding;
}

export type Ending = ReturnOk | ReturnErr | BodyRaises | NewSegment;

export interface Durable {
  readonly t: "Durable";
  readonly path: string;
  readonly version: 1 | 2;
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

export interface RepeatStart {
  readonly t: "RepeatStart";
  readonly path: string;
  readonly same_input: boolean;
}

export interface PauseRun {
  readonly t: "PauseRun";
  readonly path: string;
}

export interface ResumeRun {
  readonly t: "ResumeRun";
  readonly path: string;
}

export interface MoveToVersion {
  readonly t: "MoveToVersion";
  readonly path: string;
  readonly version: 1 | 2;
}

export type EventKind = SendSignal | CancelRun | PauseRun | ResumeRun | MoveToVersion | RepeatStart;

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

export interface PlainStart {
  readonly t: "PlainStart";
}

export interface KeyedStart {
  readonly t: "KeyedStart";
  readonly lose_first_reply: boolean;
}

export type RootStart = PlainStart | KeyedStart;

export interface KeyedSendRoot {
  readonly t: "KeyedSendRoot";
  readonly work: Work;
  readonly key: SendKey;
  readonly lose_first_reply: boolean;
}

export interface Case {
  readonly gen_version: number;
  readonly seed: string;
  readonly runtime: "test_runtime" | "live";
  readonly mode: Mode;
  readonly program: Run;
  readonly events: readonly Event[];
  readonly faults: readonly Fault[];
  readonly root_start: RootStart;
  readonly root_send: KeyedSendRoot | null;
}

export class CaseTextError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "CaseTextError";
  }
}

type FieldSpec =
  | { readonly k: "string" }
  | { readonly k: "int" }
  | { readonly k: "intLiteral"; readonly value: number }
  | { readonly k: "intValues"; readonly values: readonly number[] }
  | { readonly k: "bool" }
  | { readonly k: "literal"; readonly values: readonly string[] }
  | { readonly k: "nullableString" }
  | { readonly k: "nullableTag"; readonly tags: readonly string[] }
  | { readonly k: "array"; readonly item: FieldSpec }
  | { readonly k: "tag"; readonly tags: readonly string[] };

type DataclassSpec = { readonly k: "dataclass"; readonly name: string; readonly fields: Readonly<{ [key: string]: FieldSpec }> };

const STRING: FieldSpec = { k: "string" };
const INT: FieldSpec = { k: "int" };
const BOOL: FieldSpec = { k: "bool" };
const NULLABLE_STRING: FieldSpec = { k: "nullableString" };

function literal(...values: string[]): FieldSpec {
  return { k: "literal", values };
}

function array(item: FieldSpec): FieldSpec {
  return { k: "array", item };
}

function nullableTag(...tags: string[]): FieldSpec {
  return { k: "nullableTag", tags };
}

function tag(...tags: string[]): FieldSpec {
  return { k: "tag", tags };
}

const MODES = ["isolated", "shared_async", "shared_thread", "mixed"];
const RUNTIMES = ["test_runtime", "live"];

const PALETTE_TASKS = [
  "gen_task_none",
  "gen_task_declared",
  "gen_task_loss",
  "gen_task_exponential",
  "gen_task_slow",
  "gen_task_fanout",
  "gen_task_refuse",
  "gen_task_wait",
  "gen_db_step",
  "gen_db_step_retry",
  "gen_hook_task",
];

const STEP_KINDS = ["queued", "inline", "database"];
const SIGNAL_NAMES = ["GenNote", "GenTight", "GenAsk"];
const LIST_LIMITS = ["per_creating_run", "none"];
const AT_PARENT_ENDS = ["CANCEL", "KEEP_RUNNING"];
const RUNNING_STEPS = ["LET_RUNNING_STEPS_FINISH", "STOP_RUNNING_STEPS"];
const KEEP_NAMES = ["forever", "long"];
const READ_KINDS = ["now", "new_id", "origin", "root_origin", "segment_steps_left", "patch_applies"];

const BEHAVIOURS = ["ScriptOk", "ScriptDeclaredError", "ScriptRaises"];
const ON_FAILS = ["OnFailContinue", "OnFailReturnErr", "OnFailReturnOutcome"];
const MEMBERS = ["PendingMember", "ArrivalMember"];

const STMTS = [
  "RunStep",
  "StartStep",
  "StartStepList",
  "RunChild",
  "StartChild",
  "WaitFirst",
  "WaitAll",
  "WaitAllList",
  "StopSteps",
  "Sleep",
  "Publish",
  "Read",
  "Record",
  "Send",
  "StartRun",
];

const FINAL_ENDINGS = ["ReturnOk", "ReturnErr", "BodyRaises"];
const ENDINGS = ["ReturnOk", "ReturnErr", "BodyRaises", "NewSegment"];
const RUNS = ["Durable", "Graph"];
const JOINS = ["AllOf", "AnyOf", "QuorumOf"];
const BOUNDS = ["ValueOf", "OutcomeOf"];
const NODES = ["TaskNode", "ChildNode", "SignalWaitNode", "SleepNode", "JoinNode"];
const EVENT_KINDS = ["SendSignal", "CancelRun", "PauseRun", "ResumeRun", "MoveToVersion", "RepeatStart"];
const ROOT_STARTS = ["PlainStart", "KeyedStart"];

const REF: DataclassSpec = { k: "dataclass", name: "Ref", fields: { node: STRING, ended: BOOL } };
const WORK: DataclassSpec = { k: "dataclass", name: "Work", fields: { path: STRING, palette_task: literal(...PALETTE_TASKS), script: array(tag(...BEHAVIOURS)), hook: BOOL } };
const SEND_KEY: DataclassSpec = { k: "dataclass", name: "SendKey", fields: { text: STRING, keep: literal(...KEEP_NAMES) } };
const DURABLE_OR_GRAPH = tag(...RUNS);
const JOIN = tag(...JOINS);
const STMT = tag(...STMTS);
const MEMBER = tag(...MEMBERS);
const BOUND = tag(...BOUNDS);
const NODE = tag(...NODES);

const DATACLASSES: Readonly<{ [key: string]: DataclassSpec }> = {
  ScriptOk: { k: "dataclass", name: "ScriptOk", fields: {} },
  ScriptDeclaredError: { k: "dataclass", name: "ScriptDeclaredError", fields: { code: STRING } },
  ScriptRaises: { k: "dataclass", name: "ScriptRaises", fields: {} },
  Work: WORK,
  OnFailContinue: { k: "dataclass", name: "OnFailContinue", fields: {} },
  OnFailReturnErr: { k: "dataclass", name: "OnFailReturnErr", fields: { code: STRING } },
  OnFailReturnOutcome: { k: "dataclass", name: "OnFailReturnOutcome", fields: {} },
  RunStep: { k: "dataclass", name: "RunStep", fields: { kind: literal(...STEP_KINDS), work: { k: "tag", tags: ["Work"] }, on_fail: tag(...ON_FAILS) } },
  StartStep: { k: "dataclass", name: "StartStep", fields: { label: STRING, work: { k: "tag", tags: ["Work"] } } },
  StartStepList: { k: "dataclass", name: "StartStepList", fields: { label: STRING, works: array({ k: "tag", tags: ["Work"] }), limit: literal(...LIST_LIMITS) } },
  RunChild: { k: "dataclass", name: "RunChild", fields: { child: DURABLE_OR_GRAPH, on_fail: tag(...ON_FAILS) } },
  StartChild: { k: "dataclass", name: "StartChild", fields: { label: STRING, child: DURABLE_OR_GRAPH, at_parent_end: literal(...AT_PARENT_ENDS) } },
  PendingMember: { k: "dataclass", name: "PendingMember", fields: { label: STRING } },
  ArrivalMember: { k: "dataclass", name: "ArrivalMember", fields: { label: STRING, signal: literal(...SIGNAL_NAMES), match_key: NULLABLE_STRING } },
  WaitFirst: { k: "dataclass", name: "WaitFirst", fields: { members: array(MEMBER), until: INT } },
  WaitAll: { k: "dataclass", name: "WaitAll", fields: { labels: array(STRING) } },
  WaitAllList: { k: "dataclass", name: "WaitAllList", fields: { label: STRING } },
  StopSteps: { k: "dataclass", name: "StopSteps", fields: { labels: array(STRING) } },
  Sleep: { k: "dataclass", name: "Sleep", fields: { units: INT } },
  Publish: { k: "dataclass", name: "Publish", fields: { text: STRING } },
  Read: { k: "dataclass", name: "Read", fields: { kind: literal(...READ_KINDS) } },
  Record: { k: "dataclass", name: "Record", fields: { text: STRING } },
  SendKey: SEND_KEY,
  Send: { k: "dataclass", name: "Send", fields: { work: { k: "tag", tags: ["Work"] }, key: nullableTag("SendKey") } },
  StartRun: { k: "dataclass", name: "StartRun", fields: { child: DURABLE_OR_GRAPH, key: nullableTag("SendKey") } },
  ReturnOk: { k: "dataclass", name: "ReturnOk", fields: {} },
  ReturnErr: { k: "dataclass", name: "ReturnErr", fields: { code: STRING } },
  BodyRaises: { k: "dataclass", name: "BodyRaises", fields: {} },
  NewSegment: { k: "dataclass", name: "NewSegment", fields: { version: { k: "intValues", values: [1, 2] }, body: array(STMT), ending: tag(...FINAL_ENDINGS) } },
  Durable: { k: "dataclass", name: "Durable", fields: { path: STRING, version: { k: "intValues", values: [1, 2] }, body: array(STMT), ending: tag(...ENDINGS) } },
  Ref: REF,
  AllOf: { k: "dataclass", name: "AllOf", fields: { refs: array({ k: "tag", tags: ["Ref"] }) } },
  AnyOf: { k: "dataclass", name: "AnyOf", fields: { refs: array({ k: "tag", tags: ["Ref"] }) } },
  QuorumOf: { k: "dataclass", name: "QuorumOf", fields: { k: INT, refs: array({ k: "tag", tags: ["Ref"] }) } },
  ValueOf: { k: "dataclass", name: "ValueOf", fields: { node: STRING } },
  OutcomeOf: { k: "dataclass", name: "OutcomeOf", fields: { node: STRING } },
  TaskNode: { k: "dataclass", name: "TaskNode", fields: { id: STRING, work: { k: "tag", tags: ["Work"] }, waits_for: nullableTag(...JOINS), bind: array(BOUND) } },
  ChildNode: { k: "dataclass", name: "ChildNode", fields: { id: STRING, child: DURABLE_OR_GRAPH, waits_for: nullableTag(...JOINS) } },
  SignalWaitNode: { k: "dataclass", name: "SignalWaitNode", fields: { id: STRING, signal: literal(...SIGNAL_NAMES), match_key: NULLABLE_STRING, until: INT, waits_for: nullableTag(...JOINS) } },
  SleepNode: { k: "dataclass", name: "SleepNode", fields: { id: STRING, units: INT, waits_for: nullableTag(...JOINS) } },
  JoinNode: { k: "dataclass", name: "JoinNode", fields: { id: STRING, join: JOIN } },
  GraphEnd: { k: "dataclass", name: "GraphEnd", fields: { output: STRING, completes_when: JOIN } },
  Graph: { k: "dataclass", name: "Graph", fields: { path: STRING, nodes: array(NODE), end: { k: "tag", tags: ["GraphEnd"] } } },
  SendSignal: { k: "dataclass", name: "SendSignal", fields: { path: STRING, signal: literal(...SIGNAL_NAMES), payload: STRING, match_key: NULLABLE_STRING, dedup_key: NULLABLE_STRING } },
  CancelRun: { k: "dataclass", name: "CancelRun", fields: { path: STRING, running_steps: literal(...RUNNING_STEPS) } },
  PauseRun: { k: "dataclass", name: "PauseRun", fields: { path: STRING } },
  ResumeRun: { k: "dataclass", name: "ResumeRun", fields: { path: STRING } },
  MoveToVersion: { k: "dataclass", name: "MoveToVersion", fields: { path: STRING, version: { k: "intValues", values: [1, 2] } } },
  RepeatStart: { k: "dataclass", name: "RepeatStart", fields: { path: STRING, same_input: BOOL } },
  Event: { k: "dataclass", name: "Event", fields: { window: INT, kind: tag(...EVENT_KINDS) } },
  Fault: { k: "dataclass", name: "Fault", fields: { step_index: INT, point: STRING } },
  PlainStart: { k: "dataclass", name: "PlainStart", fields: {} },
  KeyedStart: { k: "dataclass", name: "KeyedStart", fields: { lose_first_reply: BOOL } },
  KeyedSendRoot: { k: "dataclass", name: "KeyedSendRoot", fields: { work: { k: "tag", tags: ["Work"] }, key: { k: "tag", tags: ["SendKey"] }, lose_first_reply: BOOL } },
  Case: {
    k: "dataclass",
    name: "Case",
    fields: {
      gen_version: INT,
      seed: STRING,
      runtime: literal(...RUNTIMES),
      mode: literal(...MODES),
      program: DURABLE_OR_GRAPH,
      events: array({ k: "tag", tags: ["Event"] }),
      faults: array({ k: "tag", tags: ["Fault"] }),
      root_start: tag(...ROOT_STARTS),
      root_send: nullableTag("KeyedSendRoot"),
    },
  },
};

function refuseFloatTokens(text: string): void {
  let inString = false;
  let escaped = false;

  for (let index = 0; index < text.length; index += 1) {
    const char = text[index] ?? "";

    if (inString) {
      if (escaped) {
        escaped = false;
      } else if (char === "\\") {
        escaped = true;
      } else if (char === '"') {
        inString = false;
      }

      continue;
    }

    if (char === '"') {
      inString = true;
      continue;
    }

    if (char === "-" || (char >= "0" && char <= "9")) {
      let end = index + 1;

      while (end < text.length && /[0-9eE+.-]/.test(text[end] ?? "")) {
        end += 1;
      }

      const token = text.slice(index, end);

      if (/[.eE]/.test(token)) {
        throw new CaseTextError(`a float (${token}) is not allowed in a case text`);
      }

      index = end - 1;
    }
  }
}

function isObject(value: unknown): value is { [key: string]: unknown } {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function decodeDataclass(spec: DataclassSpec, data: unknown, where: string): unknown {
  if (!isObject(data)) {
    throw new CaseTextError(`${where}: expected an object`);
  }

  if (data["t"] !== spec.name) {
    throw new CaseTextError(`${where}: expected type ${spec.name}, found ${JSON.stringify(data["t"])}`);
  }

  const expected = new Set([...Object.keys(spec.fields), "t"]);
  const keys = Object.keys(data);
  const missing = [...expected].filter((key) => !Object.hasOwn(data, key));
  const extra = keys.filter((key) => !expected.has(key));

  if (missing.length > 0 || extra.length > 0) {
    throw new CaseTextError(`${where}: keys ${JSON.stringify([...keys].sort())} differ from ${JSON.stringify([...expected].sort())}`);
  }

  for (const [name, field] of Object.entries(spec.fields)) {
    decodeSpec(field, data[name], `${where}.${name}`);
  }

  return data;
}

function decodeTag(tags: readonly string[], data: unknown, where: string): void {
  if (!isObject(data) || typeof data["t"] !== "string") {
    throw new CaseTextError(`${where}: expected a tagged object`);
  }

  if (!tags.includes(data["t"])) {
    throw new CaseTextError(`${where}: type ${JSON.stringify(data["t"])} is not one of ${JSON.stringify(tags)}`);
  }

  const spec = DATACLASSES[data["t"]];

  if (spec === undefined) {
    throw new CaseTextError(`${where}: no decoder for type ${data["t"]}`);
  }

  decodeDataclass(spec, data, where);
}

function decodeSpec(spec: FieldSpec, data: unknown, where: string): void {
  switch (spec.k) {
    case "string":
      if (typeof data !== "string") {
        throw new CaseTextError(`${where}: expected a string`);
      }

      return;
    case "int":
      if (typeof data !== "number" || !Number.isSafeInteger(data)) {
        throw new CaseTextError(`${where}: expected an integer`);
      }

      return;
    case "intLiteral":
      if (data !== spec.value) {
        throw new CaseTextError(`${where}: ${JSON.stringify(data)} is not ${String(spec.value)}`);
      }

      return;
    case "intValues":
      if (typeof data !== "number" || !spec.values.includes(data)) {
        throw new CaseTextError(`${where}: ${JSON.stringify(data)} is not one of ${JSON.stringify(spec.values)}`);
      }

      return;
    case "bool":
      if (typeof data !== "boolean") {
        throw new CaseTextError(`${where}: expected a boolean`);
      }

      return;
    case "literal":
      if (typeof data !== "string" || !spec.values.includes(data)) {
        throw new CaseTextError(`${where}: ${JSON.stringify(data)} is not one of ${JSON.stringify(spec.values)}`);
      }

      return;
    case "nullableString":
      if (data !== null && typeof data !== "string") {
        throw new CaseTextError(`${where}: expected null or a string`);
      }

      return;
    case "nullableTag":
      if (data === null) {
        return;
      }

      decodeTag(spec.tags, data, where);

      return;
    case "array":
      if (!Array.isArray(data)) {
        throw new CaseTextError(`${where}: expected a list`);
      }

      data.forEach((item, index) => decodeSpec(spec.item, item, `${where}[${index}]`));

      return;
    case "tag":
      decodeTag(spec.tags, data, where);

      return;
  }
}

function parseJsonText(text: string, where: string): unknown {
  refuseFloatTokens(text);

  try {
    return JSON.parse(text) as unknown;
  } catch (failure) {
    throw new CaseTextError(`${where} text is not JSON: ${String(failure)}`);
  }
}

export function parseCase(text: string): Case {
  const parsed = parseJsonText(text, "case");
  decodeDataclass(DATACLASSES["Case"] as DataclassSpec, parsed, "case");

  return parsed as Case;
}

export function parseRunText(text: string): Run {
  const parsed = parseJsonText(text, "run input");
  decodeTag(RUNS, parsed, "run input");

  return parsed as Run;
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

export function durableBodies(run: Durable): Stmt[][] {
  const bodies: Stmt[][] = [[...run.body]];
  let ending: Ending = run.ending;

  while (ending.t === "NewSegment") {
    bodies.push([...ending.body]);
    ending = ending.ending;
  }

  return bodies;
}

export function childRuns(run: Run): Run[] {
  if (run.t === "Graph") {
    return run.nodes.filter((node): node is ChildNode => node.t === "ChildNode").map((node) => node.child);
  }

  const found: Run[] = [];

  for (const body of durableBodies(run)) {
    for (const stmt of body) {
      if (stmt.t === "RunChild" || stmt.t === "StartChild") {
        found.push(stmt.child);
      } else if (stmt.t === "StartRun" && !found.includes(stmt.child)) {
        found.push(stmt.child);
      }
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
