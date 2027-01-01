// The option keys that each call takes. A program with no type check, or with a wider object, can give a key that a
// call does not take; the call refuses it and names it. Each list is written out, and its type is taken from the
// signature of its call, so the compiler checks that the list has exactly the keys of that type: a key that the type
// gets or loses is a type error here.

import type {
  CancelRunOptions,
  CancelTaskOptions,
  CandidateOptions,
  CommandOptions,
  Feed,
  GraphBuilder,
  Perennial,
  KeyedSendOptions,
  KeyedStartOptions,
  Limits,
  Ops,
  PageOptions,
  RunCommands,
  RunFilterApi,
  SchedulePattern,
  Schedules,
  SendOptions,
  SignalOptions,
  SignalOrStartOptions,
  StartOptions,
  StepItem,
  TestRuntime,
  TestRuntimeApi,
  WorkflowContext,
} from "../api/types.ts";
import { PerennialDefect } from "../defect.ts";

/** The keys that a value of `T`, or of a member of a union `T`, can have: not a key whose type is `never` in it. */
type PossibleKey<T> = T extends unknown
  ? { [K in keyof T]-?: [Exclude<T[K], undefined>] extends [never] ? never : K }[keyof T] & string
  : never;

/** The keys that a call takes: exactly the keys of its option type `T`. */
export type OptionKeys<T> = Readonly<Record<PossibleKey<NonNullable<T>>, true>>;

export const SEND_KEYS: OptionKeys<SendOptions> = { startBy: true, delay: true, priority: true, retention: true, queue: true };

export const KEYED_SEND_KEYS: OptionKeys<KeyedSendOptions> = {
  startBy: true, delay: true, priority: true, retention: true, queue: true, key: true,
};

export const START_KEYS: OptionKeys<StartOptions> = { deadline: true, delay: true, priority: true, retention: true };

export const KEYED_START_KEYS: OptionKeys<KeyedStartOptions> = {
  deadline: true, delay: true, priority: true, retention: true, key: true,
};

export const SIGNAL_KEYS: OptionKeys<SignalOptions> = { dedupKey: true, matchKey: true };

export const SIGNAL_OR_START_KEYS: OptionKeys<SignalOrStartOptions> = {
  deadline: true, delay: true, priority: true, retention: true, key: true, dedupKey: true, matchKey: true,
};

export const PAGE_KEYS: OptionKeys<PageOptions> = { pageSize: true, after: true };

export const COMMAND_KEYS: OptionKeys<CommandOptions> = { reason: true };
export const CANCEL_TASK_KEYS: OptionKeys<CancelTaskOptions> = { reason: true, scope: true };
export const CANCEL_WORKFLOW_KEYS: OptionKeys<CancelRunOptions> = { reason: true, runningSteps: true };
export const FAIL_KEYS: OptionKeys<Parameters<RunCommands<"APP">["fail"]>[1]> = { reason: true, runningSteps: true };
export const UNBLOCK_KEYS: OptionKeys<Parameters<RunCommands<"APP">["unblock"]>[1]> = { reason: true, quarantine: true };
export const REQUEST_END_KEYS: OptionKeys<Parameters<RunCommands<"APP">["requestEnd"]>[1]> = { reason: true, window: true };
export const MOVE_VERSION_KEYS: OptionKeys<Parameters<RunCommands<"APP">["moveToVersion"]>[1]> = { reason: true, version: true };
export const RERUN_KEYS: OptionKeys<Parameters<Perennial["rerun"]>[1]> = { reason: true };
export const RERUN_KEYED_KEYS: OptionKeys<Parameters<Perennial["rerunKeyed"]>[1]> = { reason: true, key: true };

// The options of `inTransaction` on an app database. The call is overloaded over generic types, so the type is written
// here; `createInTransaction` reads the same type.
export interface OutboxTransactionOptions {
  readonly database: string;
}

export const OUTBOX_TRANSACTION_KEYS: OptionKeys<OutboxTransactionOptions> = { database: true };

export const TEST_RUNTIME_KEYS: OptionKeys<Parameters<TestRuntimeApi["create"]>[1]> = {
  url: true, wakeUpCrashLimit: true, giveUpAfter: true,
};

export const RUN_UNTIL_IDLE_KEYS: OptionKeys<Parameters<TestRuntime["runUntilIdle"]>[0]> = { maxItems: true };

export const WAIT_KEYS: OptionKeys<Parameters<Perennial["wait"]>[1]> = { maxWait: true };
export const WAIT_REPLY_KEYS: OptionKeys<Parameters<Perennial["waitReply"]>[1]> = { maxWait: true };
export const WAIT_CHANGE_KEYS: OptionKeys<Parameters<Perennial["waitChange"]>[1]> = { maxWait: true, after: true };
export const WAIT_PUBLISHED_KEYS: OptionKeys<Parameters<Perennial["waitPublished"]>[2]> = { maxWait: true, after: true };
export const WAIT_OUTPUT_KEYS: OptionKeys<Parameters<Perennial["waitOutput"]>[1]> = { maxWait: true, after: true };

// `endHooks` is overloaded, and `Parameters` reads only the last overload: both option forms are read here.
type EndHooksOptions = Perennial["endHooks"] extends {
  (run: infer _Run): unknown;
  (run: infer _StepRun, options: infer Step): unknown;
  (run: infer _NodeRun, options: infer Node): unknown;
}
  ? Step | Node
  : never;

export const END_HOOKS_KEYS: OptionKeys<EndHooksOptions> = { step: true, node: true };

export const SCHEDULE_FIRE_KEYS: OptionKeys<Parameters<Schedules["fire"]>[1]> = { reason: true, fireTime: true };

export const SCHEDULE_FIRES_KEYS: OptionKeys<Parameters<Schedules["fires"]>[1]> = {
  pageSize: true, after: true, from: true, to: true,
};

export const FIRE_TIMES_KEYS: OptionKeys<Parameters<SchedulePattern["fireTimes"]>[0]> = {
  timezone: true, start: true, end: true, limit: true,
};

export const SET_MAX_OPEN_KEYS: OptionKeys<Parameters<Limits["setMaxOpen"]>[1]> = { reason: true, maxOpen: true };

export const LIMIT_RUNS_KEYS: OptionKeys<Parameters<Limits["listRuns"]>[1]> = {
  pageSize: true, after: true, role: true, key: true,
};

export const FEED_REGISTER_KEYS: OptionKeys<Parameters<Feed["register"]>[1]> = { start: true, maxLag: true };
export const FEED_READ_KEYS: OptionKeys<Parameters<Feed["acknowledgeAndRead"]>[1]> = { acknowledgeTo: true, maxWait: true };
export const REGISTERED_WORKFLOW_KEYS: OptionKeys<Parameters<Ops["registeredWorkflow"]>[1]> = { version: true };
export const REPLAY_TEST_KEYS: OptionKeys<Parameters<Ops["replayTest"]>[0]> = { maxRuns: true };
export const WEB_UI_KEYS: OptionKeys<Parameters<Ops["webUi"]>[0]> = { access: true, allowCommands: true, traceLink: true, styleSheetUrl: true };

export const OPEN_TASK_RUNS_KEYS: OptionKeys<Parameters<RunFilterApi["openTaskRuns"]>[0]> = {
  task: true, states: true, before: true,
};

export const ENDED_TASK_RUNS_KEYS: OptionKeys<Parameters<RunFilterApi["endedTaskRuns"]>[0]> = {
  task: true, ends: true, before: true,
};

export const OPEN_WORKFLOW_RUNS_KEYS: OptionKeys<Parameters<RunFilterApi["openWorkflowRuns"]>[0]> = {
  workflow: true, states: true, before: true,
};

export const ENDED_WORKFLOW_RUNS_KEYS: OptionKeys<Parameters<RunFilterApi["endedWorkflowRuns"]>[0]> = {
  children: true, workflow: true, ends: true, before: true,
};

export const QUARANTINED_RUNS_KEYS: OptionKeys<Parameters<RunFilterApi["quarantinedWorkflowRuns"]>[0]> = {
  workflow: true, reasons: true, before: true,
};

export const STEP_KEYS: OptionKeys<Parameters<WorkflowContext["runStep"]>[2]> = {
  startBy: true, priority: true, endHooks: true, among: true,
};

export const STEP_ITEM_KEYS: OptionKeys<StepItem<unknown, unknown, unknown>> = {
  input: true, startBy: true, priority: true, endHooks: true,
};

export const AMONG_KEYS: OptionKeys<CandidateOptions<unknown>> = { among: true };
export const INLINE_STEP_KEYS: OptionKeys<Parameters<WorkflowContext["runInlineStep"]>[2]> = { endHooks: true, among: true };

export const CHILD_KEYS: OptionKeys<Parameters<WorkflowContext["runChild"]>[2]> = {
  deadline: true, priority: true, endHooks: true, among: true,
};

export const START_CHILD_KEYS: OptionKeys<Parameters<WorkflowContext["startChild"]>[2]> = {
  deadline: true, priority: true, endHooks: true, among: true, whenParentEnds: true,
};

/** The keys of the options of `ctx.wait`, `ctx.waitFirst` and `ctx.waitFirstList`. */
export const WAIT_MEMBER_KEYS: OptionKeys<Parameters<WorkflowContext["wait" | "waitFirst" | "waitFirstList"]>[1]> = { until: true, unfinished: true };
export const WAIT_ALL_KEYS: OptionKeys<Parameters<WorkflowContext["waitAllList"]>[1]> = { until: true, onSignal: true };

export const NODE_TASK_KEYS: OptionKeys<Parameters<GraphBuilder["task"]>[3]> = {
  waitsFor: true, startBy: true, queue: true, priority: true, publishAs: true, endHooks: true, among: true,
};

export const NODE_CHILD_KEYS: OptionKeys<Parameters<GraphBuilder["child"]>[3]> = {
  waitsFor: true, deadline: true, priority: true, endHooks: true, among: true,
};

export const NODE_SIGNAL_KEYS: OptionKeys<Parameters<GraphBuilder["signalWait"]>[2]> = { waitsFor: true, until: true, matchKey: true };
export const NODE_SLEEP_KEYS: OptionKeys<Parameters<GraphBuilder["sleep"]>[2]> = { waitsFor: true };

const ITEM_KEYS_CACHE = new WeakMap<Readonly<Record<string, true>>, Readonly<Record<string, true>>>([
  [SEND_KEYS, Object.freeze({ ...SEND_KEYS, input: true })],
  [KEYED_SEND_KEYS, Object.freeze({ ...KEYED_SEND_KEYS, input: true })],
  [START_KEYS, Object.freeze({ ...START_KEYS, input: true })],
  [KEYED_START_KEYS, Object.freeze({ ...KEYED_START_KEYS, input: true })],
]);

/** The keys of one batch item: those of the options of its call, and `input`. */
export function itemKeys(options: Readonly<Record<string, true>>): Readonly<Record<string, true>> {
  let cached = ITEM_KEYS_CACHE.get(options);

  if (cached === undefined) {
    cached = Object.freeze({ ...options, input: true });
    ITEM_KEYS_CACHE.set(options, cached);
  }

  return cached;
}

/** An option that a call does not take. */
export interface UnknownOption {
  readonly code: "OPTION_KEY_UNKNOWN";
  readonly field: string;
  readonly message: string;
}

/** The first key of `options` that the call does not take, or `undefined`. A key whose value is `undefined` says
 * nothing, so it is no unknown option. Pure. */
export function unknownOption(options: object | undefined, known: Readonly<Record<string, true>>): UnknownOption | undefined {
  if (options === undefined || options === null) {
    return undefined;
  }

  // A `for...in` loop with the own-key test allocates nothing for a call whose keys are all known.
  for (const field in options) {
    // SAFETY: `field` is an own key of the non-null object `options`.
    if (Object.hasOwn(options, field) && !Object.hasOwn(known, field) && (options as Readonly<Record<string, unknown>>)[field] !== undefined) {
      return { code: "OPTION_KEY_UNKNOWN", field, message: `the call takes no option ${JSON.stringify(field)}` };
    }
  }

  return undefined;
}

/** The check of a call of a body or a builder, which has no refusal outcome: an unknown key is a defect of the program. */
export function requireKnownOptions(call: string, options: object | undefined, known: Readonly<Record<string, true>>): void {
  const unknown = unknownOption(options, known);

  if (unknown !== undefined) {
    throw new PerennialDefect(call, `${unknown.code}: ${unknown.message}`);
  }
}
