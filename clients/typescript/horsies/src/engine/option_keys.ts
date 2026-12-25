// The option keys that each call takes. A program with no type check can pass any object, so each call that answers
// `InvalidCall` refuses a key that it does not take, and names it. Each list is checked against its option type: a key
// that the type gets or loses is a type error here.

import type {
  CancelScope,
  CandidateOptions,
  ChangeToken,
  ChildAtParentEnd,
  ChildOptions,
  CommandOptions,
  Duration,
  FeedPosition,
  Instant,
  KeyedSendOptions,
  KeyedStartOptions,
  Once,
  OtherMembers,
  OutputPosition,
  PageOptions,
  QuarantineId,
  RunningSteps,
  SendOptions,
  SignalOptions,
  SignalOrStartOptions,
  StartOptions,
  StepItem,
  StepOptions,
  TraceLink,
} from "../api/types.ts";
import { HorsiesDefect } from "../defect.ts";

/** The keys that a call takes: exactly the keys of its option type `T`. A key with the type `never` is not taken. */
export type OptionKeys<T> = Readonly<Record<PossibleKey<T>, true>>;

/** The keys that a value of `T`, or of a member of a union `T`, can have: not a key of the type `never`. */
type PossibleKey<T> = T extends unknown
  ? { [K in keyof T]-?: [Exclude<T[K], undefined>] extends [never] ? never : K }[keyof T] & string
  : never;

export const SEND_KEYS: OptionKeys<SendOptions> = { deadline: true, delay: true, priority: true, retention: true, queue: true };
export const KEYED_SEND_KEYS: OptionKeys<KeyedSendOptions> = { ...SEND_KEYS, key: true };
export const START_KEYS: OptionKeys<StartOptions> = { deadline: true, delay: true, priority: true, retention: true };
export const KEYED_START_KEYS: OptionKeys<KeyedStartOptions> = { ...START_KEYS, key: true };
export const SIGNAL_KEYS: OptionKeys<SignalOptions> = { dedupKey: true, matchKey: true };
export const SIGNAL_OR_START_KEYS: OptionKeys<SignalOrStartOptions> = { ...KEYED_START_KEYS, ...SIGNAL_KEYS };
export const COMMAND_KEYS: OptionKeys<CommandOptions> = { reason: true };
export const PAGE_KEYS: OptionKeys<PageOptions> = { pageSize: true, after: true };

/** The keys of one batch item: those of the options of its call, and `input`. */
export function itemKeys(options: Readonly<Record<string, true>>): Readonly<Record<string, true>> {
  return { ...options, input: true };
}

/** An option that a call does not take. */
export interface UnknownOption {
  readonly code: "INPUT_REFUSED";
  readonly field: string;
  readonly message: string;
}

/** The first key of `options` that the call does not take, or `undefined`. A key whose value is `undefined` says
 * nothing, so it is no unknown option. Pure. */
export function unknownOption(options: object | undefined, known: Readonly<Record<string, true>>): UnknownOption | undefined {
  if (options === undefined || options === null) {
    return undefined;
  }

  const found = Object.entries(options).find(([key, value]) => value !== undefined && !Object.hasOwn(known, key));

  if (found === undefined) {
    return undefined;
  }

  const [field] = found;

  return { code: "INPUT_REFUSED", field, message: `the call takes no option ${JSON.stringify(field)}` };
}

export const CANCEL_TASK_KEYS: OptionKeys<CommandOptions & { readonly scope: CancelScope }> = { ...COMMAND_KEYS, scope: true };
export const CANCEL_WORKFLOW_KEYS: OptionKeys<CommandOptions & { readonly runningSteps: RunningSteps }> = { ...COMMAND_KEYS, runningSteps: true };
export const FAIL_KEYS = CANCEL_WORKFLOW_KEYS;
export const UNBLOCK_KEYS: OptionKeys<CommandOptions & { readonly quarantine: QuarantineId }> = { ...COMMAND_KEYS, quarantine: true };
export const REQUEST_END_KEYS: OptionKeys<CommandOptions & { readonly window: Duration }> = { ...COMMAND_KEYS, window: true };
export const MOVE_VERSION_KEYS: OptionKeys<CommandOptions & { readonly version: number }> = { ...COMMAND_KEYS, version: true };

export const WAIT_KEYS: OptionKeys<{ readonly maxWait: Duration }> = { maxWait: true };
export const WAIT_CHANGE_KEYS: OptionKeys<{ readonly maxWait: Duration; readonly after?: ChangeToken | undefined }> = { ...WAIT_KEYS, after: true };
export const WAIT_OUTPUT_KEYS: OptionKeys<{ readonly maxWait: Duration; readonly after?: OutputPosition | undefined }> = { ...WAIT_KEYS, after: true };
export const END_HOOKS_KEYS: OptionKeys<{ readonly step?: number | undefined; readonly node?: string | undefined }> = { step: true, node: true };
export const RERUN_KEYS: OptionKeys<CommandOptions> = COMMAND_KEYS;
export const RERUN_KEYED_KEYS: OptionKeys<CommandOptions & { readonly key: Once }> = { ...COMMAND_KEYS, key: true };

export const SCHEDULE_FIRE_KEYS: OptionKeys<CommandOptions & { readonly fireTime: Date | Instant }> = { ...COMMAND_KEYS, fireTime: true };
export const SCHEDULE_FIRES_KEYS: OptionKeys<PageOptions & { readonly from?: Date | Instant | undefined; readonly to?: Date | Instant | undefined }> = { ...PAGE_KEYS, from: true, to: true };
export const SET_MAX_OPEN_KEYS: OptionKeys<CommandOptions & { readonly maxOpen: number }> = { ...COMMAND_KEYS, maxOpen: true };
export const LIMIT_RUNS_KEYS: OptionKeys<PageOptions & { readonly role?: string | undefined; readonly key?: unknown }> = { ...PAGE_KEYS, role: true, key: true };
export const FEED_REGISTER_KEYS: OptionKeys<{ readonly start: FeedPosition; readonly maxLag: Duration }> = { start: true, maxLag: true };
export const FEED_READ_KEYS: OptionKeys<{ readonly after: FeedPosition; readonly maxWait: Duration }> = { after: true, maxWait: true };
export const REGISTERED_WORKFLOW_KEYS: OptionKeys<{ readonly version?: number | undefined }> = { version: true };
export const REPLAY_TEST_KEYS: OptionKeys<{ readonly maxRuns: number }> = { maxRuns: true };
export const WEB_UI_KEYS: OptionKeys<{ readonly allowCommands: boolean; readonly traceLink?: TraceLink; readonly styleSheetUrl?: string }> = { allowCommands: true, traceLink: true, styleSheetUrl: true };

/** The options of a call of a body that has no refusal outcome: an unknown key is a defect of the program. */
export function requireKnownOptions(call: string, options: object | undefined, known: Readonly<Record<string, true>>): void {
  const unknown = unknownOption(options, known);

  if (unknown !== undefined) {
    throw new HorsiesDefect(call, unknown.message);
  }
}

type AnyStepOptions = StepOptions<never, never, never>;
type Among = CandidateOptions<unknown>;

export const STEP_KEYS: OptionKeys<AnyStepOptions & Among> = { deadline: true, priority: true, endHooks: true, among: true };
export const STEP_ITEM_KEYS: OptionKeys<StepItem<never, never, never>> = { input: true, deadline: true, priority: true, endHooks: true };
export const AMONG_KEYS: OptionKeys<Among> = { among: true };
export const INLINE_STEP_KEYS: OptionKeys<Pick<AnyStepOptions, "endHooks"> & Among> = { endHooks: true, among: true };
export const CHILD_KEYS: OptionKeys<ChildOptions<never, never, never, never> & Among> = { ...STEP_KEYS };
export const START_CHILD_KEYS: OptionKeys<ChildOptions<never, never, never, never> & Among & { readonly whenParentEnds: ChildAtParentEnd }> = { ...CHILD_KEYS, whenParentEnds: true };
export const UNTIL_KEYS: OptionKeys<{ readonly until: Duration }> = { until: true };
export const WAIT_FIRST_KEYS: OptionKeys<{ readonly until: Duration; readonly others?: OtherMembers | undefined }> = { until: true, others: true };
export const WAIT_ALL_KEYS: OptionKeys<{ readonly until: Duration; readonly onSignal?: unknown }> = { until: true, onSignal: true };
export const NODE_TASK_KEYS = { waitsFor: true, deadline: true, queue: true, priority: true, publishAs: true, endHooks: true, among: true } as const;
export const NODE_CHILD_KEYS = { waitsFor: true, deadline: true, priority: true, endHooks: true, among: true } as const;
export const NODE_SIGNAL_KEYS = { waitsFor: true, until: true, matchKey: true } as const;
export const NODE_SLEEP_KEYS = { waitsFor: true } as const;

export const OPEN_TASK_RUNS_KEYS = { task: true, states: true, before: true } as const;
export const ENDED_TASK_RUNS_KEYS = { task: true, ends: true, before: true } as const;
export const OPEN_WORKFLOW_RUNS_KEYS = { workflow: true, states: true, before: true } as const;
export const ENDED_WORKFLOW_RUNS_KEYS = { children: true, workflow: true, ends: true, before: true } as const;
export const QUARANTINED_RUNS_KEYS = { workflow: true, reasons: true, before: true } as const;
