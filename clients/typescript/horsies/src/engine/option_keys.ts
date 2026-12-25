// The option keys that each call takes. A program with no type check can pass any object, so each call that answers
// `InvalidCall` refuses a key that it does not take, and names it. Each list is checked against its option type: a key
// that the type gets or loses is a type error here.

import type {
  CancelScope,
  ChangeToken,
  CommandOptions,
  Duration,
  KeyedSendOptions,
  KeyedStartOptions,
  Once,
  OutputPosition,
  PageOptions,
  QuarantineId,
  RunningSteps,
  SendOptions,
  SignalOptions,
  SignalOrStartOptions,
  StartOptions,
} from "../api/types.ts";

/** Every key of `T`, or of each member of a union `T`. */
type KeyOfAny<T> = T extends unknown ? keyof T & string : never;

/** The keys that a call takes: exactly the keys of its option type `T`. A key with the type `never` is not taken. */
export type OptionKeys<T> = Readonly<Record<Exclude<KeyOfAny<T>, NeverKey<T>>, true>>;

/** The keys of `T` that no value can have (`readonly key?: never`). */
type NeverKey<T> = { [K in keyof T]-?: [Exclude<T[K], undefined>] extends [never] ? K : never }[keyof T] & string;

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
