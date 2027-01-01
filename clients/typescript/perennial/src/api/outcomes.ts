// The run-time form of an outcome of API v10: one object with a `kind`, the mark of its type, and the
// "looked at" tracking of a body.
//
// An outcome made for a call inside a body (an attempt, a durable context, a transaction of a database step) is
// registered in the `OutcomeLedger` of that body. Reading `kind` is "looking at" the outcome. When the body ends, the
// ledger lists the failed outcomes that nobody looked at; the run ends failed with `UNHANDLED_FAILED_OUTCOME`, or with
// `UNHANDLED_MAYBE_OUTCOME` when one of them is a Maybe outcome.
// An outcome made outside a body (an HTTP handler) has no ledger; the ESLint rule `perennial/no-dropped-result` is the
// check for that code.

import { PerennialDefect } from "../defect.ts";
import type { Err, Ok, Reason } from "./types.ts";

/** The outcome kinds that are failures of a call (fact `err`, `ended`, `not_read`, `not` or `maybe` of the model). A
 * failed outcome that a body never looked at ends the body as failed. */
export const FAILED_OUTCOME_KINDS: ReadonlySet<string> = new Set([
  "ERR",
  "NOT_SENT",
  "MAYBE_SENT",
  "MAYBE_KEYED_SENT",
  "MAYBE_BATCH_SENT",
  "MAYBE_KEYED_BATCH_SENT",
  "NOT_STARTED",
  "MAYBE_STARTED",
  "MAYBE_KEYED_STARTED",
  "MAYBE_BATCH_STARTED",
  "MAYBE_KEYED_BATCH_STARTED",
  "NOT_SIGNALED",
  "MAYBE_SIGNALED",
  "MAYBE_KEYED_SIGNALED",
  "NOT_SIGNALED_OR_STARTED",
  "MAYBE_SIGNALED_OR_STARTED",
  "NOT_RERUN",
  "MAYBE_RERUN",
  "MAYBE_KEYED_RERUN",
  "NOT_APPLIED",
  "MAYBE_APPLIED",
  "SCHEDULE_NOT_CREATED",
  "MAYBE_SCHEDULE_CREATED",
  "NOT_FIRED",
  "MAYBE_FIRED",
  "READER_NOT_REGISTERED",
  "MAYBE_READER_REGISTERED",
  "READER_NOT_REMOVED",
  "MAYBE_READER_REMOVED",
  "MAYBE_ACKNOWLEDGED",
  "NOT_COMPLETED",
  "NOT_READ",
  "NOT_TESTED",
  "NOT_CHECKED",
  "OUTBOX_NOT_INSTALLED",
  "NOT_COMMITTED",
  "MAYBE_COMMITTED",
]);

/** The kinds of `FAILED_OUTCOME_KINDS` that are Maybe outcomes: the write may have happened (fact `maybe` of the
 * model). The model names each of them `MAYBE_...`, and no certain failure has that prefix. A Maybe that a body
 * never looked at ends the body with `UNHANDLED_MAYBE_OUTCOME`, never with `UNHANDLED_FAILED_OUTCOME`. */
export const MAYBE_OUTCOME_KINDS: ReadonlySet<string> = new Set([...FAILED_OUTCOME_KINDS].filter((kind) => kind.startsWith("MAYBE_")));

/** An outcome that a body made and has not looked at yet. */
export interface UnlookedOutcome {
  readonly kind: string;
  readonly subject: string;
}

/**
 * The failed outcomes that the calls of one body made, with their "looked at" mark. One ledger per attempt or
 * per segment of a durable body. It holds no outcome that is not failed.
 */
export class OutcomeLedger {
  readonly #open = new Map<object, { readonly kind: string; readonly subject: string }>();
  /** The call of each failed outcome that this ledger registered, looked at or not. */
  readonly #calls = new WeakMap<object, string>();

  /** Registers `outcome` when its kind is a failure. A success is not registered. */
  register(outcome: object, kind: string, subject: string): void {
    if (FAILED_OUTCOME_KINDS.has(kind)) {
      this.#open.set(outcome, { kind, subject });
      this.#calls.set(outcome, subject);
    }
  }

  /** Registers `outcome`, a declared error of a call: every declared error is a failure of the body that gets it,
   * whatever its code. */
  registerDeclaredError(outcome: object, kind: string, subject: string): void {
    this.#open.set(outcome, { kind, subject });
    this.#calls.set(outcome, subject);
  }

  /** The call that made `outcome`, when this ledger registered it as a failed outcome; else `undefined`. */
  callOf(outcome: object): string | undefined {
    return this.#calls.get(outcome);
  }

  /** Marks `outcome` as looked at. */
  looked(outcome: object): void {
    this.#open.delete(outcome);
  }

  /** The failed outcomes that nobody looked at, in the order that their calls were made. */
  unlooked(): readonly UnlookedOutcome[] {
    return [...this.#open.values()];
  }
}

/** The ledger of the body of a call, or `undefined` for a call outside a body. */
export type LedgerSlot = OutcomeLedger | undefined;

const madeOutcomeKinds = new WeakMap<object, string>();

/** The kind of an outcome that `makeOutcome` made, read without marking the outcome as looked at. An outcome that no
 * ledger tracks has its kind as a plain data property: its text is the kind. `undefined` for an object with no such
 * property. Library code that only describes an outcome (a metric label) reads the kind here, because reading
 * `kind` of the outcome itself is what a body does to look at it. */
export function kindOfMadeOutcome(outcome: object): string | undefined {
  const tracked = madeOutcomeKinds.get(outcome);

  if (tracked !== undefined) {
    return tracked;
  }

  // Fast-path non-tracked outcomes carry `kind` as a plain own data property. Every `ERR` outcome is registered in
  // `madeOutcomeKinds`, so a plain user object `{ kind: "ERR" }` is never mistaken for `Err`.
  // The descriptor reads a data property without running a getter of the object.
  const member = Object.getOwnPropertyDescriptor(outcome, "kind");

  if (member === undefined || !("value" in member)) {
    return undefined;
  }

  // `makeOutcome` writes the kind as a text.
  const kind = String(member.value);

  return kind === "ERR" ? undefined : kind;
}

/**
 * Makes an outcome: an object whose `kind` is a getter when `ledger` tracks a failed outcome, or a plain data property
 * otherwise. Reading `kind` on a tracked failure marks it as looked at in `ledger`. `fields` are the data of the
 * outcome (never `kind`). `subject` names the call, for the failure text of an unlooked outcome. Pure apart from the
 * registration.
 */
export function makeOutcome<K extends string, F extends object>(
  kind: K,
  fields: F,
  ledger: LedgerSlot,
  subject: string,
): { readonly kind: K } & F {
  if (Object.hasOwn(fields, "kind")) {
    throw new PerennialDefect("makeOutcome", "an outcome field is named kind");
  }

  if (ledger === undefined || !FAILED_OUTCOME_KINDS.has(kind)) {
    const plain: object = { kind, ...fields };

    if (kind === "ERR") {
      madeOutcomeKinds.set(plain, kind);
    }

    // SAFETY: the object holds `kind` and `fields` matching the return type.
    return plain as { readonly kind: K } & F;
  }

  const outcome: object = { ...fields };

  Object.defineProperty(outcome, "kind", {
    enumerable: true,
    configurable: false,
    get(): K {
      ledger.looked(outcome);

      return kind;
    },
  });
  madeOutcomeKinds.set(outcome, kind);
  ledger.register(outcome, kind, subject);

  // SAFETY: the object holds `fields` and the `kind` accessor that the return type names.
  return outcome as { readonly kind: K } & F;
}

/**
 * A declared error that a call of a body got: an object whose `kind` is the code of the error and a getter, like any
 * failed outcome. Reading `kind` marks it as looked at in `ledger`; one that nobody looked at when the body ends
 * ends the run as an unlooked failed outcome. Outside a body (`ledger` is `undefined`) it is a frozen plain object.
 */
export interface DeclaredErrorInfo {
  readonly code: string;
  readonly subject: string;
}

const declaredErrorInfos = new WeakMap<object, DeclaredErrorInfo>();

/** The declared error facts of `value` when `makeDeclaredError` made it; `undefined` for any other value. */
export function declaredErrorOf(value: object): DeclaredErrorInfo | undefined {
  return declaredErrorInfos.get(value);
}

export function makeDeclaredError(
  code: string,
  data: Readonly<Record<string, unknown>>,
  ledger: LedgerSlot,
  subject: string,
): { readonly kind: string } {
  if (ledger === undefined) {
    const plain: object = Object.freeze({ ...data, kind: code });
    declaredErrorInfos.set(plain, { code, subject });

    // SAFETY: the object holds `data` and the `kind` member that the return type names.
    return plain as { readonly kind: string };
  }

  const error: object = { ...data };

  Object.defineProperty(error, "kind", {
    enumerable: true,
    configurable: false,
    get(): string {
      ledger.looked(error);

      return code;
    },
  });
  ledger.registerDeclaredError(error, code, subject);
  declaredErrorInfos.set(error, { code, subject });

  // SAFETY: the object holds `data` and the `kind` accessor that the return type names.
  return Object.freeze(error) as { readonly kind: string };
}

/** `Ok`: the call worked. */
export function makeOk<T>(value: T): Ok<T> {
  // SAFETY: `kind` is "OK" by construction; the mark is a type-only optional key.
  return makeOutcome("OK", { value }, undefined, "ok") as Ok<T>;
}

/** `Err`: the call failed with `error`. Registered in `ledger` when the call ran in a body. */
export function makeErr<E>(error: E, ledger: LedgerSlot, subject: string): Err<E> {
  // SAFETY: `kind` is "ERR" by construction.
  return makeOutcome("ERR", { error }, ledger, subject) as Err<E>;
}

/** The reason of a failed engine call: the engine refusal without its `ok` flag. */
export function reasonOf<R extends Reason>(refusal: { readonly ok: false } & object): R {
  // SAFETY: an engine refusal is an object with the field `ok: false`; the rest is the reason, so the destructuring reads a record.
  const { ok: _ok, ...reason } = refusal as { readonly ok: false } & Record<string, unknown>;

  // SAFETY: an engine refusal has the fields of a reason; only `ok` is removed.
  return reason as unknown as R;
}

/** Marks that the code looked at `outcome` and drops it. The `FIRST` answer of `ctx.waitFirst` drops the answer of its member
 * with it. A value with no `kind` is dropped as it is. */
export function ignoreOutcome(outcome: { readonly kind: string }): void {
  // Reading `kind` runs the getter that marks the outcome.
  if (outcome.kind === "FIRST" || outcome.kind === "FIRST_OF_LIST") {
    // SAFETY: a `FIRST` answer holds the answer of its member in `answer`, and an answer is an outcome with a `kind`.
    void (outcome as { readonly kind: string; readonly answer?: { readonly kind: string } }).answer?.kind;
  }
}

/** The outcome of a step or a child as a body returns it: a declared error in an `Err`, and any other outcome as it is.
 * It reads no `kind` of an outcome of a call, so it marks nothing as looked at. */
export function passedUpOutcome(outcome: { readonly kind: string }): object {
  if (declaredErrorOf(outcome) !== undefined) {
    return makeErr(outcome, undefined, "passedUp");
  }

  // An outcome that no call made (a literal of a test) has no ledger: a read of its `kind` marks nothing.
  const kind = kindOfMadeOutcome(outcome) ?? outcome.kind;

  return kind === "COMPLETED" || kind === "NOT_COMPLETED" ? outcome : makeErr(outcome, undefined, "passedUp");
}
