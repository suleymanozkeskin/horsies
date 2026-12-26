// The outcomes of the write calls of `app` (send, start, batches, signal, signal-or-start, rerun, commands) and of
// `app.repeat` / `app.heldAnswer`.
//
// A write has three facts: it happened (`SENT`), it did not happen (`NOT_SENT`), it may have happened
// (`MAYBE_SENT`). The engine gives a reply (an answer) or a wire refusal; this module turns them into the outcome
// of the verb. A lost reply keeps the facts that `app.repeat` needs: the run ids and the text form of the lost call.

import { HorsiesDefect, isWireReason, lostCallOf, lostCallText, makeLostReply } from "../engine/results.ts";
import type { WireRefusal } from "../engine/results.ts";
import { makeOutcome } from "./outcomes.ts";
import type { LedgerSlot } from "./outcomes.ts";
import type { LostReply, OutcomeUnknowable, Reason, TaskRunId, WorkflowRunId } from "./types.ts";

/** The outcome kind of a write that did not happen. */
export type NotWrittenKind = "NOT_SENT" | "NOT_STARTED" | "NOT_SIGNALED" | "NOT_SIGNALED_OR_STARTED" | "NOT_RERUN";

/** The outcome kind of a write that may have happened. */
export type MaybeWrittenKind =
  | "MAYBE_SENT"
  | "MAYBE_BATCH_SENT"
  | "MAYBE_STARTED"
  | "MAYBE_BATCH_STARTED"
  | "MAYBE_SIGNALED"
  | "MAYBE_SIGNALED_OR_STARTED"
  | "MAYBE_RERUN"
  | "MAYBE_KEYED_SENT"
  | "MAYBE_KEYED_BATCH_SENT"
  | "MAYBE_KEYED_STARTED"
  | "MAYBE_KEYED_BATCH_STARTED"
  | "MAYBE_KEYED_SIGNALED"
  | "MAYBE_KEYED_RERUN";

/** The outcome kinds of one write verb: what a failed write is called. */
export interface WriteVerbKinds {
  readonly not: NotWrittenKind;
  readonly maybe: MaybeWrittenKind;
}

/** The `NOT_...` kind of each `MAYBE_...` kind: a batch has the one of its single write. */
const NOT_WRITTEN_KIND: Readonly<Record<MaybeWrittenKind, NotWrittenKind>> = Object.freeze({
  MAYBE_SENT: "NOT_SENT",
  MAYBE_BATCH_SENT: "NOT_SENT",
  MAYBE_STARTED: "NOT_STARTED",
  MAYBE_BATCH_STARTED: "NOT_STARTED",
  MAYBE_SIGNALED: "NOT_SIGNALED",
  MAYBE_SIGNALED_OR_STARTED: "NOT_SIGNALED_OR_STARTED",
  MAYBE_RERUN: "NOT_RERUN",
  MAYBE_KEYED_SENT: "NOT_SENT",
  MAYBE_KEYED_BATCH_SENT: "NOT_SENT",
  MAYBE_KEYED_STARTED: "NOT_STARTED",
  MAYBE_KEYED_BATCH_STARTED: "NOT_STARTED",
  MAYBE_KEYED_SIGNALED: "NOT_SIGNALED",
  MAYBE_KEYED_RERUN: "NOT_RERUN",
});

/** The `NOT_...` kind of the verb whose `MAYBE_...` kind is `maybe`. Pure. */
export function notWrittenKindOf(maybe: MaybeWrittenKind): NotWrittenKind {
  return NOT_WRITTEN_KIND[maybe];
}

/** Whether `kind` is the kind of a write that may have happened. Pure. */
export function isMaybeWrittenKind(kind: string): kind is MaybeWrittenKind {
  return Object.hasOwn(NOT_WRITTEN_KIND, kind);
}

/** The key that a call of the outcome kind `maybe` had. Only a call with one key of one run answers `KEY_CONFLICT`; a
 * batch names the item instead. Pure. */
export function keyOfMaybe(maybe: MaybeWrittenKind): "NO_KEY" | "KEY_OF_ONE_RUN" | "KEY_OF_EACH_ITEM" | "DEDUP_KEY" {
  switch (maybe) {
    case "MAYBE_SENT":
    case "MAYBE_BATCH_SENT":
    case "MAYBE_STARTED":
    case "MAYBE_BATCH_STARTED":
    case "MAYBE_SIGNALED":
    case "MAYBE_RERUN":
      return "NO_KEY";
    case "MAYBE_KEYED_SENT":
    case "MAYBE_KEYED_STARTED":
    case "MAYBE_KEYED_RERUN":
      return "KEY_OF_ONE_RUN";
    case "MAYBE_KEYED_BATCH_SENT":
    case "MAYBE_KEYED_BATCH_STARTED":
      return "KEY_OF_EACH_ITEM";
    case "MAYBE_KEYED_SIGNALED":
    case "MAYBE_SIGNALED_OR_STARTED":
      return "DEDUP_KEY";
  }
}

/** The runs of a `MAYBE_...` outcome in the member of its kind: `runs` of a batch, `run` of a write of one run, and none
 * for a signal, which makes no run. Defect: a write of one run that names no run. */
export function maybeWrittenRuns(
  maybe: MaybeWrittenKind,
  runs: readonly (TaskRunId | WorkflowRunId)[],
  refOf: (run: TaskRunId | WorkflowRunId) => unknown,
  subject: string,
): object {
  switch (maybe) {
    case "MAYBE_BATCH_SENT":
    case "MAYBE_BATCH_STARTED":
    case "MAYBE_KEYED_BATCH_SENT":
    case "MAYBE_KEYED_BATCH_STARTED":
      return { runs: runs.map(refOf) };
    case "MAYBE_SIGNALED":
    case "MAYBE_KEYED_SIGNALED":
      return {};
    case "MAYBE_SENT":
    case "MAYBE_STARTED":
    case "MAYBE_SIGNALED_OR_STARTED":
    case "MAYBE_RERUN":
    case "MAYBE_KEYED_SENT":
    case "MAYBE_KEYED_STARTED":
    case "MAYBE_KEYED_RERUN":
      return { run: refOf(onlyRun(runs, subject)) };
  }
}

/** What `app.repeat` does with the lost call of an outcome: the verb, and the decode of the repaired answer. */
export interface RepeatPlan {
  /** Turns the answer of the repeat (the first call, or the same request applied now) into the outcome of the verb. */
  readonly decode: (repaired: unknown) => object;
  /** Turns a failed repeat into the failed outcome of the verb. `lostText`: the text form of the lost call. */
  readonly failed: (wire: WireRefusal, lostText: string) => object;
}

const PLANS: WeakMap<object, RepeatPlan> = new WeakMap();

/** The repeat plan of a `MAYBE_...` outcome that this client made, or `undefined` for one that it parsed from text. */
export function repeatPlanOf(maybe: object): RepeatPlan | undefined {
  return PLANS.get(maybe);
}

/** How a failed write becomes an outcome. */
export interface FailedWriteSpec {
  readonly kinds: WriteVerbKinds;
  /** The call has a key (a key, a dedup key, a command): a lost reply is repaired by the same call again. */
  readonly keyed: boolean;
  /** The call name for the failure text and the ledger (for example `"app.send"`). */
  readonly subject: string;
  readonly ledger: LedgerSlot;
  /** The data of the `MAYBE_...` outcome besides `reason` and `toText`: its run or runs. */
  readonly maybeFields: (runs: readonly (TaskRunId | WorkflowRunId)[]) => object;
  /** `KEY_CONFLICT` of the verb, built from the run that the key names; absent: the verb has no key conflict. */
  readonly keyConflict?: ((run: TaskRunId | WorkflowRunId) => object) | undefined;
  /** The plan that `app.repeat` follows for the outcome. */
  readonly plan?: RepeatPlan | undefined;
  /** The text form of the lost call, when the failure comes from `app.repeat` (a second loss keeps the first text). */
  readonly lostText?: string | undefined;
}

function isLostReply(wire: WireRefusal): wire is LostReply {
  return wire.kind === "LOST_REPLY";
}

function isUnknowable(wire: WireRefusal): wire is OutcomeUnknowable {
  return wire.kind === "OUTCOME_UNKNOWABLE";
}

/** `wire` as a reason of a `NOT_...` outcome. A wire fact that is not a reason of a write is a defect. */
function notWrittenReason(wire: WireRefusal, subject: string): Reason {
  if (isWireReason(wire)) {
    return wire;
  }

  switch (wire.kind) {
    case "KEY_CONFLICT":
    case "SCHEDULE_NAME_TAKEN":
      throw new HorsiesDefect(subject, `the core answered ${wire.kind} to a call that has no such outcome: ${wire.detail}`);
    case "DEFECT":
      throw new HorsiesDefect(subject, `${wire.wireCode}: ${wire.detail}`);
  }
}

/** The `toText` of the lost write `maybe`, or no member for the one kind whose text no call reads. */
function textMemberOf(maybe: MaybeWrittenKind, reason: LostReply): { readonly toText?: () => string } {
  switch (maybe) {
    case "MAYBE_SENT":
    case "MAYBE_BATCH_SENT":
    case "MAYBE_STARTED":
    case "MAYBE_BATCH_STARTED":
    case "MAYBE_SIGNALED":
    case "MAYBE_RERUN":
    case "MAYBE_KEYED_SENT":
    case "MAYBE_KEYED_BATCH_SENT":
    case "MAYBE_KEYED_STARTED":
    case "MAYBE_KEYED_BATCH_STARTED":
    case "MAYBE_KEYED_SIGNALED":
    case "MAYBE_KEYED_RERUN":
      return { toText: () => lostCallText(reason) };
    case "MAYBE_SIGNALED_OR_STARTED":
      return {};
  }
}

/**
 * The failed outcome of a write: `KEY_CONFLICT` of a keyed verb, `MAYBE_...` for a lost reply, else `NOT_...` with
 * the reason. Registers the outcome in the ledger of the body (when the call ran in a body) and keeps its repeat plan.
 */
export function failedWrite(wire: WireRefusal, spec: FailedWriteSpec): object {
  if (wire.kind === "KEY_CONFLICT") {
    if (spec.keyConflict === undefined) {
      throw new HorsiesDefect(spec.subject, `the core answered KEY_CONFLICT to a call with no key: ${wire.detail}`);
    }

    return makeOutcome("KEY_CONFLICT", spec.keyConflict(wire.run), spec.ledger, spec.subject);
  }

  if (isLostReply(wire)) {
    const facts = lostCallOf(wire);
    const text = spec.lostText ?? facts.text;
    const expected = spec.keyed ? "SAME_CALL_AGAIN" : "ONLY_AS_REPEAT";

    if (wire.retry !== expected) {
      throw new HorsiesDefect(
        spec.subject,
        `expected a lost reply with retry ${expected}, got ${wire.retry}`,
      );
    }

    const reason: LostReply = makeLostReply(wire.subject, wire.detail, { retry: expected, why: wire.why, text, runs: facts.runs });

    const outcome = makeOutcome(
      spec.kinds.maybe,
      { ...spec.maybeFields(facts.runs), reason, ...textMemberOf(spec.kinds.maybe, reason) },
      spec.ledger,
      spec.subject,
    );

    if (spec.plan !== undefined) {
      PLANS.set(outcome, spec.plan);
    }

    return outcome;
  }

  if (isUnknowable(wire)) {
    // No `toText`: no call takes the text of a write whose record is gone.
    return makeOutcome(spec.kinds.maybe, { ...spec.maybeFields(wire.runIds), reason: wire }, spec.ledger, spec.subject);
  }

  return makeOutcome(spec.kinds.not, { reason: notWrittenReason(wire, spec.subject) }, spec.ledger, spec.subject);
}

/** The first run id of a lost write, or a defect when the core named none (a send always names its run). */
export function onlyRun(runs: readonly (TaskRunId | WorkflowRunId)[], subject: string): TaskRunId | WorkflowRunId {
  const first = runs[0];

  if (first === undefined) {
    throw new HorsiesDefect(subject, "a lost write names no run id");
  }

  return first;
}

/** `Applied`, `AlreadyInTargetState` of a command, or the failed outcome of the command. */
export function failedCommand(wire: WireRefusal, subject: string, ledger: LedgerSlot): object {
  if (isLostReply(wire)) {
    if (wire.retry !== "SAME_CALL_READS_THE_STATE") {
      throw new HorsiesDefect(
        subject,
        `expected a lost reply with retry SAME_CALL_READS_THE_STATE for MAYBE_APPLIED, got ${wire.retry}`,
      );
    }

    return makeOutcome("MAYBE_APPLIED", { reason: wire }, ledger, subject);
  }

  if (isUnknowable(wire)) {
    return makeOutcome("MAYBE_APPLIED", { reason: wire }, ledger, subject);
  }

  return makeOutcome("NOT_APPLIED", { reason: notWrittenReason(wire, subject) }, ledger, subject);
}

/** A `FailedWriteSpec` whose repeat plan decodes with `decode` and keeps its own spec for a second loss. */
export function specWithPlan(
  spec: Omit<FailedWriteSpec, "plan" | "lostText">,
  decode: (repaired: unknown) => object,
): FailedWriteSpec {
  const full: FailedWriteSpec = {
    ...spec,
    plan: {
      decode,
      failed: (wire: WireRefusal, lostText: string): object =>
        failedWrite(wire, { ...full, lostText }),
    },
  };

  return full;
}
