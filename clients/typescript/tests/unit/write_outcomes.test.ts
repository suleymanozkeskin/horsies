// The failed outcomes of the write calls: facts, retry by key, and the ledger of a body (no database needed).

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { failedCommand, failedWrite, isMaybeWrittenKind, maybeWrittenRuns, notWrittenKindOf } from "../../perennial/src/api/write_outcomes.ts";
import type { FailedWriteSpec, MaybeWrittenKind, NotWrittenKind } from "../../perennial/src/api/write_outcomes.ts";
import { REPLY_LOST, makeLostReply } from "../../perennial/src/engine/results.ts";
import type { MaybeSent, TaskRunId } from "../../perennial/src/index.ts";
import type { SendOutcome } from "../../perennial/src/sets.ts";
import type { HeldSendAnswer } from "../../perennial/src/sets.ts";
import type { WireRefusal } from "../../perennial/src/engine/results.ts";
import { appOver } from "../support/wire_answer_calls.ts";

const SUBJECT = { call: "SEND" } as const;
const RUN = { kind: "TASK_RUN_ID", toText: () => "tr_x" } as unknown as TaskRunId;

function specOf(ledger: OutcomeLedger | undefined, keyed: boolean): FailedWriteSpec {
  return {
    kinds: { not: "NOT_SENT", maybe: "MAYBE_SENT" },
    keyed,
    subject: "app.send",
    ledger,
    maybeFields: (runs) => ({ run: runs[0] }),
    keyConflict: keyed ? (run) => ({ run }) : undefined,
  };
}

const RUN_LIMIT_FULL: WireRefusal = {
  kind: "RUN_LIMIT_FULL",
  code: "RUN_LIMIT_FULL",
  retry: "AFTER_TARGET_STATE_CHANGE",
  subject: SUBJECT,
  detail: "full",
  limit: "l",
  maxOpen: 1,
};

type TextOf<Outcome> = Extract<Outcome, { readonly kind: "MAYBE_SENT" }> extends { readonly toText: infer Text } ? Text : never;

// The types: the outcome of a send has the text, the answer of a held send has none, and `MaybeSent` takes both.
const TEXT_OF_A_SEND: TextOf<SendOutcome> = () => "t";
const TEXT_OF_A_HELD_SEND: TextOf<HeldSendAnswer> = undefined;
const anyMaybe = (maybe: Extract<SendOutcome | HeldSendAnswer, { readonly kind: "MAYBE_SENT" }>): MaybeSent => maybe;

describe("failed writes", () => {
  it("a refusal is the NOT_ outcome with its reason", () => {
    const outcome = failedWrite(RUN_LIMIT_FULL, specOf(undefined, false)) as { kind: string; reason: { kind: string } };

    assert.equal(outcome.kind, "NOT_SENT");
    assert.equal(outcome.reason.kind, "RUN_LIMIT_FULL");
  });

  it("a lost reply is the MAYBE_ outcome; its retry follows the key", () => {
    const lostUnkeyed = makeLostReply(SUBJECT, "lost", { retry: "ONLY_AS_REPEAT", why: REPLY_LOST, text: "t", runs: [RUN] });
    const lostKeyed = makeLostReply(SUBJECT, "lost", { retry: "SAME_CALL_AGAIN", why: REPLY_LOST, text: "t", runs: [RUN] });
    const plain = failedWrite(lostUnkeyed, specOf(undefined, false)) as { kind: string; reason: { retry: string } };
    const keyed = failedWrite(lostKeyed, specOf(undefined, true)) as { kind: string; reason: { retry: string } };

    assert.equal(plain.kind, "MAYBE_SENT");
    assert.equal(plain.reason.retry, "ONLY_AS_REPEAT");
    assert.equal(keyed.reason.retry, "SAME_CALL_AGAIN");
  });

  it("only a lost write that a later call can read back has a text", () => {
    const lost = makeLostReply(SUBJECT, "lost", { retry: "ONLY_AS_REPEAT", why: REPLY_LOST, text: "t", runs: [RUN] });
    const signalOrStart: FailedWriteSpec = { ...specOf(undefined, false), kinds: { not: "NOT_SIGNALED_OR_STARTED", maybe: "MAYBE_SIGNALED_OR_STARTED" } };
    const unknowable: WireRefusal = { kind: "OUTCOME_UNKNOWABLE", code: "OUTCOME_UNKNOWABLE", retry: "RECONCILE_BY_IDS", subject: SUBJECT, detail: "gone", runIds: [RUN] };
    const sent = failedWrite(lost, specOf(undefined, false)) as { readonly toText: () => string };

    assert.equal(sent.toText(), TEXT_OF_A_SEND());
    assert.equal(TEXT_OF_A_HELD_SEND, undefined);
    assert.equal(typeof anyMaybe, "function");
    assert.equal((failedWrite(lost, signalOrStart) as { readonly toText: () => string }).toText(), TEXT_OF_A_SEND());
    assert.equal("toText" in failedWrite(unknowable, specOf(undefined, false)), false);
  });

  it("a key conflict is KEY_CONFLICT with the run; a call with no key refuses it as a defect", () => {
    const conflict: WireRefusal = { kind: "KEY_CONFLICT", run: RUN, subject: SUBJECT, detail: "c" };
    const outcome = failedWrite(conflict, specOf(undefined, true)) as { kind: string; run: unknown };

    assert.equal(outcome.kind, "KEY_CONFLICT");
    assert.equal(outcome.run, RUN);
    assert.throws(() => failedWrite(conflict, specOf(undefined, false)), { name: "PerennialDefect" });
  });

  it("a failed outcome made in a body is in its ledger until the body reads its kind", () => {
    const ledger = new OutcomeLedger();
    const outcome = failedWrite(RUN_LIMIT_FULL, specOf(ledger, false)) as { kind: string };

    assert.equal(ledger.unlooked().length, 1);
    assert.equal(outcome.kind, "NOT_SENT");
    assert.equal(ledger.unlooked().length, 0);
  });

  it("a lost command is MAYBE_APPLIED with SAME_CALL_READS_THE_STATE; a refused one is NOT_APPLIED", () => {
    const lost = makeLostReply(SUBJECT, "lost", { retry: "SAME_CALL_READS_THE_STATE", why: REPLY_LOST, text: "t", runs: [] });
    const maybe = failedCommand(lost, "app.pause", undefined) as { kind: string; reason: { retry: string } };
    const not = failedCommand(RUN_LIMIT_FULL, "app.pause", undefined) as { kind: string };

    assert.equal(maybe.kind, "MAYBE_APPLIED");
    assert.equal(maybe.reason.retry, "SAME_CALL_READS_THE_STATE");
    assert.equal(not.kind, "NOT_APPLIED");
  });
});

describe("the kinds of a write that may have happened", () => {
  const KINDS: Readonly<Record<MaybeWrittenKind, readonly [not: NotWrittenKind, runs: object]>> = {
    MAYBE_SENT: ["NOT_SENT", { run: RUN }],
    MAYBE_BATCH_SENT: ["NOT_SENT", { runs: [RUN] }],
    MAYBE_STARTED: ["NOT_STARTED", { run: RUN }],
    MAYBE_BATCH_STARTED: ["NOT_STARTED", { runs: [RUN] }],
    MAYBE_SIGNALED: ["NOT_SIGNALED", {}],
    MAYBE_SIGNALED_OR_STARTED: ["NOT_SIGNALED_OR_STARTED", { run: RUN }],
    MAYBE_RERUN: ["NOT_RERUN", { run: RUN }],
    MAYBE_KEYED_SENT: ["NOT_SENT", { run: RUN }],
    MAYBE_KEYED_BATCH_SENT: ["NOT_SENT", { runs: [RUN] }],
    MAYBE_KEYED_STARTED: ["NOT_STARTED", { run: RUN }],
    MAYBE_KEYED_BATCH_STARTED: ["NOT_STARTED", { runs: [RUN] }],
    MAYBE_KEYED_SIGNALED: ["NOT_SIGNALED", {}],
    MAYBE_KEYED_RERUN: ["NOT_RERUN", { run: RUN }],
  };

  for (const [maybe, [not, runs]] of Object.entries(KINDS)) {
    it(`${maybe} is ${not} when nothing was written, and holds its runs`, () => {
      assert.ok(isMaybeWrittenKind(maybe));
      assert.equal(notWrittenKindOf(maybe), not);
      assert.deepEqual(maybeWrittenRuns(maybe, [RUN], (run) => run, "app.repeat"), runs);
    });
  }

  it("a write of one run that names no run is a defect", () => {
    assert.throws(() => maybeWrittenRuns("MAYBE_SENT", [], (run) => run, "app.repeat"), { name: "PerennialDefect" });
  });

  it("app.repeat refuses an outcome that is no lost write", async () => {
    const app = appOver({ answered: false, meta: new Uint8Array(), values: new Uint8Array() });
    // The call of a program with no type check: the type of `app.repeat` does not take a `MAYBE_APPLIED`.
    const applied = failedCommand(makeLostReply(SUBJECT, "lost", { retry: "SAME_CALL_READS_THE_STATE", why: REPLY_LOST, text: "t", runs: [] }), "app.pause", undefined);

    await assert.rejects(async () => Reflect.apply(app.repeat, app, [applied]), { name: "PerennialDefect", message: /MAYBE_APPLIED is not a lost write/ });
  });
});
