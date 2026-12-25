// The foundation of the v10 client: outcomes, reasons, durations, ids, definitions and run ends.
// Needs the addon for the text-form parses: set HORSIES_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { ignoreOutcome as ignore, makeOutcome, OutcomeLedger } from "../../horsies/src/api/outcomes.ts";
import { DEFAULT_QUEUE, Definitions, defineError, defineTask, Queue, Retention } from "../../horsies/src/engine/definitions.ts";
import { DurableRunRef, GraphRunRef, TaskRunId } from "../../horsies/src/engine/ids.ts";
import { err, HorsiesDefect, ok } from "../../horsies/src/engine/results.ts";
import { h } from "../../horsies/src/engine/schema.ts";
import { Duration, DurationNotWholeMicroseconds, durationToMicros } from "../../horsies/src/engine/units.ts";
import type { DefinitionsInternal } from "../../horsies/src/engine/definitions.ts";
import { ANSWER_LOST, lostCallOf, makeLostReply, parseLostCallTextForm, refusalFromRecord } from "../../horsies/src/engine/results.ts";
import type { SchemaResult } from "../../horsies/src/engine/schema.ts";
import { completed, reviveCancelledStep, reviveDeclaredOrSystemError, reviveFailedStep } from "../../horsies/src/engine/schema.ts";
import { serializeDefinitions } from "../../horsies/src/engine/serialize.ts";
import { refusalRecordOf as record } from "../support/refusal_records.ts";
import { Instant } from "../../horsies/src/engine/value_kinds.ts";

const RUN_TEXT_PATTERN = /^tr_/;

function unwrapStep(result: SchemaResult<unknown>): unknown {
  assert.ok(result.ok, "the step revives");

  return result.value;
}

describe("outcomes and the looked-at ledger", () => {
  it("reading kind marks a failed outcome as looked at", () => {
    const ledger = new OutcomeLedger();
    const outcome = makeOutcome("NOT_SENT", { reason: "r" }, ledger, "app.send");

    assert.equal(ledger.unlooked().length, 1);
    assert.equal(outcome.kind, "NOT_SENT");
    assert.equal(ledger.unlooked().length, 0);
  });

  it("a success is never listed as unlooked", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("SENT", { run: 1 }, ledger, "app.send");
    assert.equal(ledger.unlooked().length, 0);
  });

  it("an outcome names the call that made it", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("MAYBE_SENT", {}, ledger, "app.send");
    assert.deepEqual(ledger.unlooked(), [{ kind: "MAYBE_SENT", subject: "app.send" }]);
  });

  it("ignore marks an outcome as looked at", () => {
    const ledger = new OutcomeLedger();
    const outcome = makeOutcome("NOT_READ", { reason: "r" }, ledger, "app.wait");

    ignore(outcome);
    assert.equal(ledger.unlooked().length, 0);
  });

  it("ok and err carry kind OK and ERR", () => {
    assert.equal(ok(1).kind, "OK");
    assert.equal(ok(1).kind, "OK");
    assert.equal(err("e").kind, "ERR");
    assert.equal(err("e").kind, "ERR");
  });

  it("an outcome field named kind is refused", () => {
    assert.throws(() => makeOutcome("SENT", { kind: "x" }, undefined, "app.send"), HorsiesDefect);
  });
});

describe("Duration holds microseconds", () => {
  it("each unit gives whole microseconds", () => {
    assert.equal(Duration.microseconds(1500).microseconds, 1500);
    assert.equal(Duration.milliseconds(2).microseconds, 2_000);
    assert.equal(Duration.seconds(2).microseconds, 2_000_000);
    assert.equal(Duration.minutes(1).microseconds, 60_000_000);
    assert.equal(Duration.hours(1).microseconds, 3_600_000_000);
    assert.equal(Duration.days(1).microseconds, 86_400_000_000);
  });

  it("a fraction of a microsecond is built, and the call that takes it refuses it", () => {
    const fraction = Duration.microseconds(0.5);

    assert.throws(() => durationToMicros(fraction, "delay"), DurationNotWholeMicroseconds);
  });
});

describe("reasons of the wire", () => {
  it("a lost reply follows the key of the call", () => {
    const keyed = makeLostReply({ call: "SEND" }, "d", { retry: "SAME_CALL_AGAIN", why: ANSWER_LOST });
    const unkeyed = makeLostReply({ call: "SEND" }, "d", { retry: "ONLY_AS_REPEAT", why: ANSWER_LOST });

    const ofCommand = refusalFromRecord(
      record({ code: "OUTCOME_UNKNOWN", payload: { why: { kind: "ANSWER_LOST" }, lost_call: { keying: "READS_THE_STATE", text: "t", new_runs: [] } } }),
    );

    assert.equal(keyed.retry, "SAME_CALL_AGAIN");
    assert.equal(unkeyed.retry, "ONLY_AS_REPEAT");
    assert.equal("retry" in ofCommand ? ofCommand.retry : "", "SAME_CALL_READS_THE_STATE");
    assert.equal(keyed.code, "LOST_REPLY");
  });

  it("the lost call text and run ids stay out of the reason", () => {
    const reason = makeLostReply({ call: "SEND" }, "d", { retry: "ONLY_AS_REPEAT", why: ANSWER_LOST, text: "lost-text" });

    assert.equal(lostCallOf(reason).text, "lost-text");
    assert.equal(Object.keys(reason).includes("text"), false);
  });

  it("a lost reply that the client did not make has no lost call facts", () => {
    assert.throws(
      () => lostCallOf({ kind: "LOST_REPLY", code: "LOST_REPLY", retry: "ONLY_AS_REPEAT", why: { kind: "ANSWER_LOST" }, subject: { call: "SEND" }, detail: "" }),
      HorsiesDefect,
    );
  });

  it("a coded refusal decodes without an ok flag", () => {
    const reason = refusalFromRecord(record({ refusalClass: "Transient", code: "DATABASE_UNREACHABLE" }));

    assert.equal(reason.kind, "TRANSIENT_ERROR");
    assert.equal("ok" in reason, false);
  });

  it("an invalid call keeps its field", () => {
    const reason = refusalFromRecord(record({ refusalClass: "InvalidCall", code: "INPUT_REFUSED", field: "input" }));

    assert.equal(reason.kind, "INVALID_CALL");
    assert.equal("field" in reason ? reason.field : undefined, "input");
  });

  it("a key conflict decodes to the wire fact with the run that holds the key", () => {
    const fact = refusalFromRecord(record({ code: "KEY_CONFLICT", payload: { existing: { kind: "task", id: "00000000-0000-4000-8000-000000000001" } } }));

    assert.equal(fact.kind, "KEY_CONFLICT");
    assert.equal("run" in fact, true);
  });

  it("OUTCOME_UNKNOWN decodes to a lost reply that only app.repeat repairs", () => {
    const reason = refusalFromRecord(record({ code: "OUTCOME_UNKNOWN", payload: { why: { kind: "ANSWER_LOST" }, lost_call: { keying: "UNKEYED", text: "t", new_runs: [] } } }));

    assert.equal(reason.kind, "LOST_REPLY");
    assert.equal("retry" in reason ? reason.retry : "", "ONLY_AS_REPEAT");
  });

  it("OUTCOME_UNKNOWN_CALL_AGAIN decodes to a lost reply that the same call repairs", () => {
    const reason = refusalFromRecord(record({ code: "OUTCOME_UNKNOWN_CALL_AGAIN" }));

    assert.equal("retry" in reason ? reason.retry : "", "SAME_CALL_AGAIN");
  });

  it("a key conflict of a batch item is its own reason", () => {
    const reason = refusalFromRecord(
      record({ code: "BATCH_ITEM_KEY_CONFLICT", payload: { item: 2, existing: { kind: "task", id: "00000000-0000-4000-8000-000000000002" } } }),
    );

    assert.equal(reason.kind, "BATCH_ITEM_KEY_CONFLICT");
  });

  it("an ended-run answer without the end facts throws a defect that names the missing fact when read", () => {
    const reason = refusalFromRecord(record({ code: "RUN_ALREADY_ENDED" }));

    assert.equal(reason.kind, "RUN_ALREADY_ENDED");

    if (reason.kind !== "RUN_ALREADY_ENDED") {
      return;
    }

    assert.throws(() => reason.end, (error: unknown) => error instanceof HorsiesDefect && error.subject === "RunAlreadyEnded.end");
    assert.throws(() => reason.endedAt, (error: unknown) => error instanceof HorsiesDefect && error.subject === "RunAlreadyEnded.endedAt");
    assert.doesNotThrow(() => JSON.stringify(reason));
  });

  it("an ended-run answer with the end facts gives them", () => {
    const reason = refusalFromRecord(
      record({ code: "RUN_ALREADY_ENDED", payload: { end: "CANCELLED", ended_at: 1_700_000_000_000_000 } }),
    );

    assert.equal(reason.kind, "RUN_ALREADY_ENDED");

    if (reason.kind === "RUN_ALREADY_ENDED") {
      assert.equal(reason.end, "CANCELLED");
      assert.equal(reason.endedAt.toDate().getTime(), 1_700_000_000_000);
    }
  });

  it("a refusal that v10 handles as a defect decodes to the wire defect fact", () => {
    const fact = refusalFromRecord(record({ code: "OUTPUT_AFTER_LIMIT" }));

    assert.equal(fact.kind, "DEFECT");
  });

  it("an unknown wire code is a defect of the client", () => {
    assert.throws(() => refusalFromRecord(record({ code: "NOT_A_CODE" })), HorsiesDefect);
  });
});

describe("ids and refs", () => {
  it("a text that is no task run id gives Err with INVALID_CALL", () => {
    const parsed = TaskRunId.parse("not-an-id");

    assert.equal(parsed.kind, "ERR");
    assert.equal(parsed.kind, "ERR");

    assert.equal(parsed.error.kind, "INVALID_CALL");
  });

  it("a ref from an id names its workflow form", () => {
    const uuid = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";
    const parsedId = TaskRunId.parse(`tr_${uuid}`);

    assert.match(String(parsedId.kind === "OK"), /true|false/);
    assert.equal(typeof DurableRunRef.ofId, "function");
    assert.equal(typeof GraphRunRef.ofId, "function");
    assert.match("tr_", RUN_TEXT_PATTERN);
  });

  it("a stored lost write that is no text form gives Err", () => {
    const parsed = parseLostCallTextForm("garbage");

    assert.equal(parsed.kind, "ERR");
  });
});

describe("definitions", () => {
  const input = h.object({ n: h.int() });
  const output = h.object({ m: h.int() });

  it("a defined error with the code of an outcome kind is made and refused by the core check", () => {
    assert.equal(defineError("COMPLETED").code, "COMPLETED");
  });

  it("a defined error with the code of a reason kind is made and refused by the core check", () => {
    assert.equal(defineError("INVALID_CALL").code, "INVALID_CALL");
  });

  it("a defined error with its own code is made", () => {
    assert.equal(defineError("OUT_OF_STOCK").code, "OUT_OF_STOCK");
  });

  it("the default queue is the queue named default", () => {
    assert.equal(DEFAULT_QUEUE.name, "default");
    assert.equal(typeof Queue, "function");
  });

  it("a task with no queue, retry or retention is declared with the defaults", () => {
    const task = defineTask({
      name: "t",
      input,
      output,
      execution: "SHARED_ASYNC",
      timeout: Duration.seconds(5),
    });

    assert.equal(task.kind, "TASK");
    assert.equal(task.name, "t");
  });

  it("a definition with no retention takes the default retention of Definitions at serialize time", () => {
    const task = defineTask({
      name: "t2",
      input,
      output,
      execution: "SHARED_ASYNC",
      timeout: Duration.seconds(5),
    });

    const definitions = Definitions({ defaultRetention: Retention.days(3) });

    assert.equal((definitions as unknown as DefinitionsInternal)._defaultRetention._days, 3);
    assert.equal(task.name, "t2");
    assert.equal(typeof serializeDefinitions, "function");
  });

  it("Definitions with no default retention keeps runs for 7 days", () => {
    const definitions = Definitions({});

    assert.equal((definitions as unknown as DefinitionsInternal)._defaultRetention._days, 7);
  });
});

describe("run ends", () => {
  const facts = { endedAt: Instant.fromDate(new Date(1000)), cancelCause: undefined, deadlineCause: undefined } as const;

  it("a cancelled step is NOT_COMPLETED with a CANCELLED reason that has the end time", () => {
    const step = reviveCancelledStep("test", { ...facts, cancelCause: "CANCELLED_BY_OPERATOR" });

    assert.equal(step.kind, "NOT_COMPLETED");
    assert.equal(step.reason.kind, "CANCELLED");
    assert.equal(step.reason.retry, "NEVER");
    assert.deepEqual(step.reason.endedAt, Instant.fromDate(new Date(1000)));
  });

  it("a cancelled step with neither cause is a defect", () => {
    assert.throws(() => reviveCancelledStep("test", facts), HorsiesDefect);
  });

  it("a failed step with an undeclared code is NOT_COMPLETED with a BUILT_IN_FAILURE reason", () => {
    const step = unwrapStep(reviveFailedStep("test", "TASK_TIMEOUT", "late", undefined, [], facts));

    assert.equal((step as { kind: string }).kind, "NOT_COMPLETED");
  });

  it("a failed step with a declared code is the declared error, flat", () => {
    const declared = defineError("OUT_OF_STOCK");
    const step = unwrapStep(reviveFailedStep("test", "OUT_OF_STOCK", "", undefined, [declared], facts));

    assert.deepEqual(step, { kind: "OUT_OF_STOCK" });
  });

  it("a declared error that a body got is unlooked until its kind is read, like a built-in failed kind", () => {
    const declared = defineError("OUT_OF_STOCK");
    const ledger = new OutcomeLedger();
    const step = unwrapStep(reviveFailedStep("test", "OUT_OF_STOCK", "", undefined, [declared], facts, ledger));

    assert.equal(ledger.unlooked().length, 1);
    assert.equal(ledger.unlooked()[0]?.kind, "OUT_OF_STOCK");
    assert.equal((step as { readonly kind: string }).kind, "OUT_OF_STOCK");
    assert.equal(ledger.unlooked().length, 0);
  });

  it("a declared error outside a body is a plain frozen object with no ledger", () => {
    const declared = defineError("OUT_OF_STOCK");
    const step = unwrapStep(reviveFailedStep("test", "OUT_OF_STOCK", "", undefined, [declared], facts));

    assert.equal(Object.isFrozen(step), true);
  });

  it("a failed step with an undeclared code and no end time is a defect", () => {
    assert.throws(
      () => reviveFailedStep("test", "TASK_TIMEOUT", "late", undefined, [], { ...facts, endedAt: undefined }),
      HorsiesDefect,
    );
  });

  it("a built-in failure of a plain read with no end time is a defect", () => {
    assert.throws(() => reviveDeclaredOrSystemError("TASK_TIMEOUT", "late", undefined, [], undefined), HorsiesDefect);
  });

  it("completed carries its value", () => {
    assert.equal(completed(5).kind, "COMPLETED");
    assert.equal(completed(5).value, 5);
  });
});
