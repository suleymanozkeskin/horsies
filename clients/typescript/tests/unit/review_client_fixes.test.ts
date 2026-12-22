// Findings of the oc-3 TypeScript client review (T1, T2, T3, T8, T10, T11, T12, T13-T18, T27, T28, T30-T33, T36)
// and the schedule pattern checks (T34): a missing fact is a defect, a closed kind is matched exhaustively, and the
// core names the check code of each refused schedule pattern.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { OutcomeLedger } from "../../horsies/src/api/outcomes.ts";
import {
  encodeDurableResultToNativeAnswer,
  encodeOnceOption,
  encodeRetentionOption,
  encodeTaskDeadlineOption,
} from "../../horsies/src/engine/app.ts";
import { createAttempt } from "../../horsies/src/engine/attempt.ts";
import type { NativeCoreAttempt, NativeCallerParam } from "../../horsies/src/engine/bridge.ts";
import {
  convertDriverResultToNative,
  convertNativeCallerParam,
} from "../../horsies/src/engine/caller_tx.ts";
import { parseChildMode } from "../../horsies/src/engine/child_host.ts";
import {
  encodeCtxLocationRetention,
  encodeCtxOnce,
  encodeCtxRetention,
  encodeStepDeadline,
  getTaskRefName,
  getWorkflowRefName,
  getWorkflowRefVersion,
  mapWfWireStateCode,
  mapWfWireStateToEndKind,
} from "../../horsies/src/engine/context.ts";
import {
  Deadline,
  Definitions,
  Duration,
  Once,
  Queue,
  Retention,
  Retry,
  defineDurableFunction,
  defineTask,
} from "../../horsies/src/index.ts";
import { encodeEndHooks } from "../../horsies/src/engine/graph.ts";
import {
  DurableRunRef,
  TaskRunRef,
  makeTaskRunIdFromUuid,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunRef,
} from "../../horsies/src/engine/ids.ts";
import { HorsiesDefect } from "../../horsies/src/engine/results.ts";
import { fromWireJsonValue, h } from "../../horsies/src/engine/schema.ts";
import { serializeWaitTarget } from "../../horsies/src/engine/serialize.ts";
import { decodeRepeatCommandApplied } from "../../horsies/src/engine/subsurfaces.ts";
import { problemsOfRefusedCheck } from "../../horsies/src/engine/native_problems.ts";
import {
  convertTaskRunNotice,
  convertTaskEndFacts,
  convertWorkflowEndFacts,
  convertWorkflowRunNotice,
  parseOriginJson,
} from "../../horsies/src/engine/wire_convert.ts";

const UUID = "01990000-0000-7000-8000-000000000001";

function defectOf(action: () => unknown): HorsiesDefect {
  try {
    action();
  } catch (error) {
    assert.ok(error instanceof HorsiesDefect, `expected a HorsiesDefect, got ${String(error)}`);

    return error;
  }

  return assert.fail("expected a HorsiesDefect");
}

async function rejectionDefect(action: () => Promise<unknown>): Promise<HorsiesDefect> {
  try {
    await action();
  } catch (error) {
    assert.ok(error instanceof HorsiesDefect, `expected a HorsiesDefect, got ${String(error)}`);

    return error;
  }

  return assert.fail("expected a HorsiesDefect");
}

describe("a missing fact of a reference, deadline, once key or retention is a defect", () => {
  it("a workflow or task ref from an id alone has no name or version: the encoders refuse it", () => {
    const durable = DurableRunRef.ofId(makeWorkflowRunIdFromUuid(UUID));
    const task = TaskRunRef.ofId(makeTaskRunIdFromUuid(UUID));

    assert.match(defectOf(() => getWorkflowRefName(durable)).message, /workflow name/);
    assert.match(defectOf(() => getWorkflowRefVersion(durable)).message, /workflow version/);
    assert.match(defectOf(() => getTaskRefName(task)).message, /task name/);
    assert.deepEqual(encodeCtxLocationRetention(undefined), { kind: "not_known" });
    assert.deepEqual(encodeCtxLocationRetention(Retention.forever()), { kind: "forever" });
    assert.deepEqual(encodeCtxLocationRetention(Retention.days(30)), { kind: "days", days: 30 });
  });

  it("a deadline with no instant or duration, or an unknown scope, is a defect in the context and the app", () => {
    assert.match(defectOf(() => encodeStepDeadline({ _kind: "AT", _scope: "BEFORE_FIRST_ATTEMPT" } as never)).message, /no valid instant/);
    assert.match(defectOf(() => encodeStepDeadline({ _kind: "AFTER", _duration: Duration.seconds(1), _scope: "MOON" } as never)).message, /scope/);
    assert.match(defectOf(() => encodeTaskDeadlineOption({ _kind: "AT", _scope: "BEFORE_FIRST_ATTEMPT" } as never)).message, /no valid instant/);
    assert.match(defectOf(() => encodeTaskDeadlineOption({ _kind: "AFTER", _duration: Duration.seconds(1), _scope: "MOON" } as never)).message, /scope/);
    assert.deepEqual(encodeStepDeadline(Deadline.everyAttempt({ startBy: Duration.seconds(5) })), {
      kind: "after_due",
      duration: 5_000_000,
      scope: "BEFORE_EVERY_ATTEMPT",
    });
  });

  it("a Once with no window is a defect in the context and the app, not forever and not keep 0", () => {
    assert.match(defectOf(() => encodeCtxOnce({ _key: "k", _windowKind: "PERIOD" } as never)).message, /names no window/);
    assert.match(defectOf(() => encodeOnceOption({ _key: "k", _windowKind: "PERIOD" } as never)).message, /names no window/);
    assert.match(defectOf(() => encodeCtxOnce({ _key: "k", _windowKind: "MOON" } as never)).message, /window kind/);
    assert.deepEqual(encodeCtxOnce(Once.forever("k")), { key: "k", keep: { kind: "forever" } });
  });

  it("a period retention with no days is a defect, and a send with no retention and no fallback names none", () => {
    assert.equal(encodeRetentionOption(undefined, undefined), null);
    assert.match(defectOf(() => encodeRetentionOption({ _kind: "PERIOD" } as never, undefined)).message, /no days/);
    assert.match(defectOf(() => encodeCtxRetention({ _kind: "PERIOD" } as never)).message, /no days/);
    assert.match(defectOf(() => encodeCtxRetention({ _kind: "MOON" } as never)).message, /kind/);
    assert.deepEqual(encodeRetentionOption(Retention.forever(), undefined), { kind: "forever" });
  });

  it("an end hook of a graph with a missing target is a defect, not an empty task or version 1", () => {
    assert.match(defectOf(() => encodeEndHooks([{ _kind: "TASK" }])).message, /names no task/);
    assert.match(defectOf(() => encodeEndHooks([{ _kind: "WORKFLOW" }])).message, /names no workflow version/);
    assert.match(defectOf(() => encodeEndHooks([{ _kind: "MOON" }])).message, /kind/);
  });
});

describe("an answer of the native bridge with a missing fact is a defect", () => {
  it("a failed check with no problem list is a defect, not VALUE_OUT_OF_BOUND", () => {
    assert.match(defectOf(() => problemsOfRefusedCheck(null, "app.check")).message, /gave no problem list/);
    assert.match(defectOf(() => problemsOfRefusedCheck([], "app.check")).message, /listed no problem/);
    assert.match(defectOf(() => problemsOfRefusedCheck(undefined, "TestRuntime")).message, /gave no problem list/);
  });

  it("a durable NewSegment with no carry or EndRunCancelled with no command id is a defect", () => {
    const schema = h.none();

    assert.match(
      defectOf(() => encodeDurableResultToNativeAnswer({ kind: "NEW_SEGMENT" }, schema, [], new OutcomeLedger())).message,
      /no carry bytes/,
    );
    assert.match(
      defectOf(() => encodeDurableResultToNativeAnswer({ kind: "END_RUN_CANCELLED" }, schema, [], new OutcomeLedger())).message,
      /no command id/,
    );
  });

  it("a re-encoded native caller parameter without its value slot is a defect, not SQL NULL", () => {
    for (const param of [
      { kind: "BOOL" },
      { kind: "INT8" },
      { kind: "TEXT" },
      { kind: "BYTEA" },
      { kind: "TIMESTAMPTZ" },
    ] as readonly NativeCallerParam[]) {
      assert.match(defectOf(() => convertNativeCallerParam(param)).message, /core fact missing/);
    }
  });

  it("a driver result without rows or a whole row count is a defect", () => {
    assert.match(defectOf(() => convertDriverResultToNative({}, "AT_MOST", [])).message, /no rows array/);
    assert.match(defectOf(() => convertDriverResultToNative({ rows: null }, "ONE", [])).message, /no rows array/);
    assert.match(defectOf(() => convertDriverResultToNative({}, "NO_ROWS", [])).message, /neither rowCount nor count/);
    assert.match(defectOf(() => convertDriverResultToNative({ rowCount: "many" }, "NO_ROWS", [])).message, /not a whole number/);
    assert.deepEqual(convertDriverResultToNative({ rows: [] }, "AT_MOST", []), { ok: true, rows: [] });
  });

  it("a row object without its named column is a defect, not the value of another column", () => {
    const columns = [{ name: "amount", valueType: "INT8" }];

    assert.match(
      defectOf(() => convertDriverResultToNative([{ wrong: 7 }], "AT_MOST", columns)).message,
      /has no column "amount"/,
    );
  });

  it("a non-integer number in an INT8 column is a defect, not a truncated integer", () => {
    const columns = [{ name: "amount", valueType: "INT8" }];

    assert.match(defectOf(() => convertDriverResultToNative([[1.9]], "AT_MOST", columns)).message, /non-integer/);
  });

  it("a repaired command answer without its answer member is a defect", () => {
    assert.match(
      defectOf(() => decodeRepeatCommandApplied({ call: "cancel_task_run" } as never)).message,
      /no answer member/,
    );
  });
});

describe("a closed core kind with an unknown value is a defect", () => {
  taskTools();
});

function taskTools(): void {
  // Definitions for the node outcome tests below.
  const queue = Queue("default", { priority: 1 });

  const task = defineTask({
    name: "review_task",
    input: h.none(),
    output: h.none(),
    errors: [] as const,
    execution: "SHARED_ASYNC",
    cancelGrace: Duration.seconds(5),
    queue,
    timeout: Duration.seconds(30),
    retry: Retry.none(),
    retention: Retention.days(7),
  });

  const workflow = defineDurableFunction({
    name: "review_workflow",
    version: 1,
    input: h.none(),
    output: h.none(),
    errors: [] as const,
    execution: "SHARED_ASYNC",
    queue,
    deadline: Duration.minutes(10),
    retention: Retention.days(7),
  });

  it("a node outcome with a bad date is a defect, not 1970-01-01", () => {
    assert.throws(
      () =>
        fromWireJsonValue(h.nodeOutcome(task), {
          kind: "DEADLINE_PASSED",
          deadline_cause: "DEADLINE_PASSED_BEFORE_ATTEMPT",
          ended_at: "not-a-date",
        }),
      { name: "HorsiesDefect", subject: "h.nodeOutcome" },
    );
  });

  it("a failed node outcome with no error code is a defect, not UNHANDLED_EXCEPTION", () => {
    assert.throws(() => fromWireJsonValue(h.nodeOutcome(task), { kind: "FAILED" }), {
      name: "HorsiesDefect",
      subject: "h.nodeOutcome",
    });
  });

  it("a failed node outcome with no message has no detail, not an empty detail", () => {
    const revived = fromWireJsonValue(h.nodeOutcome(task), {
      kind: "FAILED",
      error_code: "TASK_TIMEOUT",
      ended_at: "2026-06-15T10:04:00.000Z",
    });

    assert.ok(revived.ok);
    assert.equal(revived.value.kind, "NOT_COMPLETED");

    if (revived.value.kind === "NOT_COMPLETED") {
      assert.equal("detail" in revived.value.reason, false);
    }
  });

  it("an END_JOIN_NOT_MET outcome with no member list or total is a defect, not zero members", () => {
    assert.throws(
      () =>
        fromWireJsonValue(h.nodeOutcome(workflow), {
          kind: "END_JOIN_NOT_MET",
          ended_at: "2026-06-15T10:04:00.000Z",
        }),
      { name: "HorsiesDefect", subject: "h.nodeOutcome" },
    );
  });

  it("an unknown workflow state or ended state is a defect, not a cast or FAILED", () => {
    assert.match(defectOf(() => mapWfWireStateCode("MOON", "test")).message, /not in the catalog/);
    assert.match(defectOf(() => mapWfWireStateToEndKind("MOON", "test")).message, /not an end kind/);
    assert.equal(mapWfWireStateCode("EXPIRED", "test"), "ENDED");
    assert.equal(mapWfWireStateToEndKind("EXPIRED", "test"), "DEADLINE_PASSED");
  });

  it("a wait target of an unknown kind is a defect, not a workflow wait", () => {
    // The target of a program with no type check: `JSON.parse` gives it with no type.
    assert.match(defectOf(() => serializeWaitTarget(JSON.parse('{"kind": "MOON", "name": "x"}'))).message, /wait target kind/);
    assert.deepEqual(serializeWaitTarget({ kind: "GRAPH", name: "x" }), { kind: "WORKFLOW", name: "x" });
  });

  it("an origin JSON with an unknown run kind or source kind is a defect", () => {
    assert.match(
      defectOf(() =>
        parseOriginJson(`{"kind":"SENT_BY_RUN","run_id":"${UUID}","run_kind":"MOON","step":null}`),
      ).message,
      /run_kind/,
    );
    assert.match(
      defectOf(() =>
        parseOriginJson(`{"kind":"RERUN_OF","source_id":"${UUID}","source_kind":"MOON"}`),
      ).message,
      /source_kind/,
    );
  });

  it("a failure notice or run ref tag outside the closed union is a defect", () => {
    assert.match(
      defectOf(() =>
        convertTaskRunNotice({
          tag: "AttemptSuperseded",
          run: UUID,
          attempt: 1,
          endedHow: "BODY_ENDED",
          code: { tag: "MOON" },
        } as never),
      ).message,
      /failure notice has tag/,
    );
    assert.match(
      defectOf(() =>
        convertWorkflowRunNotice({
          tag: "Started",
          run: UUID,
          workflowName: "w",
          workflowVersion: 1,
          origin: {
            tag: "SentByRun",
            run: { tag: "MOON", id: UUID },
            step: { tag: "Absent" },
          },
        } as never),
      ).message,
      /run reference has tag/,
    );
  });

  it("an end cause tag that its end kind does not take is a defect", () => {
    assert.match(
      defectOf(() => convertTaskEndFacts("FAILED", { tag: "NoCause" } as never)).message,
      /does not take/,
    );
    assert.match(
      defectOf(() => convertTaskEndFacts("CANCELLED", { tag: "BuiltIn", code: "TASK_TIMEOUT" } as never)).message,
      /does not take/,
    );
    assert.match(
      defectOf(() => convertWorkflowEndFacts("DEADLINE_PASSED", { tag: "NoCause" } as never)).message,
      /does not take/,
    );
    assert.match(
      defectOf(() => convertTaskRunNotice({ tag: "Ended", run: UUID, end: "FAILED", cause: { tag: "NoCause" } } as never)).message,
      /does not take/,
    );
  });

  it("a workflow run ref with a definition of an unknown form is a defect", () => {
    const id = makeWorkflowRunIdFromUuid(UUID);

    assert.match(
      defectOf(() => makeWorkflowRunRef(id, { name: "w", version: 1, kind: "MOON" })).message,
      /kind/,
    );
  });

  it("an unknown native child mode is a defect, not a worker", () => {
    assert.match(defectOf(() => parseChildMode("MOON")).message, /native child mode/);
    assert.equal(parseChildMode("WORKER"), "WORKER");
  });
}

describe("the attempt metadata and stop request of an absent fact", () => {
  it("an attempt with no origin, root origin or retention class fails on the fact, not in its constructor", async () => {
    const native = {
      metadata: () => ({
        kind: "value",
        value: {
          taskRunId: UUID,
          taskName: "t",
          attempt: 1,
          operationKey: "k",
          fencingToken: 1n,
        },
      }),
      runWire: () => Promise.reject(new Error("the wire is not reached")),
    } as unknown as NativeCoreAttempt;

    const attempt = createAttempt(native, {
      ledger: new OutcomeLedger(),
      definitions: Definitions({}),
    });

    assert.match(defectOf(() => attempt.origin).message, /names no origin/);
    assert.match(defectOf(() => attempt.rootOrigin).message, /names no root origin/);
    assert.match((await rejectionDefect(() => attempt.output.write(new Uint8Array([1])))).message, /no retention class/);
  });

  it("a stop request with no cause or no time is a defect, not a made-up cancel", () => {
    const native = {
      metadata: () => ({
        kind: "value",
        value: {
          taskRunId: UUID,
          taskName: "t",
          attempt: 1,
          operationKey: "k",
          fencingToken: 1n,
          originJson: '{"kind":"SENT_BY_CALLER"}',
          rootOriginJson: '{"kind":"SENT_BY_CALLER"}',
        },
      }),
      stopRequest: () => ({ kind: "value", value: { requestedAtUs: 123n } }),
    } as unknown as NativeCoreAttempt;

    const attempt = createAttempt(native, {
      ledger: new OutcomeLedger(),
      definitions: Definitions({}),
    });

    assert.match(defectOf(() => attempt.stopRequest()).message, /names no cause or no time/);
  });
});
