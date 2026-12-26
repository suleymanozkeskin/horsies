// Exact-count proof tests for Tier 3 (per call / per step / per attempt / per continuation / per timer): TS-C1..C10.
// Each test asserts the target post-fix count so that it FAILS on the unfixed program branch today,
// reporting the exact observed waste count.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { WireDecoder } from "../../horsies/src/_catalog/wire_common.ts";
import { createHorsiesApp, runTaskBodyAttempt, taskImplementationsOf } from "../../horsies/src/engine/app.ts";
import { returnedOutcomeAnswer } from "../../horsies/src/engine/body_end.ts";
import { getAddon } from "../../horsies/src/engine/bridge.ts";
import type { NativeCoreAttempt, NativeCoreWebHandler, NativeLoopOccupant, NativeTaskInvocation } from "../../horsies/src/engine/bridge.ts";
import { callRefusedHere } from "../../horsies/src/engine/call_arguments.ts";
import { createInTransaction } from "../../horsies/src/engine/caller_tx.ts";
import { withLeftWork } from "../../horsies/src/engine/left_work.ts";
import { loopMarksOn, runtimeCulpritMethod } from "../../horsies/src/engine/loop_marks.ts";
import type { CulpritMethod, LoopMarkNative, PromiseHookCallbacks } from "../../horsies/src/engine/loop_marks.ts";
import type { SeatTarget } from "../../horsies/src/engine/seat_marker.ts";
import { createSeatRunner } from "../../horsies/src/engine/seat_pool.ts";
import { createWebUi } from "../../horsies/src/engine/subsurfaces.ts";
import {
  Definitions,
  Duration,
  Queue,
  Retention,
  Retry,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import { scriptedContext, storedPlain } from "../support/fake_durable_core.ts";
import { TransferRecordingWorker, sampleUuid, scriptedClient, spyProperty, wireAnswerReply, withSpies } from "../support/efficiency_count_helpers.ts";

const QUEUE = Queue("call_q", { priority: 1 });

const PLAIN_TASK = defineTask({
  name: "plain_task",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  timeout: Duration.seconds(10),
  retention: Retention.days(7),
});

const RETRY_TASK = defineTask({
  name: "retry_task",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  timeout: Duration.seconds(10),
  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.seconds(1), on: ["TASK_TIMEOUT"] }),
  retention: Retention.days(7),
});

const PLAIN_IMPL = implement(PLAIN_TASK, (_attempt, n) => Promise.resolve(ok(n)));
const RETRY_IMPL = implement(RETRY_TASK, (_attempt, n) => Promise.resolve(ok(n)));
const DEFS = Definitions({ tasks: [PLAIN_IMPL, RETRY_IMPL] });
const DUMMY_TARGET: SeatTarget = { kind: "PROGRAM_SCRIPT", scriptPath: "/nonexistent/horsies/seat/program.ts" };

describe("Tier 3: per call / step / attempt / microtask / timer count tests", () => {
  test("TS-C1: runTaskBodyAttempt calls metadata() at most once and skips eager origin JSON.parse and ID N-API calls", async () => {
    const originJson = JSON.stringify({ kind: "SENT_BY_CALLER" });
    let metadataCalls = 0;

    const nativeAttempt: NativeCoreAttempt = {
      metadata: () => {
        metadataCalls += 1;

        return {
          kind: "value",
          value: {
            taskRunId: sampleUuid(1),
            taskName: "plain_task",
            attempt: 1,
            operationKey: "op_1",
            fencingToken: 1n,
            workerId: 7,
            originJson,
            rootOriginJson: originJson,
            retentionClassId: null,
          },
        };
      },
      stopRequest: () => ({ kind: "value", value: null }),
      waitStopRequest: () => new Promise<never>(() => undefined),
      endStopWait: () => ({ kind: "value", value: undefined }),
      runWire: () => Promise.reject(new Error("unexpected runWire")),
      enterEndPath: () => Promise.resolve({ kind: "value", value: "ENTERED" }),
      endPathStep: () => ({ kind: "value", value: undefined }),
    };

    const addon = getAddon();
    const origFormatWorker = addon.formatWorkerId.bind(addon);
    const origFormatTask = addon.formatTaskRunId.bind(addon);
    const origParse = JSON.parse;
    const origDefine = Object.defineProperty;

    let workerIdNapiCalls = 0;
    let taskIdNapiCalls = 0;
    let originParseCalls = 0;
    let definePropertyCalls = 0;

    await withSpies(
      [
        spyProperty(addon, "formatWorkerId", (id: number) => {
          workerIdNapiCalls += 1;

          return origFormatWorker(id);
        }),
        spyProperty(addon, "formatTaskRunId", (uuid: string) => {
          taskIdNapiCalls += 1;

          return origFormatTask(uuid);
        }),
        spyProperty(JSON, "parse", ((text: string, reviver?: (this: unknown, k: string, v: unknown) => unknown) => {
          if (text === originJson) {
            originParseCalls += 1;
          }

          return origParse(text, reviver);
        }) as typeof JSON.parse),
        spyProperty(Object, "defineProperty", ((target: object, key: PropertyKey, desc: PropertyDescriptor) => {
          definePropertyCalls += 1;

          return origDefine(target, key, desc);
        }) as typeof Object.defineProperty),
      ],
      async () => {
        const impl = taskImplementationsOf(DEFS).get("plain_task");

        assert.ok(impl !== undefined);

        const answer = await runTaskBodyAttempt({
          impl,
          definitions: DEFS,
          valueCodec: undefined,
          nativeAttempt,
          input: new TextEncoder().encode("42"),
          callBody: (fn) => fn(),
        });

        assert.equal(answer.kind, "OK");
      },
    );

    assert.ok(
      metadataCalls <= 1,
      `TS-C1: expected <= 1 nativeAttempt.metadata() call per attempt, observed ${metadataCalls}`,
    );
    assert.equal(
      originParseCalls,
      0,
      `TS-C1: expected 0 eager origin JSON.parse calls when body ignores attempt.origin, observed ${originParseCalls}`,
    );
    assert.equal(
      workerIdNapiCalls + taskIdNapiCalls,
      0,
      `TS-C1: expected 0 eager ID N-API calls when body ignores attempt.run/worker, observed ${workerIdNapiCalls + taskIdNapiCalls} (worker=${workerIdNapiCalls}, task=${taskIdNapiCalls})`,
    );
    assert.equal(
      definePropertyCalls,
      0,
      `TS-C1: expected 0 eager HorsiesApp Object.defineProperty calls when body ignores attempt.app, observed ${definePropertyCalls}`,
    );
  });

  test("TS-C2: ctx.runInlineStep caches storedStepOptions across repeated calls for the same task definition", async () => {
    const count = 10;

    const answers = Array.from({ length: count }, () => (slot: (text: string) => { readonly offset: number; readonly length: number }) => ({
      kind: "succeeded",
      output: slot(storedPlain(7)),
    }));

    const { ctx } = scriptedContext("c2_flow", ...answers);
    const addon = getAddon();
    const origStored = addon.storedStepOptions.bind(addon);
    let storedStepOptionsCalls = 0;

    await withSpies(
      [
        spyProperty(addon, "storedStepOptions", (retryJson: string, timeoutMicros: number) => {
          storedStepOptionsCalls += 1;

          return origStored(retryJson, timeoutMicros);
        }),
      ],
      async () => {
        for (let i = 0; i < count; i += 1) {
          const res = await ctx.runInlineStep(RETRY_TASK, i);

          assert.equal(res.kind, "COMPLETED");
        }
      },
    );

    assert.ok(
      storedStepOptionsCalls <= 1,
      `TS-C2: expected <= 1 N-API storedStepOptions call for ${count} inline steps of the same task, observed ${storedStepOptionsCalls}`,
    );
  });

  test("TS-C3: SHARED_THREAD seat pool uses waitStopRequest() instead of a 5 ms setInterval poll", async () => {
    const worker = new TransferRecordingWorker();

    const runner = createSeatRunner(() => DUMMY_TARGET, {
      startWorker: () => worker.asHandle(),
      endChild: () => undefined,
    });

    let setIntervalCalls = 0;
    let waitStopRequestCalls = 0;
    const origSetInterval = globalThis.setInterval;

    const inv = {
      taskName: "plain_task",
      input: new TextEncoder().encode("1"),
      attempt: {
        metadata: () => ({
          kind: "value",
          value: {
            taskRunId: sampleUuid(1),
            taskName: "plain_task",
            attempt: 1,
            operationKey: "k",
            fencingToken: 1n,
            workerId: 1,
          },
        }),
        stopRequest: () => ({ kind: "value", value: null }),
        waitStopRequest: () => {
          waitStopRequestCalls += 1;

          return new Promise<never>(() => undefined);
        },
        endStopWait: () => ({ kind: "value", value: undefined }),
        runWire: () => Promise.reject(new Error("unexpected runWire")),
        enterEndPath: () => Promise.resolve({ kind: "value", value: "ENTERED" }),
        endPathStep: () => ({ kind: "value", value: undefined }),
      },
      place: {
        occupant: { kind: "taskRun", taskRunId: sampleUuid(1) },
        runWorkToken: null,
      },
    } as unknown as NativeTaskInvocation;

    await withSpies(
      [
        spyProperty(globalThis, "setInterval", ((...args: unknown[]) => {
          setIntervalCalls += 1;

          return (origSetInterval as (...a: unknown[]) => ReturnType<typeof setInterval>)(...args);
        }) as typeof globalThis.setInterval),
      ],
      async () => {
        const runPromise = runner.run(inv);

        worker.say({ kind: "ready", seatIndex: 0 });
        await new Promise<void>((resolve) => setImmediate(resolve));

        const runPost = worker.posts.find((p) => p.message["kind"] === "run");

        assert.ok(runPost !== undefined);
        worker.say({ kind: "result", jobId: runPost.message["jobId"], answer: { kind: "OK", output: new Uint8Array([49]) } });
        await runPromise;
        await runner.close();
      },
    );

    assert.equal(
      setIntervalCalls,
      0,
      `TS-C3: expected 0 setInterval stop-polling timers per thread seat job, observed ${setIntervalCalls} (waitStopRequestCalls=${waitStopRequestCalls})`,
    );
    assert.equal(
      waitStopRequestCalls,
      1,
      `TS-C3: expected 1 event-driven waitStopRequest() call, observed ${waitStopRequestCalls}`,
    );
  });

  test("TS-C4 (TS half): loopMarksOn avoids 2 N-API crossings per consecutive Promise continuation of the same holder", () => {
    const run: NativeLoopOccupant = { kind: "taskRun", taskRunId: sampleUuid(1) };
    const marks: string[] = [];

    const native: LoopMarkNative = {
      loopHold(taskId) {
        marks.push(`hold:${taskId}`);

        return { kind: "value", value: undefined };
      },
      loopHoldWakeUp(workflowRunId) {
        marks.push(`holdWakeUp:${workflowRunId}`);

        return { kind: "value", value: undefined };
      },
      loopRelease() {
        marks.push("release");

        return { kind: "value", value: undefined };
      },
    };

    let captured: PromiseHookCallbacks | undefined;

    const method: CulpritMethod = {
      kind: "PROMISE_HOOKS",
      createHook(callbacks) {
        captured = callbacks;

        return () => undefined;
      },
    };

    const loop = loopMarksOn(native, method);
    const fakePromise = Promise.resolve();

    loop.heldCall(run, true, () => {
      assert.ok(captured !== undefined);
      captured.init(fakePromise);

      // Simulate 50 consecutive Promise continuations belonging to the same holder while already held.
      for (let i = 0; i < 50; i += 1) {
        captured.before(fakePromise);
        captured.after(fakePromise);
      }
    });

    assert.ok(
      marks.length <= 2,
      `TS-C4 (TS): expected <= 2 N-API loop mark calls when holder does not change across 50 continuations, observed ${marks.length}`,
    );
  });

  test("TS-C4 (Node live v8.promiseHooks): 50 real await hops avoid 100+ N-API loop mark calls", async (t) => {
    const method = runtimeCulpritMethod();

    if (method.kind !== "PROMISE_HOOKS") {
      t.skip("runtime has no v8.promiseHooks (Bun returns NONE)");

      return;
    }

    const run: NativeLoopOccupant = { kind: "taskRun", taskRunId: sampleUuid(2) };
    let markCalls = 0;

    const native: LoopMarkNative = {
      loopHold() {
        markCalls += 1;

        return { kind: "value", value: undefined };
      },
      loopHoldWakeUp() {
        markCalls += 1;

        return { kind: "value", value: undefined };
      },
      loopRelease() {
        markCalls += 1;

        return { kind: "value", value: undefined };
      },
    };

    let stopHook: (() => void) | undefined;

    const wrappedMethod: CulpritMethod = {
      kind: "PROMISE_HOOKS",
      createHook(callbacks) {
        stopHook = method.createHook(callbacks);

        return stopHook;
      },
    };

    const loop = loopMarksOn(native, wrappedMethod);

    try {
      await loop.heldCall(run, true, async () => {
        for (let i = 0; i < 200; i += 1) {
          await Promise.resolve();
        }
      });
    } finally {
      stopHook?.();
    }

    assert.ok(
      markCalls <= 10,
      `TS-C4 (Node live v8.promiseHooks): expected O(1) (<= 10) loop mark calls across 200 await hops, observed ${markCalls}`,
    );
  });

  test("TS-C5: withLeftWork avoids 4 Object.defineProperty calls per timer created inside a body", async () => {
    // Warm up one-time timer installation so the spy counts only per-timer defineProperty calls.
    await withLeftWork(9000n, () => Promise.resolve());

    let definePropertyCalls = 0;
    const origDefine = Object.defineProperty;

    await withSpies(
      [
        spyProperty(Object, "defineProperty", ((target: object, key: PropertyKey, desc: PropertyDescriptor) => {
          definePropertyCalls += 1;

          return origDefine(target, key, desc);
        }) as typeof Object.defineProperty),
      ],
      async () => {
        await withLeftWork(9001n, () => {
          for (let i = 0; i < 25; i += 1) {
            const handle = setTimeout(() => undefined, 60_000);

            clearTimeout(handle);
          }

          return Promise.resolve();
        });
      },
    );

    assert.equal(
      definePropertyCalls,
      0,
      `TS-C5: expected 0 Object.defineProperty calls for 25 timers inside withLeftWork, observed ${definePropertyCalls}`,
    );
  });

  test("TS-C6: app.inTransaction reuses one caller-statement callback/TSFN across all calls in the transaction", async () => {
    const callbacksSeen = new Set<unknown>();

    const sendReply = wireAnswerReply({
      kind: "horsies",
      outcome: {
        kind: "written",
        outcome: {
          kind: "sent",
          run: sampleUuid(1),
          due_at: 1_700_000_000_000_000,
          route_id: 0,
          limit: { kind: "unlimited" },
        },
        call: {
          text: "hc_test",
          app_database: "",
          storage: { kind: "same_database_inline" },
          verb: { kind: "task_send" },
          command_id: sampleUuid(2),
          runs: [],
          definition: { kind: "task", task_name: "plain_task" },
        },
        notice_routes: [],
      },
    });

    const client = scriptedClient(
      () => sendReply,
      (_meta, _values, statementCallback) => {
        callbacksSeen.add(statementCallback);

        return sendReply;
      },
    );

    const inTransaction = createInTransaction(client, DEFS, {});

    const fakeConn = {
      query: () => Promise.resolve({ rows: [], rowCount: 0 }),
    };

    const txResult = await inTransaction(fakeConn, async (tx) => {
      for (let i = 0; i < 10; i += 1) {
        const res = await tx.now.send(PLAIN_TASK, i);

        assert.equal(res.kind, "SENT_ON_COMMIT");
      }

      return "done";
    });

    assert.equal(txResult.kind, "COMMITTED");
    assert.equal(
      callbacksSeen.size,
      1,
      `TS-C6: expected 1 reused caller-statement callback (1 TSFN) across 10 tx.now.send calls, observed ${callbacksSeen.size} distinct callbacks`,
    );
  });

  test("TS-C7: app.send happy path avoids Object.entries and unconditional performance.now() when OTel is off", async () => {
    const sendReply = wireAnswerReply({
      item: {
        kind: "sent",
        run: sampleUuid(1),
        due_at: 1_700_000_000_000_000,
        route_id: 0,
        limit: { kind: "unlimited" },
      },
    });

    const app = createHorsiesApp(scriptedClient(() => sendReply), DEFS, {});
    let objectEntriesCalls = 0;
    let perfNowCalls = 0;

    const origEntries = Object.entries;
    const origPerfNow = performance.now.bind(performance);

    await withSpies(
      [
        spyProperty(Object, "entries", ((target: object) => {
          objectEntriesCalls += 1;

          return origEntries(target);
        }) as typeof Object.entries),
        spyProperty(performance, "now", () => {
          perfNowCalls += 1;

          return origPerfNow();
        }),
      ],
      async () => {
        for (let i = 0; i < 50; i += 1) {
          const res = await app.send(PLAIN_TASK, i, { priority: 5 });

          assert.equal(res.kind, "SENT");
        }
      },
    );

    assert.equal(
      objectEntriesCalls,
      0,
      `TS-C7: expected 0 Object.entries calls across 50 app.send calls, observed ${objectEntriesCalls}`,
    );
    assert.equal(
      perfNowCalls,
      0,
      `TS-C7: expected 0 performance.now() calls across 50 app.send calls with OTel off, observed ${perfNowCalls}`,
    );
  });

  test("TS-C8: WireDecoder.expectChoice avoids linear Array.prototype.find scans", async () => {
    const dec = new WireDecoder(new Uint8Array(0));
    const choices = ["NO_RUN_LIMIT", "HOLDS_PLACE", "WAITS_FOR_PLACE", "ARRIVES_WHEN_DUE", "PLACE_RELEASED"] as const;
    let findCalls = 0;
    const origFind = Array.prototype.find;

    await withSpies(
      [
        spyProperty(Array.prototype, "find", function (this: unknown[], pred: (v: unknown, i: number, a: unknown[]) => unknown, thisArg?: unknown) {
          findCalls += 1;

          return origFind.call(this, pred, thisArg);
        } as typeof Array.prototype.find),
      ],
      () => {
        for (let i = 0; i < 100; i += 1) {
          assert.equal(dec.expectChoice("PLACE_RELEASED", choices, "limit_place"), "PLACE_RELEASED");
        }
      },
    );

    assert.equal(
      findCalls,
      0,
      `TS-C8: expected 0 Array.prototype.find linear scans for 100 expectChoice calls, observed ${findCalls}`,
    );
  });

  test("TS-C9: webUi.handle avoids 3 N-API crossings and 2 header map scans per HTTP request", async () => {
    let pathCalls = 0;
    let accessCalls = 0;
    let handleCalls = 0;

    const fakeHandler: NativeCoreWebHandler = {
      maxRequestBodyBytes: () => ({ kind: "value", value: 1_048_576 }),
      pathBelowMount: (fullPath) => {
        pathCalls += 1;

        return { kind: "value", value: fullPath };
      },
      routeAccess: () => {
        accessCalls += 1;

        return { kind: "value", value: { kind: "PUBLIC" } };
      },
      handle: () => {
        handleCalls += 1;

        return Promise.resolve({
          kind: "value",
          value: { status: 200, headers: [], body: new Uint8Array(0) },
        });
      },
    };

    const addon = getAddon();
    const client = scriptedClient(() => wireAnswerReply({}));

    let headerScans = 0;

    const headers = new Map<string, string>([
      ["host", "example.com"],
      ["user-agent", "test"],
      ["accept", "application/json"],
      ["x-horsies-intent", "view"],
      ["content-type", "application/json"],
    ]);

    const origIter = headers[Symbol.iterator].bind(headers);

    headers[Symbol.iterator] = function (): ReturnType<typeof origIter> {
      headerScans += 1;

      return origIter();
    };

    await withSpies(
      [
        spyProperty(addon, "createWebHandler", () => ({ kind: "value", value: fakeHandler })),
      ],
      async () => {
        const ui = createWebUi(client, {
          allowCommands: false,
          page: {},
          definitions: DEFS,
        });

        const resp = await ui.handle({
          method: "GET",
          path: "/health",
          headers,
          body: new Uint8Array(0),
        });

        assert.equal(resp.status, 200);
      },
    );

    const totalNapiCalls = pathCalls + accessCalls + handleCalls;

    assert.ok(
      totalNapiCalls <= 1,
      `TS-C9: expected <= 1 N-API crossing per webUi.handle request, observed ${totalNapiCalls} (pathBelowMount=${pathCalls}, routeAccess=${accessCalls}, handle=${handleCalls})`,
    );
    assert.ok(
      headerScans <= 1,
      `TS-C9: expected <= 1 pass over request.headers per webUi.handle request, observed ${headerScans}`,
    );
  });

  test("TS-C10: body_end.ts and call_arguments.ts reuse shared UTF8_ENCODER instead of new TextEncoder()", async () => {
    const OrigTextEncoder = globalThis.TextEncoder;
    let constructs = 0;

    class CountingTextEncoder extends OrigTextEncoder {
      constructor() {
        super();
        constructs += 1;
      }
    }

    await withSpies(
      [spyProperty(globalThis, "TextEncoder", CountingTextEncoder as unknown as typeof globalThis.TextEncoder)],
      () => {
        for (let i = 0; i < 10; i += 1) {
          returnedOutcomeAnswer(
            { kind: "NOT_SENT", reason: { code: "CLIENT_CLOSED" } },
            { kind: "RETURNED_FAILED_OUTCOME", call: "app.send", outcomeKind: "NOT_SENT", reasonCode: "CLIENT_CLOSED" },
          );
          callRefusedHere("SEND");
        }
      },
    );

    assert.equal(
      constructs,
      0,
      `TS-C10: expected 0 new TextEncoder() allocations across 10 body_end + 10 call_arguments calls, observed ${constructs}`,
    );
  });
});
