// Exact count tests of the work for each call, step, attempt, continuation and timer. Each test counts the calls, copies or allocations that one path
// makes, and asserts the exact number: a count is a test, a time is not.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { WireDecoder } from "../../perennial/src/_catalog/wire_common.ts";
import { createPerennialApp, runTaskBodyAttempt, taskImplementationsOf } from "../../perennial/src/engine/app.ts";
import { returnedOutcomeAnswer } from "../../perennial/src/engine/body_end.ts";
import { getAddon } from "../../perennial/src/engine/bridge.ts";
import type { NativeCoreAttempt, NativeTaskInvocation } from "../../perennial/src/engine/bridge.ts";
import { callRefusedHere } from "../../perennial/src/engine/call_arguments.ts";
import { createInTransaction } from "../../perennial/src/engine/caller_tx.ts";
import { withLeftWork } from "../../perennial/src/engine/left_work.ts";
import type { SeatTarget } from "../../perennial/src/engine/seat_marker.ts";
import { createSeatRunner } from "../../perennial/src/engine/seat_pool.ts";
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
} from "../../perennial/src/index.ts";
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
const DUMMY_TARGET: SeatTarget = { kind: "PROGRAM_SCRIPT", scriptPath: "/nonexistent/perennial/seat/program.ts" };

describe("Exact counts of the work for each call, step, attempt, continuation and timer", () => {
  test("runTaskBodyAttempt calls metadata() at most once and skips eager origin JSON.parse and ID N-API calls", async () => {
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
      `expected <= 1 nativeAttempt.metadata() call per attempt, observed ${metadataCalls}`,
    );
    assert.equal(
      originParseCalls,
      0,
      `expected 0 eager origin JSON.parse calls when body ignores attempt.origin, observed ${originParseCalls}`,
    );
    assert.equal(
      workerIdNapiCalls + taskIdNapiCalls,
      0,
      `expected 0 eager ID N-API calls when body ignores attempt.run/worker, observed ${workerIdNapiCalls + taskIdNapiCalls} (worker=${workerIdNapiCalls}, task=${taskIdNapiCalls})`,
    );
    // The attempt makes its own member `app`, which builds the app at the first read. An app has 7 such calls of its own.
    assert.equal(
      definePropertyCalls,
      1,
      `expected 1 Object.defineProperty call, for the member attempt.app, when the body ignores it, observed ${definePropertyCalls}`,
    );
  });

  test("ctx.runInlineStep caches storedStepOptions across repeated calls for the same task definition", async () => {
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
      `expected <= 1 N-API storedStepOptions call for ${count} inline steps of the same task, observed ${storedStepOptionsCalls}`,
    );
  });

  test("SHARED_THREAD seat pool uses waitStopRequest() instead of a 5 ms setInterval poll", async () => {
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
      `expected 0 setInterval stop-polling timers per thread seat job, observed ${setIntervalCalls} (waitStopRequestCalls=${waitStopRequestCalls})`,
    );
    assert.equal(
      waitStopRequestCalls,
      1,
      `expected 1 event-driven waitStopRequest() call, observed ${waitStopRequestCalls}`,
    );
  });

  test("withLeftWork avoids 4 Object.defineProperty calls per timer created inside a body", async () => {
    // Warm up one-time timer installation so the spy counts only per-timer defineProperty calls.
    await withLeftWork(9000n, () => Promise.resolve(), (callback) => callback());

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
        const startsTimers = (): Promise<void> => {
          for (let i = 0; i < 25; i += 1) {
            const handle = setTimeout(() => undefined, 60_000);

            clearTimeout(handle);
          }

          return Promise.resolve();
        };

        await withLeftWork(9001n, startsTimers, (callback) => callback());
      },
    );

    assert.equal(
      definePropertyCalls,
      0,
      `expected 0 Object.defineProperty calls for 25 timers inside withLeftWork, observed ${definePropertyCalls}`,
    );
  });

  test("app.inTransaction reuses one caller-statement callback/TSFN across all calls in the transaction", async () => {
    const callbacksSeen = new Set<unknown>();

    const sendReply = wireAnswerReply({
      kind: "engine",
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
      `expected 1 reused caller-statement callback (1 TSFN) across 10 tx.now.send calls, observed ${callbacksSeen.size} distinct callbacks`,
    );
  });

  test("app.send happy path avoids Object.entries and unconditional performance.now() when OTel is off", async () => {
    const sendReply = wireAnswerReply({
      item: {
        kind: "sent",
        run: sampleUuid(1),
        due_at: 1_700_000_000_000_000,
        route_id: 0,
        limit: { kind: "unlimited" },
      },
    });

    const app = createPerennialApp(scriptedClient(() => sendReply), DEFS, {});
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
      `expected 0 Object.entries calls across 50 app.send calls, observed ${objectEntriesCalls}`,
    );
    assert.equal(
      perfNowCalls,
      0,
      `expected 0 performance.now() calls across 50 app.send calls with OTel off, observed ${perfNowCalls}`,
    );
  });

  test("WireDecoder.expectChoice avoids linear Array.prototype.find scans", async () => {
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
      `expected 0 Array.prototype.find linear scans for 100 expectChoice calls, observed ${findCalls}`,
    );
  });

  test("body_end.ts and call_arguments.ts reuse shared UTF8_ENCODER instead of new TextEncoder()", async () => {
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
      `expected 0 new TextEncoder() allocations across 10 body_end + 10 call_arguments calls, observed ${constructs}`,
    );
  });
});
