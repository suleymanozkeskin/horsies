// Exact-count proof tests for Tier 2 (per item of a batch / per event / per page row): TS-B1..B7.
// Each test asserts the target post-fix count so that it FAILS on the unfixed program branch today,
// reporting the exact observed waste count.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { createHorsiesApp } from "../../horsies/src/engine/app.ts";
import { getAddon } from "../../horsies/src/engine/bridge.ts";
import { makeFeedPosition } from "../../horsies/src/engine/ids.ts";
import { publicRecord } from "../../horsies/src/engine/logging.ts";
import { SEND_KEYS } from "../../horsies/src/engine/option_keys.ts";
import { firstItemRefusal } from "../../horsies/src/engine/send_option_checks.ts";
import { decodeFeedEventRaw } from "../../horsies/src/engine/subsurfaces.ts";
import { isInstant } from "../../horsies/src/engine/value_kinds.ts";
import {
  Definitions,
  Duration,
  Queue,
  Retention,
  defineTask,
  h,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import { scriptedContext } from "../support/fake_durable_core.ts";
import { sampleUuid, scriptedClient, spyProperty, wireAnswerReply, withSpies } from "../support/efficiency_count_helpers.ts";

const QUEUE = Queue("batch_q", { priority: 1 });

const BATCH_TASK = defineTask({
  name: "batch_task",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  queue: QUEUE,
  timeout: Duration.seconds(10),
  retention: Retention.days(7),
});

const DEFS = Definitions({
  tasks: [implement(BATCH_TASK, (_attempt, n) => Promise.resolve(ok(n)))],
});

const VALID_FEED_POSITION = "fp_AQUAAAAAAAAAAQEACRwklnQ";

const SCHEDULE_FIRE_NOTICE = [
  "FeedNotice",
  ["ScheduleFireRefused", "sched_a", "2023-11-14T22:13:20Z", "STORED_INPUT_UNREADABLE", "2023-11-14T22:13:20Z", 1],
] as const;

describe("Tier 2: per batch item / per event / per row count tests", () => {
  test("TS-B1 (batch IDs): sendBatch of 100 items avoids 100 eager N-API formatTaskRunId calls and per-ID closures", async () => {
    const count = 100;

    const reply = wireAnswerReply({
      items: Array.from({ length: count }, (_, i) => ({
        kind: "sent",
        run: sampleUuid(i + 1),
        due_at: 1_700_000_000_000_000,
        route_id: 0,
        limit: { kind: "unlimited" },
      })),
    });

    const app = createHorsiesApp(scriptedClient(() => reply), DEFS, {});
    const items = Array.from({ length: count }, (_, i) => ({ input: i }));
    const addon = getAddon();
    const origFormat = addon.formatTaskRunId.bind(addon);
    let formatTaskRunIdCalls = 0;

    let outcome: unknown;

    await withSpies(
      [
        spyProperty(addon, "formatTaskRunId", (uuid: string) => {
          formatTaskRunIdCalls += 1;

          return origFormat(uuid);
        }),
      ],
      async () => {
        outcome = await app.sendBatch(BATCH_TASK, items);
      },
    );

    const batch = outcome as { readonly kind: string; readonly answers: ReadonlyArray<{ readonly run: { readonly id: { readonly toText: () => string } } }> };

    assert.equal(batch.kind, "BATCH_SENT");
    assert.equal(batch.answers.length, count);

    const sharedToTextMethod = batch.answers[0]?.run.id.toText === batch.answers[1]?.run.id.toText;

    assert.equal(
      formatTaskRunIdCalls,
      0,
      `TS-B1 (sendBatch): expected 0 eager N-API formatTaskRunId calls for ${count} items, observed ${formatTaskRunIdCalls}`,
    );
    assert.equal(
      sharedToTextMethod,
      true,
      "TS-B1 (sendBatch): expected TaskRunId.toText to be a shared prototype method (0 per-ID closures), observed distinct closure per ID",
    );
  });

  test("TS-B1 (feed positions): feed.acknowledgeAndRead of 100 events avoids 101 N-API parseFeedPosition calls", async () => {
    const count = 100;

    const reply = wireAnswerReply({
      kind: "window",
      events: Array.from({ length: count }, () => ({
        position: VALID_FEED_POSITION,
        at: 1_700_000_439_304_274,
        notice: SCHEDULE_FIRE_NOTICE,
      })),
      last_position: VALID_FEED_POSITION,
    });

    const app = createHorsiesApp(scriptedClient(() => reply), DEFS, {});
    const addon = getAddon();
    const origParsePos = addon.parseFeedPosition.bind(addon);
    let parseFeedPositionCalls = 0;

    await withSpies(
      [
        spyProperty(addon, "parseFeedPosition", (text: string) => {
          parseFeedPositionCalls += 1;

          return origParsePos(text);
        }),
      ],
      async () => {
        const res = await app.feed.acknowledgeAndRead("reader_a", {
          acknowledgeTo: makeFeedPosition(VALID_FEED_POSITION),
          maxWait: Duration.seconds(1),
        });

        assert.equal(res.kind, "FEED_WINDOW");
      },
    );

    assert.equal(
      parseFeedPositionCalls,
      0,
      `TS-B1 (feed): expected 0 N-API parseFeedPosition calls for ${count} trusted core events, observed ${parseFeedPositionCalls}`,
    );
  });

  test("TS-B1 (incident IDs from #3061): decoding 50 incident events avoids 50 eager N-API formatChildProcessIncidentId calls", async () => {
    const incidentNotice = [
      "FeedNotice",
      [
        "ChildProcessIncident",
        1,
        "2023-11-14T22:13:20Z",
        "SHARED_ASYNC",
        "OS_SIGNAL",
        1,
        ["Present", 9],
        0,
        ["Groups", []],
      ],
    ] as const;

    const addon = getAddon();
    const origIncident = addon.formatChildProcessIncidentId.bind(addon);
    const origWorker = addon.formatWorkerId.bind(addon);
    let incidentIdCalls = 0;
    let workerIdCalls = 0;

    await withSpies(
      [
        spyProperty(addon, "formatChildProcessIncidentId", (id: bigint) => {
          incidentIdCalls += 1;

          return origIncident(id);
        }),
        spyProperty(addon, "formatWorkerId", (id: number) => {
          workerIdCalls += 1;

          return origWorker(id);
        }),
      ],
      () => {
        for (let i = 0; i < 50; i += 1) {
          const event = decodeFeedEventRaw(incidentNotice as unknown as never);

          assert.equal(event.kind, "CHILD_PROCESS_INCIDENT_EVENT");
        }
      },
    );

    assert.equal(
      incidentIdCalls + workerIdCalls,
      0,
      `TS-B1 (incident events): expected 0 eager N-API ID calls for 50 incident events, observed ${incidentIdCalls + workerIdCalls} (incidentId=${incidentIdCalls}, workerId=${workerIdCalls})`,
    );
  });

  test("TS-B2: makeOutcome outside a body avoids Object.defineProperty and WeakMap.set on every batch item", async () => {
    const count = 100;

    const reply = wireAnswerReply({
      items: Array.from({ length: count }, (_, i) => ({
        kind: "sent",
        run: sampleUuid(i + 1),
        due_at: 1_700_000_000_000_000,
        route_id: 0,
        limit: { kind: "unlimited" },
      })),
    });

    const app = createHorsiesApp(scriptedClient(() => reply), DEFS, {});
    const items = Array.from({ length: count }, (_, i) => ({ input: i }));

    let definePropertyKindCalls = 0;
    let weakMapSetCalls = 0;

    const origDefine = Object.defineProperty;
    const origWeakSet = WeakMap.prototype.set;

    await withSpies(
      [
        spyProperty(Object, "defineProperty", ((target: object, key: PropertyKey, desc: PropertyDescriptor) => {
          if (key === "kind") {
            definePropertyKindCalls += 1;
          }

          return origDefine(target, key, desc);
        }) as typeof Object.defineProperty),
        spyProperty(WeakMap.prototype, "set", function (this: WeakMap<object, unknown>, key: object, val: unknown) {
          weakMapSetCalls += 1;

          return origWeakSet.call(this, key, val);
        }),
      ],
      async () => {
        const res = await app.sendBatch(BATCH_TASK, items);

        assert.equal(res.kind, "BATCH_SENT");
      },
    );

    assert.equal(
      definePropertyKindCalls,
      0,
      `TS-B2: expected 0 Object.defineProperty(outcome, "kind", ...) calls outside a body for ${count} batch items, observed ${definePropertyKindCalls}`,
    );
    assert.equal(
      weakMapSetCalls,
      0,
      `TS-B2: expected 0 WeakMap.set calls outside a body for ${count} batch items, observed ${weakMapSetCalls}`,
    );
  });

  test("TS-B3: firstItemRefusal validates 100 batch items with 0 Object.entries allocations", async () => {
    const items = Array.from({ length: 100 }, (_, i) => ({ input: i, priority: 5 }));
    let objectEntriesCalls = 0;
    const origEntries = Object.entries;

    await withSpies(
      [
        spyProperty(Object, "entries", ((target: object) => {
          objectEntriesCalls += 1;

          return origEntries(target);
        }) as typeof Object.entries),
      ],
      () => {
        for (const item of items) {
          assert.equal(firstItemRefusal(item, SEND_KEYS), undefined);
        }
      },
    );

    assert.equal(
      objectEntriesCalls,
      0,
      `TS-B3: expected 0 Object.entries calls validating 100 batch items, observed ${objectEntriesCalls}`,
    );
  });

  test("TS-B4: writeTaskBatch does not call items.map or allocate a Set when OTel metrics are off", async () => {
    const count = 100;

    const reply = wireAnswerReply({
      items: Array.from({ length: count }, (_, i) => ({
        kind: "sent",
        run: sampleUuid(i + 1),
        due_at: 1_700_000_000_000_000,
        route_id: 0,
        limit: { kind: "unlimited" },
      })),
    });

    const app = createHorsiesApp(scriptedClient(() => reply), DEFS, {});
    const items = Array.from({ length: count }, (_, i) => ({ input: i }));
    let itemsMapCalls = 0;
    const origMap = Array.prototype.map;

    await withSpies(
      [
        spyProperty(Array.prototype, "map", function (this: unknown[], fn: (v: unknown, i: number, a: unknown[]) => unknown, thisArg?: unknown) {
          if (this === items) {
            itemsMapCalls += 1;
          }

          return origMap.call(this, fn, thisArg);
        } as typeof Array.prototype.map),
      ],
      async () => {
        const res = await app.sendBatch(BATCH_TASK, items);

        assert.equal(res.kind, "BATCH_SENT");
      },
    );

    assert.equal(
      itemsMapCalls,
      0,
      `TS-B4: expected 0 items.map calls for disabled OTel metrics in sendBatch(${count}), observed ${itemsMapCalls}`,
    );
  });

  test("TS-B5: ctx.startSteps does not copy encoded array via .slice() for a single-chunk batch", async () => {
    const count = 20;

    const { ctx } = scriptedContext("b5_flow", () =>
      Array.from({ length: count }, (_, i) => ({
        step_seq: i + 1,
        kind: "QUEUED_TASK",
        child_workflow_run_id: null,
      })),
    );

    const items = Array.from({ length: count }, (_, i) => ({ input: i }));
    let batchSliceCalls = 0;
    const origSlice = Array.prototype.slice;

    await withSpies(
      [
        spyProperty(Array.prototype, "slice", function (this: unknown[], start?: number, end?: number) {
          if (this.length === count && start === 0 && end !== undefined && end >= count) {
            batchSliceCalls += 1;
          }

          return origSlice.call(this, start, end);
        }),
      ],
      async () => {
        const handles = await ctx.startSteps(BATCH_TASK, items);

        assert.equal(handles.length, count);
      },
    );

    assert.equal(
      batchSliceCalls,
      0,
      `TS-B5: expected 0 encoded.slice(0, ${count}) array copies in single-chunk ctx.startSteps, observed ${batchSliceCalls}`,
    );
  });

  test("TS-B6: decodeFeedEventRaw avoids linear Array.prototype.find and Object.freeze on discarded intermediate notices", async () => {
    const count = 100;
    let arrayFindCalls = 0;
    let objectFreezeCalls = 0;

    const origFind = Array.prototype.find;
    const origFreeze = Object.freeze;

    await withSpies(
      [
        spyProperty(Array.prototype, "find", function (this: unknown[], pred: (v: unknown, i: number, a: unknown[]) => unknown, thisArg?: unknown) {
          arrayFindCalls += 1;

          return origFind.call(this, pred, thisArg);
        } as typeof Array.prototype.find),
        spyProperty(Object, "freeze", ((target: unknown) => {
          if (!isInstant(target)) {
            objectFreezeCalls += 1;
          }

          return origFreeze(target);
        }) as typeof Object.freeze),
      ],
      () => {
        for (let i = 0; i < count; i += 1) {
          const event = decodeFeedEventRaw(SCHEDULE_FIRE_NOTICE as unknown as never);

          assert.equal(event.kind, "SCHEDULE_FIRE_REFUSED_EVENT");
        }
      },
    );

    assert.equal(
      arrayFindCalls,
      0,
      `TS-B6: expected 0 Array.prototype.find calls decoding ${count} feed events, observed ${arrayFindCalls}`,
    );
    assert.equal(
      objectFreezeCalls,
      0,
      `TS-B6: expected 0 Object.freeze calls on discarded intermediate notices for ${count} events, observed ${objectFreezeCalls}`,
    );
  });

  test("TS-B7 (JS half): publicRecord avoids allocating a new fields array via .map when record has empty fields", async () => {
    const emptyFields: readonly { readonly name: string; readonly value: { readonly kind: "flag"; readonly value: boolean } }[] = [];
    let mapCalls = 0;
    const origMap = Array.prototype.map;

    await withSpies(
      [
        spyProperty(Array.prototype, "map", function (this: unknown[], fn: (v: unknown, i: number, a: unknown[]) => unknown, thisArg?: unknown) {
          if ((this as unknown) === emptyFields) {
            mapCalls += 1;
          }

          return origMap.call(this, fn, thisArg);
        } as typeof Array.prototype.map),
      ],
      () => {
        for (let i = 0; i < 100; i += 1) {
          const rec = publicRecord({
            logger: "horsies.cli",
            level: "INFO",
            message: "ok",
            fields: emptyFields,
            epochMicros: 1_700_000_000_000_000n,
            thread: "main",
            source: { kind: "unknown" },
          });

          assert.equal(rec.fields.length, 0);
        }
      },
    );

    assert.equal(
      mapCalls,
      0,
      `TS-B7 (JS): expected 0 fields.map allocations for 100 empty-field log records, observed ${mapCalls}`,
    );
  });
});
