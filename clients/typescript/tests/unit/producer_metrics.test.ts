// Unit tests pinning producer metrics against the core metric catalog.

import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "node:test";

import * as otel from "@opentelemetry/api";
import { AggregationTemporality, MeterProvider, MetricReader, type ResourceMetrics } from "@opentelemetry/sdk-metrics";

import {
  AllOf,
  Definitions,
  Once,
  Queue,
  Retention,
  defineGraph,
  defineTask,
  implement,
  RunDeadline,
} from "../../perennial/src/index.ts";
import {
  QUEUE_ATTRIBUTE,
  RESULT_ATTRIBUTE,
  TASK_ATTRIBUTE,
  TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS,
  TASK_SEND_DURATION_NAME,
  TASK_SENT_NAME,
  WORKFLOW_ATTRIBUTE,
  WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS,
  WORKFLOW_START_DURATION_NAME,
  WORKFLOW_STARTED_NAME,
} from "../../perennial/src/_catalog/producer_metrics.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { createPerennialApp } from "../../perennial/src/engine/app.ts";
import type { NativeCoreClient, NativeWireReply } from "../../perennial/src/engine/bridge.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";

requireDevAddon();

class CollectReader extends MetricReader {
  constructor() {
    super({ aggregationTemporalitySelector: () => AggregationTemporality.CUMULATIVE });
  }

  protected override async onForceFlush(): Promise<void> {
    return undefined;
  }

  protected override async onShutdown(): Promise<void> {
    return undefined;
  }
}

const RUN_ID = "01950000-0000-7000-8000-000000000001";
const ENCODER = new TextEncoder();

function jsonMeta(body: object): Uint8Array {
  return ENCODER.encode(JSON.stringify(body));
}

function sendReplayedReply(): NativeWireReply {
  return {
    answered: true,
    meta: jsonMeta({ answer: { item: { kind: "replayed", run: RUN_ID, end: null, kept_until: null } } }),
    values: new Uint8Array(),
  };
}

function sendBatchReplayedReply(): NativeWireReply {
  return {
    answered: true,
    meta: jsonMeta({ answer: { items: [{ kind: "replayed", run: RUN_ID, end: null, kept_until: null }] } }),
    values: new Uint8Array(),
  };
}

function startReplayedReply(): NativeWireReply {
  return {
    answered: true,
    meta: jsonMeta({
      answer: {
        answer: { item: { kind: "replayed", run: RUN_ID, end: null, kept_until: null } },
        copy: { kind: "first_copy" },
      },
    }),
    values: new Uint8Array(),
  };
}

function startBatchReplayedReply(): NativeWireReply {
  return {
    answered: true,
    meta: jsonMeta({
      answer: {
        answer: { items: [{ kind: "replayed", run: RUN_ID, end: null, kept_until: null }] },
        copy: { kind: "first_copy" },
      },
    }),
    values: new Uint8Array(),
  };
}

function runLimitFullReply(call: "SEND" | "START"): NativeWireReply {
  return {
    answered: false,
    meta: jsonMeta({
      class: "RunLimitFull",
      code: "RUN_LIMIT_FULL",
      retry: "AFTER_TARGET_STATE_CHANGE",
      subject: { call, target: null },
      detail: "limit full",
      limit: "payments",
      max_open: 1,
    }),
    values: new Uint8Array(),
  };
}

function keyConflictReply(call: "SEND" | "START"): NativeWireReply {
  return {
    answered: false,
    meta: jsonMeta({
      class: "KeyConflict",
      code: "KEY_CONFLICT",
      retry: "AFTER_CALL_CHANGE",
      subject: { call, target: null },
      detail: "key conflict",
      existing: { kind: call === "SEND" ? "task" : "workflow", id: RUN_ID },
    }),
    values: new Uint8Array(),
  };
}

function lostReply(call: "SEND" | "START"): NativeWireReply {
  return {
    answered: false,
    meta: jsonMeta({
      class: "OutcomeUnknown",
      code: "OUTCOME_UNKNOWN",
      retry: "ONLY_AS_REPEAT",
      subject: { call, target: null },
      detail: "connection dropped",
      why: { kind: "REPLY_LOST" }, lost_call: {
        call,
        keying: "UNKEYED",
        text: "lost-token",
        new_runs: [{ kind: call === "SEND" ? "task" : "workflow", id: RUN_ID }],
      },
    }),
    values: new Uint8Array(),
  };
}

const Payments = Queue("payments", { priority: 1 });
const Express = Queue("express", { priority: 1 });

const Charge = defineTask({
  name: "charge",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  queue: Payments,
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

const Order = defineGraph({
  name: "order",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  queue: Payments,
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(1),
});

const DEFS = Definitions({
  tasks: [implement(Charge, async (_a, i) => ok(i))],
  workflows: [
    implement(Order, {
      checkInputs: [1],
      build(g, input) {
        const only = g.task("only", Charge, input);

        return g.end({ output: only, completesWhen: AllOf([only]) });
      },
    }),
  ],
});

function fakeClient(reply: NativeWireReply): NativeCoreClient {
  return {
    runWire: () => Promise.resolve({ kind: "value", value: reply }),
  } as unknown as NativeCoreClient;
}

function findMetric(metrics: ResourceMetrics, name: string) {
  for (const scope of metrics.scopeMetrics) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name === name) {
        return metric;
      }
    }
  }

  return undefined;
}

function attrKey(attrs: otel.Attributes): string {
  return JSON.stringify(Object.keys(attrs).sort().map((k) => [k, attrs[k]]));
}

let reader: CollectReader;

beforeEach(() => {
  reader = new CollectReader();
  otel.metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
});

afterEach(() => {
  otel.metrics.disable();
});

/** The measurements of a call that runs while the program sets its first meter provider. */
async function measuredAcrossTheFirstProvider(call: (client: NativeCoreClient) => Promise<unknown>, reply: NativeWireReply): Promise<ResourceMetrics> {
  otel.metrics.disable();
  let answer: (() => void) | undefined;

  const client = {
    runWire: () =>
      new Promise((resolve) => {
        answer = () => {
          resolve({ kind: "value", value: reply });
        };
      }),
  } as unknown as NativeCoreClient;

  const running = call(client);

  assert.ok(answer !== undefined, "the call waits for the core");
  // A reader serves one provider, and the one of `beforeEach` has its own.
  const firstReader = new CollectReader();

  otel.metrics.setGlobalMeterProvider(new MeterProvider({ readers: [firstReader] }));
  answer();
  await running;

  return (await firstReader.collect()).resourceMetrics;
}

describe("producer metrics of the core catalog", () => {
  test("a send that began before the meter provider counts and has no duration", async () => {
    const metrics = await measuredAcrossTheFirstProvider(
      (client) => createPerennialApp(client, DEFS, {}).sendKeyed(Charge, 1, { key: Once.forever("k") }),
      sendReplayedReply(),
    );

    assert.equal(findMetric(metrics, TASK_SENT_NAME)?.dataPoints[0]?.value, 1);
    assert.equal(findMetric(metrics, TASK_SEND_DURATION_NAME)?.dataPoints.length ?? 0, 0);
  });

  test("a start that began before the meter provider counts and has no duration", async () => {
    const metrics = await measuredAcrossTheFirstProvider(
      (client) => createPerennialApp(client, DEFS, {}).startKeyed(Order, 1, { key: Once.forever("k") }),
      startReplayedReply(),
    );

    assert.equal(findMetric(metrics, WORKFLOW_STARTED_NAME)?.dataPoints[0]?.value, 1);
    assert.equal(findMetric(metrics, WORKFLOW_START_DURATION_NAME)?.dataPoints.length ?? 0, 0);
  });

  test("a batch with a hole is refused and counted", async () => {
    const items = [{ input: 1 }];

    items[2] = { input: 3 };

    const refused = await createPerennialApp(fakeClient(sendBatchReplayedReply()), DEFS, {}).sendBatch(Charge, items);
    const sent = findMetric((await reader.collect()).resourceMetrics, TASK_SENT_NAME);

    assert.equal(refused.kind, "NOT_SENT");
    assert.equal(sent?.dataPoints.length, 1);
    assert.equal(sent.dataPoints[0]?.value, 1);
    assert.equal(sent.dataPoints[0].attributes[QUEUE_ATTRIBUTE], "payments");
  });

  test("send and start record counters and duration histograms with catalog labels and outcomes", async () => {
    const okApp = createPerennialApp(fakeClient(sendReplayedReply()), DEFS, {});
    const sent = await okApp.sendKeyed(Charge, 1, { key: Once.forever("k") });

    assert.equal(sent.kind, "ALREADY_SENT");
    assert.equal((await okApp.sendKeyed(Charge, 2, { key: Once.forever("k"), queue: Express })).kind, "ALREADY_SENT");
    assert.equal(((await okApp.send(Charge, "bad" as never)) as unknown as { readonly kind: string }).kind, "NOT_SENT");

    const limitApp = createPerennialApp(fakeClient(runLimitFullReply("SEND")), DEFS, {});

    assert.equal(((await limitApp.send(Charge, 4)) as unknown as { readonly kind: string }).kind, "NOT_SENT");

    const conflictApp = createPerennialApp(fakeClient(keyConflictReply("SEND")), DEFS, {});

    assert.equal(((await conflictApp.sendKeyed(Charge, 5, { key: Once.forever("k1") })) as unknown as { readonly kind: string }).kind, "KEY_CONFLICT");

    const lostApp = createPerennialApp(fakeClient(lostReply("SEND")), DEFS, {});

    assert.equal(((await lostApp.send(Charge, 6)) as unknown as { readonly kind: string }).kind, "MAYBE_SENT");

    const batchApp = createPerennialApp(fakeClient(sendBatchReplayedReply()), DEFS, {});

    assert.equal((await batchApp.sendBatchKeyed(Charge, [{ input: 1, key: Once.forever("k") }])).kind, "KEYED_BATCH_SENT");

    const startOkApp = createPerennialApp(fakeClient(startReplayedReply()), DEFS, {});

    assert.equal((await startOkApp.startKeyed(Order, 1, { key: Once.forever("k") })).kind, "ALREADY_STARTED");

    const startLimitApp = createPerennialApp(fakeClient(runLimitFullReply("START")), DEFS, {});

    assert.equal(((await startLimitApp.start(Order, 2)) as unknown as { readonly kind: string }).kind, "NOT_STARTED");

    const startLostApp = createPerennialApp(fakeClient(lostReply("START")), DEFS, {});

    assert.equal(((await startLostApp.start(Order, 3)) as unknown as { readonly kind: string }).kind, "MAYBE_STARTED");

    const startBatchApp = createPerennialApp(fakeClient(startBatchReplayedReply()), DEFS, {});

    assert.equal((await startBatchApp.startBatchKeyed(Order, [{ input: 1, key: Once.forever("k") }])).kind, "KEYED_BATCH_STARTED");

    const metrics = (await reader.collect()).resourceMetrics;
    const taskSent = findMetric(metrics, TASK_SENT_NAME);

    assert.ok(taskSent !== undefined, "expected perennial.task.sent");
    assert.equal(taskSent.descriptor.unit, "1");

    const sentCounts = new Map(taskSent.dataPoints.map((dp) => [attrKey(dp.attributes), dp.value]));

    assert.deepEqual(
      sentCounts,
      new Map([
        [attrKey({ [TASK_ATTRIBUTE]: "charge", [QUEUE_ATTRIBUTE]: "payments", [RESULT_ATTRIBUTE]: "ok" }), 2],
        [attrKey({ [TASK_ATTRIBUTE]: "charge", [QUEUE_ATTRIBUTE]: "express", [RESULT_ATTRIBUTE]: "ok" }), 1],
        [attrKey({ [TASK_ATTRIBUTE]: "charge", [QUEUE_ATTRIBUTE]: "payments", [RESULT_ATTRIBUTE]: "INVALID_CALL" }), 1],
        [attrKey({ [TASK_ATTRIBUTE]: "charge", [QUEUE_ATTRIBUTE]: "payments", [RESULT_ATTRIBUTE]: "RUN_LIMIT_FULL" }), 1],
        [attrKey({ [TASK_ATTRIBUTE]: "charge", [QUEUE_ATTRIBUTE]: "payments", [RESULT_ATTRIBUTE]: "KEY_CONFLICT" }), 1],
        [attrKey({ [TASK_ATTRIBUTE]: "charge", [QUEUE_ATTRIBUTE]: "payments", [RESULT_ATTRIBUTE]: "LOST_REPLY" }), 1],
      ]),
    );

    const taskDur = findMetric(metrics, TASK_SEND_DURATION_NAME);

    assert.ok(taskDur !== undefined, "expected perennial.task.send.duration");
    assert.equal(taskDur.descriptor.unit, "s");

    const durCounts = new Map(
      taskDur.dataPoints.map((dp) => {
        const val = dp.value as { readonly count: number; readonly buckets: { readonly boundaries: readonly number[] } };

        assert.deepEqual(val.buckets.boundaries, [...TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS]);

        return [attrKey(dp.attributes), val.count];
      }),
    );

    assert.deepEqual(
      durCounts,
      new Map([
        [attrKey({ [QUEUE_ATTRIBUTE]: "payments" }), 6],
        [attrKey({ [QUEUE_ATTRIBUTE]: "express" }), 1],
      ]),
    );

    const wfStarted = findMetric(metrics, WORKFLOW_STARTED_NAME);

    assert.ok(wfStarted !== undefined, "expected perennial.workflow.started");
    assert.equal(wfStarted.descriptor.unit, "1");

    const wfCounts = new Map(wfStarted.dataPoints.map((dp) => [attrKey(dp.attributes), dp.value]));

    assert.deepEqual(
      wfCounts,
      new Map([
        [attrKey({ [WORKFLOW_ATTRIBUTE]: "order", [RESULT_ATTRIBUTE]: "ok" }), 2],
        [attrKey({ [WORKFLOW_ATTRIBUTE]: "order", [RESULT_ATTRIBUTE]: "RUN_LIMIT_FULL" }), 1],
        [attrKey({ [WORKFLOW_ATTRIBUTE]: "order", [RESULT_ATTRIBUTE]: "LOST_REPLY" }), 1],
      ]),
    );

    const wfDur = findMetric(metrics, WORKFLOW_START_DURATION_NAME);

    assert.ok(wfDur !== undefined, "expected perennial.workflow.start.duration");
    assert.equal(wfDur.descriptor.unit, "s");

    const wfDurCounts = new Map(
      wfDur.dataPoints.map((dp) => {
        const val = dp.value as { readonly count: number; readonly buckets: { readonly boundaries: readonly number[] } };

        assert.deepEqual(val.buckets.boundaries, [...WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS]);

        return [attrKey(dp.attributes), val.count];
      }),
    );

    assert.deepEqual(wfDurCounts, new Map([[attrKey({ [WORKFLOW_ATTRIBUTE]: "order" }), 4]]));
  });
});
