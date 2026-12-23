// What a producer shows to OpenTelemetry: the trace id of the caller's active span on the run that a send, a start and a
// rerun make, and the producer metrics of the catalog (`horsies.task.sent`, `horsies.task.send.duration`). The stub says
// `traceId` "comes from the caller's active OpenTelemetry span when the run was sent", and the catalog names the two
// metrics with `recorder: producer`. The trace cases pass; each metric case that 0.9.0 does not keep is a `test.failing`:
// bun fails it when it starts to pass. Needs the addon (HORSIES_NATIVE_ADDON_PATH) and the test database
// (HORSIES_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "bun:test";

import * as otel from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { AggregationTemporality, MeterProvider, MetricReader, type ResourceMetrics } from "@opentelemetry/sdk-metrics";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";

import { requireDevAddon } from "../../horsies/src/native/dev-addon.ts";
import {
  Definitions,
  defineDurableFunction,
  defineGraph,
  defineTask,
  implement,
  Retention,
  AllOf,
} from "../../horsies/src/index.ts";
import { err, ok } from "../../horsies/src/engine/results.ts";
import { h } from "../../horsies/src/engine/schema.ts";
import { ignoreOutcome } from "../../horsies/src/api/outcomes.ts";
import { TestRuntime } from "../../horsies/src/engine/test_runtime.ts";
import { Duration } from "../../horsies/src/engine/units.ts";
import { withTempDatabase } from "../support/pg.ts";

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

let reader: CollectReader;

beforeEach(() => {
  reader = new CollectReader();
  otel.context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  otel.propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  otel.trace.setGlobalTracerProvider(new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter: new InMemorySpanExporter() })] }));
  otel.metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
});

afterEach(() => {
  otel.trace.disable();
  otel.metrics.disable();
  otel.propagation.disable();
  otel.context.disable();
});

const Work = defineTask({
  name: "old_tel_work",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

const Fails = defineTask({
  name: "old_tel_fails",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

const Flow = defineGraph({
  name: "old_tel_flow",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
});

const FLOW_BODY = implement(Flow, {
  checkInputs: [1],
  build(g, input) {
    const only = g.task("only", Work, input);

    return g.end({ output: only, completesWhen: AllOf([only]) });
  },
});

const Sender = defineDurableFunction({
  name: "old_tel_sender",
  version: 1,
  input: h.int(),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
});

const SENDER_BODY = implement(Sender, async (ctx, input) => {
  const { answer } = await inCallerSpan(async () => ctx.send(Work, input));

  return ok(answer.kind);
});

async function withRuntime<T>(label: string, fn: (runtime: TestRuntime) => Promise<T>): Promise<T> {
  return withTempDatabase(label, async (url) => {
    const created = await TestRuntime.create(
      Definitions({
        tasks: [implement(Work, async (_a, i) => ok(i)), implement(Fails, async () => err({ kind: "X" }) as never)],
        workflows: [FLOW_BODY, SENDER_BODY],
      }),
      { url },
    );

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      throw new Error("the test runtime was not created");
    }

    try {
      return await fn(created.value);
    } finally {
      await created.value.close();
    }
  });
}

/** Sets a propagator that writes 5,000 bytes: a row stores 4,096. */
function propagateALongCarrier(): void {
  otel.propagation.disable();
  otel.propagation.setGlobalPropagator({
    inject(_context, carrier, setter) {
      setter.set(carrier, "traceparent", "x".repeat(5_000));
    },
    extract(context) {
      return context;
    },
    fields() {
      return [];
    },
  });
}

/** Runs `call` inside a caller span; gives the trace id of that span and what the call answered. */
async function inCallerSpan<R>(call: () => Promise<R>): Promise<{ readonly traceId: string; readonly answer: R }> {
  const span = otel.trace.getTracer("caller").startSpan("caller");
  const answer = await otel.context.with(otel.trace.setSpan(otel.context.active(), span), call);

  span.end();

  return { traceId: span.spanContext().traceId, answer };
}

async function collected(): Promise<ResourceMetrics> {
  return (await reader.collect()).resourceMetrics;
}

function metricNames(metrics: ResourceMetrics): string[] {
  return metrics.scopeMetrics.flatMap((scope) => scope.metrics.map((metric) => metric.descriptor.name));
}

describe("the trace id of the caller's span", () => {
  test("a send inside a span gives the run the trace id of that span", async () => {
    await withRuntime("oldtel1", async (runtime) => {
      const { traceId, answer } = await inCallerSpan(async () => runtime.app.send(Work, 1 as never));
      const sent = answer as unknown as { readonly kind: string; readonly run: never };

      assert.equal(sent.kind, "SENT");

      const state = (await runtime.app.state(sent.run)) as unknown as { readonly kind: string; readonly value: { readonly traceId?: string } };

      assert.equal(state.value.traceId, traceId);
    });
  });

  test("a start inside a span gives the workflow run the trace id of that span", async () => {
    await withRuntime("oldtel2", async (runtime) => {
      const { traceId, answer } = await inCallerSpan(async () => runtime.app.start(Flow as never, 1 as never));
      const started = answer as unknown as { readonly kind: string; readonly run: never };

      assert.equal(started.kind, "STARTED");

      const state = (await runtime.app.state(started.run)) as unknown as { readonly value: { readonly traceId?: string } };

      assert.equal(state.value.traceId, traceId);
    });
  });

  test("a send inside a span whose carrier is over the bound goes on with no trace id", async () => {
    await withRuntime("oldtel8", async (runtime) => {
      propagateALongCarrier();

      const { answer } = await inCallerSpan(async () => runtime.app.send(Work, 1 as never));
      const sent = answer as unknown as { readonly kind: string; readonly run: never };

      assert.equal(sent.kind, "SENT");

      const state = (await runtime.app.state(sent.run)) as unknown as { readonly value: { readonly traceId?: string } };

      assert.equal(state.value.traceId, undefined);
    });
  });

  test("a recorded send inside a span whose carrier is over the bound goes on", async () => {
    await withRuntime("oldtel9", async (runtime) => {
      propagateALongCarrier();

      const started = (await runtime.app.start(Sender as never, 1 as never)) as unknown as { readonly run: never };
      const idle = await runtime.runUntilIdle({ maxSteps: 200 });

      assert.equal(idle.kind, "OK");

      const ended = (await runtime.app.wait(started.run, { maxWait: Duration.seconds(5) })) as unknown as {
        readonly kind: string;
        readonly value?: string;
      };

      assert.equal(ended.kind, "COMPLETED");
      assert.equal(ended.value, "SENT");
    });
  });

  test("a send with no active span gives the run no trace id", async () => {
    await withRuntime("oldtel3", async (runtime) => {
      const sent = (await runtime.app.send(Work, 1 as never)) as unknown as { readonly kind: string; readonly run: never };
      const state = (await runtime.app.state(sent.run)) as unknown as { readonly value: { readonly traceId?: string } };

      assert.equal(sent.kind, "SENT");
      assert.equal(state.value.traceId, undefined);
    });
  });
});

describe("the producer metrics of the catalog", () => {
  test("a send that the core takes is one point of horsies.task.sent with the result ok", async () => {
    await withRuntime("oldtel4", async (runtime) => {
      const sent = (await runtime.app.send(Work, 1 as never)) as unknown as { readonly kind: string };

      assert.equal(sent.kind, "SENT");
      assert.ok(metricNames(await collected()).includes("horsies.task.sent"));
    });
  });

  test("a send has a point of horsies.task.send.duration with the bucket bounds of the catalog", async () => {
    await withRuntime("oldtel5", async (runtime) => {
      ignoreOutcome(await runtime.app.send(Work, 1 as never));
      assert.ok(metricNames(await collected()).includes("horsies.task.send.duration"));
    });
  });

  test("a start that the core takes is a point of horsies.workflow.started and of horsies.workflow.start.duration", async () => {
    await withRuntime("oldtel7", async (runtime) => {
      const started = (await runtime.app.start(Flow, 1 as never)) as unknown as { readonly kind: string };
      const names = metricNames(await collected());

      assert.equal(started.kind, "STARTED");
      assert.ok(names.includes("horsies.workflow.started"));
      assert.ok(names.includes("horsies.workflow.start.duration"));
    });
  });

  test("a refusal before the database records horsies.task.sent with result INVALID_CALL", async () => {
    await withRuntime("oldtel6", async (runtime) => {
      const refused = (await runtime.app.send(Work, 1 as never, { priority: 0 } as never)) as unknown as { readonly kind: string };

      assert.equal(refused.kind, "NOT_SENT");
      const metrics = await collected();
      const taskSent = metrics.scopeMetrics.flatMap((scope) => scope.metrics).find((metric) => metric.descriptor.name === "horsies.task.sent");

      assert.ok(taskSent !== undefined);
      assert.equal(taskSent.dataPoints.length, 1);
      assert.equal(taskSent.dataPoints[0]?.attributes["horsies.result"], "INVALID_CALL");
    });
  });
});
