// The trace context of the caller's active OpenTelemetry span: the trace id as
// a hyphenated UUID and the canonical JSON carrier of the global propagator.

import assert from "node:assert/strict";
import { afterEach, describe, test } from "node:test";

import * as otel from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";

import { contextTrace, sendTrace } from "../../perennial/src/engine/trace_context.ts";

function install(): void {
  otel.context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  otel.propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  otel.trace.setGlobalTracerProvider(
    new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter: new InMemorySpanExporter() })] }),
  );
}

afterEach(() => {
  otel.trace.disable();
  otel.context.disable();
  otel.propagation.disable();
});

describe("the trace context of the caller's active span", () => {
  test("no active span gives no trace", () => {
    install();
    assert.equal(sendTrace(), null);
    assert.equal(contextTrace(), null);
  });

  test("an active span gives its hyphenated trace id and sorted W3C carrier", async () => {
    install();
    const tracer = otel.trace.getTracer("trace-context-test");
    const span = tracer.startSpan("caller");

    try {
      await otel.context.with(otel.trace.setSpan(otel.context.active(), span), () => {
        const send = sendTrace();
        const context = contextTrace();
        const spanContext = span.spanContext();
        const expectedId = `${spanContext.traceId.slice(0, 8)}-${spanContext.traceId.slice(8, 12)}-${spanContext.traceId.slice(12, 16)}-${spanContext.traceId.slice(16, 20)}-${spanContext.traceId.slice(20)}`;
        const expectedText = `{"traceparent":"00-${spanContext.traceId}-${spanContext.spanId}-01"}`;

        assert.ok(send !== null);
        assert.ok(context !== null);
        assert.equal(send.traceId, expectedId);
        assert.equal(new TextDecoder().decode(send.carrier), expectedText);
        assert.equal(context.traceId, expectedId);
        assert.equal(context.traceCarrier, expectedText);
      });
    } finally {
      span.end();
    }
  });

  test("a propagator that writes no key gives no trace", async () => {
    install();
    otel.propagation.disable();
    otel.propagation.setGlobalPropagator({
      inject() {
        return undefined;
      },
      extract(context) {
        return context;
      },
      fields() {
        return [];
      },
    });
    const span = otel.trace.getTracer("trace-context-test").startSpan("caller");

    try {
      await otel.context.with(otel.trace.setSpan(otel.context.active(), span), () => {
        assert.equal(sendTrace(), null);
        assert.equal(contextTrace(), null);
      });
    } finally {
      span.end();
    }
  });

  test("a propagator that throws gives no trace and tells it as a warning of the process", async () => {
    install();
    otel.propagation.disable();
    otel.propagation.setGlobalPropagator({
      inject() {
        throw new Error("the propagator of the program failed");
      },
      extract(context) {
        return context;
      },
      fields() {
        return [];
      },
    });
    const warnings: Error[] = [];
    const collect = (warning: Error): void => void warnings.push(warning);
    const span = otel.trace.getTracer("trace-context-test").startSpan("caller");

    process.on("warning", collect);

    try {
      await otel.context.with(otel.trace.setSpan(otel.context.active(), span), async () => {
        assert.equal(sendTrace(), null);
        assert.equal(contextTrace(), null);

        // A warning of the process comes on a later turn of the event loop.
        await new Promise((resolve) => setTimeout(resolve, 20));
      });

      // The second failure is not told: a program that sends often must not fill its log.
      assert.equal(warnings.length, 1);
      assert.equal(warnings[0]?.name, "PerennialWarning");
      assert.match(warnings[0]?.message ?? "", /the propagator of the program failed/u);
    } finally {
      process.off("warning", collect);
      span.end();
    }
  });
});
