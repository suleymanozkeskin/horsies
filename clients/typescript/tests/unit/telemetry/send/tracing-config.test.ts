// The tracing step of `Horsies.create`: the defaults of the setting, no API load with `none`, the refusal
// `CONFIG_OTEL_API_MISSING` with `otel` and no API, the observers of each setting, and the load of the API module.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { createHorsies } from "../../../../horsies/src/app.ts";
import { appInternals } from "../../../../horsies/src/app/internals.ts";
import { NO_OP_OBSERVER } from "../../../../horsies/src/app/observers.ts";
import { bodyObserverOf, NO_BODY_OBSERVER } from "../../../../horsies/src/child/body-observer.ts";
import { defineTask } from "../../../../horsies/src/contract/public.ts";
import { NO_SEAT_BODY_OBSERVER, seatBodyObserverOf } from "../../../../horsies/src/seats/body-observer.ts";
import { tracingPartsOf, tracingPartsOfApp } from "../../../../horsies/src/telemetry/create-hook.ts";
import { SpansNotMade } from "../../../../horsies/src/telemetry/not-made.ts";
import { ClientDefect } from "../../../../horsies/src/thrown-errors.ts";
import { type OtelApiLoad, requireOtelApi } from "../../../../horsies/src/telemetry/otel-api.ts";
import { type AttemptParentage, type TracingConfigInput, tracingSettingOf, type WorkerEndedSpans } from "../../../../horsies/src/telemetry/tracing-config.ts";
import { h } from "../../../../horsies/src/wire/public.ts";
import { NO_OP_START_OBSERVER } from "../../../../horsies/src/workflow/start.ts";
import { catalogRefusal, DATABASE_URL, fakeChecks, fakeEnvironment } from "../../app/support.ts";
import { API, installSdk, recordedWarnings } from "../support.ts";
import { OutageTolerance } from "../../../../horsies/src/config/outage-tolerance.ts";

const listed = defineTask({ name: "listed", input: {}, output: h.null() });

/** A loader that counts its calls and gives `load`. */
function countingLoader(load: OtelApiLoad): { readonly loader: () => OtelApiLoad; readonly calls: { count: number } } {
  const calls = { count: 0 };

  return {
    calls,
    loader: () => {
      calls.count += 1;

      return load;
    },
  };
}

const MISSING: OtelApiLoad = { kind: "otelApiMissing", cause: "Cannot find module '@opentelemetry/api'" };

function environmentOf(loader: () => OtelApiLoad): Parameters<typeof tracingPartsOf>[1] {
  return {
    loadApi: loader,
    warnings: recordedWarnings().warnings,
    clock: () => 0,
    now: () => Temporal.Now.instant(),
    notMade: new SpansNotMade(() => undefined),
  };
}

describe("the tracing setting", () => {
  test("left out and none are no tracing", () => {
    assert.deepEqual(tracingSettingOf(undefined), { kind: "noTracing" });
    assert.deepEqual(tracingSettingOf({ kind: "noTracing" }), { kind: "noTracing" });
  });

  test("otel takes the defaults of the Python client", () => {
    assert.deepEqual(tracingSettingOf({ kind: "otelTracing" }), {
      kind: "otelTracing",
      parentage: "childOfSend",
      workerEndedSpans: "makeSpans",
    });
  });

  test("otel keeps the given options", () => {
    assert.deepEqual(tracingSettingOf({ kind: "otelTracing", parentage: "linkedToSend", workerEndedSpans: "noSpans" }), {
      kind: "otelTracing",
      parentage: "linkedToSend",
      workerEndedSpans: "noSpans",
    });
  });
});

describe("a tracing setting from a caller with no type check", () => {
  test("a parentage outside the union is a TypeError that names it", () => {
    // SAFETY: the test gives the off-type value that a JavaScript caller can give.
    const parentage = "child" as AttemptParentage;

    assert.throws(() => tracingSettingOf({ kind: "otelTracing", parentage }), { name: "TypeError", message: /parentage: no case for child/u });
  });

  test("a workerEndedSpans outside the union is a TypeError that names it", () => {
    // SAFETY: the test gives the off-type value that a JavaScript caller can give.
    const workerEndedSpans = "yes" as WorkerEndedSpans;

    assert.throws(() => tracingSettingOf({ kind: "otelTracing", workerEndedSpans }), { name: "TypeError", message: /workerEndedSpans: no case for yes/u });
  });

  test("a kind outside the union is a TypeError", () => {
    // SAFETY: the test gives the off-type value that a JavaScript caller can give.
    const input = { kind: "otel" } as unknown as TracingConfigInput;

    assert.throws(() => tracingSettingOf(input), TypeError);
  });
});

describe("the tracing step", () => {
  test("none never loads the API and gives the observers that do nothing", () => {
    const { loader, calls } = countingLoader(MISSING);
    const parts = tracingPartsOf({ kind: "noTracing" }, environmentOf(loader));
    const value = parts.ok ? parts.value : assert.fail("none is refused");

    assert.equal(calls.count, 0);
    assert.equal(value.sendObserver, NO_OP_OBSERVER);
    assert.equal(value.startObserver, NO_OP_START_OBSERVER);
    assert.equal(value.bodyObserver, NO_BODY_OBSERVER);
    assert.equal(value.seatBodyObserver, NO_SEAT_BODY_OBSERVER);
  });

  test("otel with no API is CONFIG_OTEL_API_MISSING on the tracing path, with the cause and the fixes", () => {
    const { loader, calls } = countingLoader(MISSING);
    const parts = tracingPartsOf(tracingSettingOf({ kind: "otelTracing" }), environmentOf(loader));
    const refusal = parts.ok ? undefined : parts.error;

    assert.equal(calls.count, 1);
    assert.equal(refusal?.code, "HRS-220");
    assert.equal(refusal?.path, "tracing");
    assert.match(refusal?.message ?? "", /^tracing: .*@opentelemetry\/api does not load \(Cannot find module/u);
    assert.equal(refusal?.helpText.length, 2);
  });

  test("otel with the API gives observers of its own", () => {
    const { loader } = countingLoader({ kind: "loaded", api: API });
    const parts = tracingPartsOf(tracingSettingOf({ kind: "otelTracing" }), environmentOf(loader));
    const value = parts.ok ? parts.value : assert.fail("otel with the API is refused");

    assert.notEqual(value.sendObserver, NO_OP_OBSERVER);
    assert.notEqual(value.startObserver, NO_OP_START_OBSERVER);
    assert.notEqual(value.bodyObserver, NO_BODY_OBSERVER);
    assert.notEqual(value.seatBodyObserver, NO_SEAT_BODY_OBSERVER);
  });

  test("the package's load gives the API, which shares the globals that the app's SDK sets", () => {
    const sdk = installSdk();

    try {
      const loaded = requireOtelApi();
      const api = loaded.kind === "loaded" ? loaded.api : assert.fail("the API does not load");

      api.trace.getTracer("test", "1.0.0").startSpan("probe", { kind: api.SpanKind.CONSUMER, attributes: {} }, api.ROOT_CONTEXT).end();
      assert.deepEqual(
        sdk.spans().map((span) => span.name),
        ["probe"],
      );
    } finally {
      sdk.remove();
    }
  });
});

describe("Horsies.create and the tracing step", () => {
  test("the refusal reaches created.error.refusals, after the config parse refusals", () => {
    const { loader } = countingLoader(MISSING);

    const created = createHorsies(
      { database: { databaseUrl: { kind: "fromEnv", name: "NOT_SET" } }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tracing: { kind: "otelTracing" }, tasks: [listed] },
      fakeEnvironment({ otelApi: loader }),
    );

    const codes = created.ok ? [] : created.error.refusals.map((refused) => refused.code);

    assert.equal(codes.at(-1), "HRS-220");
    assert.ok(codes.length >= 2, `the config refusal and the tracing refusal: ${codes.join(", ")}`);
  });

  test("a config that the parse accepts and a tracing step that refuses: the core's config and option refusals follow it", () => {
    const { loader } = countingLoader(MISSING);

    const checks = fakeChecks({
      config: [catalogRefusal("HRS-101", "the core refuses the config")],
      options: [catalogRefusal("HRS-102", "the core refuses the options")],
    });

    const created = createHorsies(
      { database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tracing: { kind: "otelTracing" }, tasks: [listed] },
      fakeEnvironment({ otelApi: loader, checks }),
    );

    assert.deepEqual(created.ok ? [] : created.error.refusals.map((refused) => refused.code), ["HRS-220", "HRS-101", "HRS-102"]);
    assert.deepEqual(checks.calls, { databases: 1, configs: 1, codes: 0, options: 1 });
  });

  test("an app with no tracing never loads the API", () => {
    const { loader, calls } = countingLoader(MISSING);
    const created = createHorsies({ database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tasks: [listed] }, fakeEnvironment({ otelApi: loader }));

    assert.equal(created.ok, true);
    assert.equal(calls.count, 0);
    assert.deepEqual(created.ok ? appInternals(created.value).telemetry.tracing : undefined, { kind: "noTracing" });
  });

  test("an app with otel tracing has the attempt-span observers; an app with none has the ones that do nothing", () => {
    const traced = createHorsies(
      { database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tracing: { kind: "otelTracing" }, tasks: [listed] },
      fakeEnvironment({ otelApi: countingLoader({ kind: "loaded", api: API }).loader }),
    );

    const plain = createHorsies({ database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tasks: [listed] }, fakeEnvironment());

    assert.notEqual(traced.ok ? bodyObserverOf(appInternals(traced.value)) : NO_BODY_OBSERVER, NO_BODY_OBSERVER);
    assert.equal(plain.ok ? bodyObserverOf(appInternals(plain.value)) : undefined, NO_BODY_OBSERVER);
    assert.notEqual(traced.ok ? seatBodyObserverOf(appInternals(traced.value)) : NO_SEAT_BODY_OBSERVER, NO_SEAT_BODY_OBSERVER);
    assert.equal(plain.ok ? seatBodyObserverOf(appInternals(plain.value)) : undefined, NO_SEAT_BODY_OBSERVER);
  });

  test("a context that Horsies.create did not make has no tracing parts: ClientDefect", () => {
    const created = createHorsies({ database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tasks: [listed] }, fakeEnvironment());
    const context = created.ok ? appInternals(created.value) : assert.fail("the app is refused");

    assert.equal(tracingPartsOfApp(context).setting.kind, "noTracing");
    assert.throws(() => tracingPartsOfApp({ ...context }), ClientDefect);
  });

  test("an app with otel tracing keeps its setting for the worker and the children", () => {
    const { loader } = countingLoader({ kind: "loaded", api: API });

    const created = createHorsies(
      { database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tracing: { kind: "otelTracing", workerEndedSpans: "noSpans" }, tasks: [listed] },
      fakeEnvironment({ otelApi: loader }),
    );

    assert.deepEqual(created.ok ? appInternals(created.value).telemetry.tracing : undefined, {
      kind: "otelTracing",
      parentage: "childOfSend",
      workerEndedSpans: "noSpans",
    });
  });
});
