// The trace context of the caller's current OpenTelemetry span, as Python
// and Rust send it: the trace id and one canonical JSON object of the
// propagator's carrier texts with sorted keys.

import { createRequire } from "node:module";

interface SendTraceWire {
  readonly traceId: string;
  readonly carrier: Uint8Array;
}

interface ContextTraceWire {
  readonly traceId: string;
  readonly traceCarrier: string;
}

/** The active context of `@opentelemetry/api`: an opaque value that only the API reads. */
type OtelContext = object;

interface OtelApi {
  readonly context: { active(): OtelContext };
  readonly propagation: {
    inject(context: OtelContext, carrier: Record<string, string>): void;
  };
  readonly trace: {
    getActiveSpan(): { spanContext(): { traceId?: string } } | undefined;
  };
}

let loaded: OtelApi | undefined;
let tried = false;

function otel(): OtelApi | undefined {
  if (!tried) {
    tried = true;

    try {
      // SAFETY: `@opentelemetry/api` exports `context`, `propagation` and `trace` with these members (its public API).
      loaded = createRequire(import.meta.url)("@opentelemetry/api") as OtelApi;
    } catch {
      loaded = undefined;
    }
  }

  return loaded;
}

const ENCODER = new TextEncoder();

function validTraceId(value: string | undefined): string | null {
  if (value === undefined || !/^[0-9a-f]{32}$/u.test(value) || /^0+$/u.test(value)) {
    return null;
  }

  return `${value.slice(0, 8)}-${value.slice(8, 12)}-${value.slice(12, 16)}-${value.slice(16, 20)}-${value.slice(20)}`;
}

/** One report of a failing propagator stands for this many failures: a program that sends often must not fill its log. The
 * worker reports a failing notice handler in the same steps. */
const PROPAGATOR_FAILURES_PER_REPORT = 1_000;

let propagatorFailures = 0;

/** Tells the program that its propagator threw, at the first failure and then once for each 1,000 failures. */
function reportPropagatorFailure(cause: unknown): void {
  if (propagatorFailures % PROPAGATOR_FAILURES_PER_REPORT === 0) {
    const text = cause instanceof Error ? (cause.stack ?? cause.message) : String(cause);

    process.emitWarning(`the OpenTelemetry propagator failed, so the call goes on with no trace: ${text}`, {
      type: "PerennialWarning",
    });
  }

  propagatorFailures += 1;
}

/** The keys and texts that the propagator of the program writes for the active context, or `null` when it throws: a
 * trace never stops a send. */
function injectedCarrier(api: OtelApi): Record<string, string> | null {
  const carrier: Record<string, string> = {};

  try {
    api.propagation.inject(api.context.active(), carrier);
  } catch (cause) {
    reportPropagatorFailure(cause);

    return null;
  }

  return carrier;
}

function carrierText(api: OtelApi): { traceId: string; text: string } | null {
  const span = api.trace.getActiveSpan();

  if (span === undefined) {
    return null;
  }

  const traceId = validTraceId(span.spanContext().traceId);

  if (traceId === null) {
    return null;
  }

  const carrier = injectedCarrier(api);

  if (carrier === null) {
    return null;
  }

  const keys = Object.keys(carrier).sort();

  if (keys.length === 0) {
    return null;
  }

  const parts = keys.map((key) => `${JSON.stringify(key)}:${JSON.stringify(carrier[key])}`);

  return { traceId, text: `{${parts.join(",")}}` };
}

/** The send wire trace of the active OpenTelemetry span, or null when there is none. */
export function sendTrace(): SendTraceWire | null {
  const api = otel();

  if (api === undefined) {
    return null;
  }

  const found = carrierText(api);

  if (found === null) {
    return null;
  }

  const bytes = ENCODER.encode(found.text);

  return { traceId: found.traceId, carrier: bytes };
}

/** The durable context wire trace of the active OpenTelemetry span, or null when there is none. */
export function contextTrace(): ContextTraceWire | null {
  const api = otel();

  if (api === undefined) {
    return null;
  }

  const found = carrierText(api);

  if (found === null) {
    return null;
  }

  return { traceId: found.traceId, traceCarrier: found.text };
}
