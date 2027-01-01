// Optional OpenTelemetry producer metrics using the core metric catalog.
//
// Reads `@opentelemetry/api` lazily, matching `trace_context.ts`, so a process
// without `@opentelemetry/api` pays no dependency error and records nothing.

import { createRequire } from "node:module";

import {
  QUEUE_ATTRIBUTE,
  RESULT_ATTRIBUTE,
  SEND_OK_RESULT,
  TASK_ATTRIBUTE,
  TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS,
  TASK_SEND_DURATION_DESCRIPTION,
  TASK_SEND_DURATION_NAME,
  TASK_SEND_DURATION_UNIT,
  TASK_SENT_DESCRIPTION,
  TASK_SENT_NAME,
  TASK_SENT_UNIT,
  WORKFLOW_ATTRIBUTE,
  WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS,
  WORKFLOW_START_DURATION_DESCRIPTION,
  WORKFLOW_START_DURATION_NAME,
  WORKFLOW_START_DURATION_UNIT,
  WORKFLOW_STARTED_DESCRIPTION,
  WORKFLOW_STARTED_NAME,
  WORKFLOW_STARTED_UNIT,
  type CallResultValue,
} from "../_catalog/producer_metrics.ts";
import { kindOfMadeOutcome } from "../api/outcomes.ts";
import type {
  AttemptLostClaim,
  KeyedBatchSendReason,
  BatchSendReason,
  KeyedSendReason,
  SendReason,
  KeyedBatchStartReason,
  BatchStartReason,
  KeyedStartReason,
  StartReason,
} from "../api/types.ts";
import { PerennialDefect } from "./results.ts";

interface OtelCounter {
  add(value: number, attributes?: Record<string, string>): void;
}

interface OtelHistogram {
  record(value: number, attributes?: Record<string, string>): void;
}

interface OtelMeter {
  createCounter(name: string, options?: { readonly unit?: string; readonly description?: string }): OtelCounter;
  createHistogram(
    name: string,
    options?: {
      readonly unit?: string;
      readonly description?: string;
      readonly advice?: { readonly explicitBucketBoundaries?: readonly number[] };
    },
  ): OtelHistogram;
}

interface OtelMetricsApi {
  readonly metrics: {
    getMeterProvider(): object;
    getMeter(name: string): OtelMeter;
  };
}

let loaded: OtelMetricsApi | undefined;
let tried = false;

function otelMetrics(): OtelMetricsApi | undefined {
  if (!tried) {
    tried = true;

    try {
      // SAFETY: `@opentelemetry/api` exports `metrics` with `getMeterProvider` and `getMeter` (its public API).
      loaded = createRequire(import.meta.url)("@opentelemetry/api") as OtelMetricsApi;
    } catch {
      loaded = undefined;
    }
  }

  return loaded;
}

interface Instruments {
  readonly provider: object;
  readonly taskSent: OtelCounter;
  readonly taskSendDuration: OtelHistogram;
  readonly workflowStarted: OtelCounter;
  readonly workflowStartDuration: OtelHistogram;
}

let cached: Instruments | undefined;

function isNoopMeterProvider(provider: object): boolean {
  return provider.constructor?.name === "NoopMeterProvider";
}

function activeMeterProvider(): { readonly api: OtelMetricsApi; readonly provider: object } | undefined {
  const api = otelMetrics();

  if (api === undefined) {
    return undefined;
  }

  try {
    const provider = api.metrics.getMeterProvider();

    return isNoopMeterProvider(provider) ? undefined : { api, provider };
  } catch {
    return undefined;
  }
}

function instruments(): Instruments | undefined {
  const active = activeMeterProvider();

  if (active === undefined) {
    return undefined;
  }

  const { api, provider } = active;

  try {
    if (cached !== undefined && cached.provider === provider) {
      return cached;
    }

    const meter = api.metrics.getMeter("perennial");

    cached = {
      provider,
      taskSent: meter.createCounter(TASK_SENT_NAME, {
        unit: TASK_SENT_UNIT,
        description: TASK_SENT_DESCRIPTION,
      }),
      taskSendDuration: meter.createHistogram(TASK_SEND_DURATION_NAME, {
        unit: TASK_SEND_DURATION_UNIT,
        description: TASK_SEND_DURATION_DESCRIPTION,
        advice: { explicitBucketBoundaries: [...TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS] },
      }),
      workflowStarted: meter.createCounter(WORKFLOW_STARTED_NAME, {
        unit: WORKFLOW_STARTED_UNIT,
        description: WORKFLOW_STARTED_DESCRIPTION,
      }),
      workflowStartDuration: meter.createHistogram(WORKFLOW_START_DURATION_NAME, {
        unit: WORKFLOW_START_DURATION_UNIT,
        description: WORKFLOW_START_DURATION_DESCRIPTION,
        advice: { explicitBucketBoundaries: [...WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS] },
      }),
    };

    return cached;
  } catch {
    return undefined;
  }
}

/** Every reason of a send or a start of the app or of `attempt.app` that wrote nothing. */
type NotWrittenReason =
  | SendReason
  | KeyedSendReason
  | BatchSendReason
  | KeyedBatchSendReason
  | StartReason
  | KeyedStartReason
  | BatchStartReason
  | KeyedBatchStartReason
  | AttemptLostClaim;

type RecordedWriteOutcome =
  | { readonly kind: "SENT" | "ALREADY_SENT" | "STARTED" | "ALREADY_STARTED" | "BATCH_SENT" | "KEYED_BATCH_SENT" | "BATCH_STARTED" | "KEYED_BATCH_STARTED" | "KEY_CONFLICT" | "MAYBE_SENT" | "MAYBE_KEYED_SENT" | "MAYBE_STARTED" | "MAYBE_KEYED_STARTED" | "MAYBE_BATCH_SENT" | "MAYBE_KEYED_BATCH_SENT" | "MAYBE_BATCH_STARTED" | "MAYBE_KEYED_BATCH_STARTED" }
  | { readonly kind: "NOT_SENT" | "NOT_STARTED"; readonly reason: { readonly kind: NotWrittenReason["kind"] } };

/** The send or start outcome as data: its kind is read without marking it as looked at, so the metric of a call never
 * hides an unlooked failed outcome from the body that made the call. */
function recordedWriteOutcomeOf(outcome: object): RecordedWriteOutcome {
  const kind = kindOfMadeOutcome(outcome);

  if (kind === undefined) {
    throw new PerennialDefect("producer_metrics.recordedWriteOutcomeOf", "the outcome of a send or start was not made by makeOutcome");
  }

  // SAFETY: callers pass outcomes constructed by `writeTask`, `writeWorkflow` or their batch forms; the kind comes from
  // `makeOutcome` and `reason` is a plain field of a refused outcome.
  return { kind, reason: (outcome as { readonly reason?: unknown }).reason } as unknown as RecordedWriteOutcome;
}

function resultLabel(outcome: RecordedWriteOutcome): CallResultValue {
  switch (outcome.kind) {
    case "SENT":
    case "ALREADY_SENT":
    case "STARTED":
    case "ALREADY_STARTED":
    case "BATCH_SENT":
    case "KEYED_BATCH_SENT":
    case "BATCH_STARTED":
    case "KEYED_BATCH_STARTED":
      return SEND_OK_RESULT;
    case "KEY_CONFLICT":
      return "KEY_CONFLICT";
    case "MAYBE_SENT":
    case "MAYBE_KEYED_SENT":
    case "MAYBE_STARTED":
    case "MAYBE_KEYED_STARTED":
    case "MAYBE_BATCH_SENT":
    case "MAYBE_KEYED_BATCH_SENT":
    case "MAYBE_BATCH_STARTED":
    case "MAYBE_KEYED_BATCH_STARTED":
      return "LOST_REPLY";
    case "NOT_SENT":
    case "NOT_STARTED": {
      const reasonKind = outcome.reason.kind;

      switch (reasonKind) {
        case "RUN_LIMIT_FULL":
        case "BATCH_ITEM_RUN_LIMIT_FULL":
          return "RUN_LIMIT_FULL";
        case "DEPLOY_ERROR":
          return "DEPLOY_ERROR";
        case "TRANSIENT_ERROR":
          return "TRANSIENT_ERROR";
        case "ATTEMPT_LOST_CLAIM":
          return "ATTEMPT_LOST_CLAIM";
        case "INVALID_CALL":
        case "BATCH_ITEM_REFUSED":
          return "INVALID_CALL";
        case "BATCH_ITEM_KEY_CONFLICT":
          return "KEY_CONFLICT";
        default:
          throw new PerennialDefect("producer_metrics.reasonLabel", `no metric label for reason ${String(reasonKind satisfies never)}`);
      }
    }

    default: {
      // SAFETY: unreachable when callers pass a send or start outcome union.
      const exhaustive: never = outcome;

      throw new PerennialDefect("producer_metrics.resultLabel", `no metric label for outcome ${String(exhaustive)}`);
    }
  }
}

export function producerMetricsActive(): boolean {
  return activeMeterProvider() !== undefined;
}

/** When a send or a start began. `NOT_TIMED`: no meter provider was there, so no clock was read. */
export type ProducerTimer = { readonly kind: "STARTED"; readonly atMs: number } | { readonly kind: "NOT_TIMED" };

const NOT_TIMED: ProducerTimer = Object.freeze({ kind: "NOT_TIMED" });

export function startProducerTimer(): ProducerTimer {
  return producerMetricsActive() ? { kind: "STARTED", atMs: performance.now() } : NOT_TIMED;
}

/** Records the time since `timer`. A call that began before the program set its meter provider has no duration. */
function recordDuration(histogram: Instruments["taskSendDuration"], timer: ProducerTimer, attributes: Record<string, string>): void {
  if (timer.kind === "STARTED") {
    histogram.record(Math.max(0, (performance.now() - timer.atMs) / 1000), attributes);
  }
}

export function recordTaskSend(taskName: string, queueName: string, outcome: object, timer: ProducerTimer): void {
  const inst = instruments();

  if (inst === undefined) {
    return;
  }

  const result = resultLabel(recordedWriteOutcomeOf(outcome));

  try {
    inst.taskSent.add(1, {
      [TASK_ATTRIBUTE]: taskName,
      [QUEUE_ATTRIBUTE]: queueName,
      [RESULT_ATTRIBUTE]: result,
    });
    recordDuration(inst.taskSendDuration, timer, { [QUEUE_ATTRIBUTE]: queueName });
  } catch {
    // The user's OpenTelemetry SDK must never fail a task send.
  }
}

export function recordWorkflowStart(workflowName: string, outcome: object, timer: ProducerTimer): void {
  const inst = instruments();

  if (inst === undefined) {
    return;
  }

  const result = resultLabel(recordedWriteOutcomeOf(outcome));

  try {
    inst.workflowStarted.add(1, {
      [WORKFLOW_ATTRIBUTE]: workflowName,
      [RESULT_ATTRIBUTE]: result,
    });
    recordDuration(inst.workflowStartDuration, timer, { [WORKFLOW_ATTRIBUTE]: workflowName });
  } catch {
    // The user's OpenTelemetry SDK must never fail a workflow start.
  }
}
