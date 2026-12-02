// The send path: each send error code, the facts of the request, the resend rule, `resend`, the hidden payload,
// the suppression of sends, and a send in a worker thread with no core.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { createHorsies } from "../../../horsies/src/app.ts";
import { checkContractList, contractLookup } from "../../../horsies/src/app/contract-list.ts";
import type { SendObserver } from "../../../horsies/src/app/observers.ts";
import { NO_OP_OBSERVER } from "../../../horsies/src/app/observers.ts";
import {
  initialSuppression,
  type ProcessStart,
  type SendSuppression,
  servingSuppression,
  SuppressionState,
} from "../../../horsies/src/app/suppression.ts";
import { type KeyHorizonMicros, parseKeyHorizon } from "../../../horsies/src/config/key-horizon.ts";
import type { QueueSetup } from "../../../horsies/src/config/queues.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import type { TraceArgument } from "../../../horsies/src/native/values/records.ts";
import { sendErrorOfRaw, type RetryableSendError, type TaskSendError } from "../../../horsies/src/send/errors.ts";
import type { TaskSendOptions } from "../../../horsies/src/send/options.ts";
import { resend, type SendContext, sendTask } from "../../../horsies/src/send/send.ts";
import { AddonOutsideMainThread, ClientDefect } from "../../../horsies/src/thrown-errors.ts";
import type { RawCatalogError } from "../../../horsies/src/native/values/records.ts";
import { h } from "../../../horsies/src/wire/public.ts";
import {
  DATABASE_URL,
  fakeEnvironment,
  fakeProducer,
  fakeCoreHandle,
  type FakeProducer,
  OPTIONS_TEXT,
  PAYLOAD_KEY_HORIZON_MICROS,
  PLAIN_START,
  PREPARED,
  preparedWith,
  type ProducerScript,
  rawEnqueueFailed,
  rawKeyConflict,
  rawPayloadMismatch,
  rawPayloadTooLarge,
  rawReleaseLineRefused,
  rawValidationFailed,
  SENT_AT_MICROS,
  TASK_ID,
} from "../app/support.ts";
import { OutageTolerance } from "../../../horsies/src/config/outage-tolerance.ts";

const report = defineTask({ name: "report", input: { n: h.int() }, output: h.int() });
const unlisted = defineTask({ name: "unlisted", input: {}, output: h.null() });
const intSource = defineTask({ name: "int_source", input: {}, output: h.int() });
const upstreamOnly = defineTask({ name: "upstream_only", input: { upstream: h.taskOutcome(intSource) }, output: h.null() });
const billed = defineTask({ name: "billed", queue: "billing", input: {}, output: h.null() });

const receipt = defineTask({
  name: "receipt",
  input: {},
  output: h.null(),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 7 }),
});

const MICROSECONDS_PER_DAY = 86_400_000_000;

/** The horizon of `days` days. Throws for a count outside the bounds: a defect of the test. */
function daysHorizon(days: number): KeyHorizonMicros {
  const parsed = parseKeyHorizon(Temporal.Duration.from({ days }));

  if (!parsed.ok) {
    throw new TypeError(`daysHorizon: ${days} days is not a key horizon`);
  }

  return parsed.value;
}

/** The app's key horizon of the harness: 1 day. */
const APP_HORIZON = daysHorizon(1);

/** The sent instant of the tests: `SENT_AT_MICROS` and 999 nanoseconds, which the request cuts. */
const NOW = Temporal.Instant.fromEpochNanoseconds(SENT_AT_MICROS * 1000n + 999n);

type Harness = {
  readonly context: SendContext;
  readonly producer: FakeProducer;
  readonly pauses: number[];
};

type HarnessParts = {
  readonly script?: ProducerScript;
  readonly resend?: boolean;
  readonly suppression?: SendSuppression;
  readonly observer?: SendObserver;
  readonly queues?: QueueSetup;
  readonly contracts?: readonly object[];
};

function harness(parts: HarnessParts = {}): Harness {
  const producer = fakeProducer(parts.script);
  const pauses: number[] = [];
  const list = checkContractList(parts.contracts ?? [report, upstreamOnly], parts.queues ?? { kind: "default" });

  assert.deepEqual(list.refusals, []);

  const context: SendContext = {
    contracts: contractLookup(list.entries),
    resendOnTransientError: parts.resend ?? false,
    keyHorizon: APP_HORIZON,
    core: { kind: "addon", producer, handle: fakeCoreHandle() },
    observer: parts.observer ?? NO_OP_OBSERVER,
    suppression: new SuppressionState(parts.suppression ?? { kind: "open" }, () => undefined),
    pause: async (milliseconds) => {
      pauses.push(milliseconds);
    },
    now: () => NOW,
  };

  return { context, producer, pauses };
}

async function sendReport(
  context: SendContext,
  input: object = { n: 1 },
  options: TaskSendOptions = {},
): Promise<TaskSendError<number, string> | "sent"> {
  const sent = await sendTask<number, string>(context, report, input, options);

  return sent.ok ? "sent" : sent.error;
}

function codeOf(outcome: TaskSendError<number, string> | "sent"): string {
  return outcome === "sent" ? "sent" : outcome.code;
}

function retryable(raw: Parameters<typeof sendErrorOfRaw>[0]): RetryableSendError<number, string> {
  const error = sendErrorOfRaw(raw);

  switch (error.code) {
    case "ENQUEUE_FAILED":
    case "RELEASE_LINE_NOT_YET_ADVANCED":
      return error;
    case "RELEASE_LINE_NEWER":
    case "RELEASE_LINE_SUPERSEDED":
    case "RELEASE_LINE_MIGRATION_FAILED":
    case "IDEMPOTENCY_KEY_CONFLICT":
    case "SEND_SUPPRESSED":
    case "VALIDATION_FAILED":
    case "PAYLOAD_MISMATCH":
    case "PAYLOAD_TOO_LARGE":
    case "SEAT_RELAY_FULL":
      throw new Error(`not a retryable error: ${error.code}`);
    default: {
      const unexpected: never = error;

      throw new TypeError(`retryable: an error outside its type: ${String(unexpected)}`);
    }
  }
}

describe("a send that the core takes", () => {
  test("gives a handle of the minted task id, with one FIRST enqueue", async () => {
    const { context, producer } = harness();
    const sent = await sendTask<number, string>(context, report, { n: 1 }, {});

    assert.equal(sent.ok ? sent.value.taskId : "", TASK_ID);
    assert.deepEqual(
      producer.enqueues.map((call) => call.sendKind),
      ["FIRST"],
    );
  });

  test("the prepare facts: the task name, the retention choice, the deadline and the input's UTF-8 bytes", async () => {
    const { context, producer } = harness();
    const goodUntil = Temporal.Instant.fromEpochNanoseconds(SENT_AT_MICROS * 1000n + 60_000_000_999n);

    await sendReport(context, { n: 1 }, { goodUntil, retention: { kind: "period", days: 7 } });
    assert.deepEqual(producer.prepares, [
      {
        taskName: "report",
        facts: {
          retention: { kind: "days", days: 7 },
          deadline: { kind: "until", epochMicros: SENT_AT_MICROS + 60_000_000n },
          inputBytes: 7,
        },
      },
    ]);
  });

  test("the request: the default queue route and its priority 100, the prepared facts, the input text, the cut sent instant", async () => {
    const { context, producer } = harness();

    await sendReport(context, { n: 1 }, { idempotencyKey: "key-1", delaySeconds: 30 });
    assert.deepEqual(producer.enqueues[0]?.request, {
      taskId: TASK_ID,
      taskName: "report",
      queueName: "default",
      priority: 100,
      inputJson: '{"n":1}',
      sentAtMicros: SENT_AT_MICROS,
      deadline: { kind: "noDeadline" },
      delay: { kind: "seconds", seconds: 30 },
      taskOptions: { kind: "text", text: OPTIONS_TEXT },
      idempotencyKey: { kind: "keyed", key: "key-1", horizonMicros: MICROSECONDS_PER_DAY },
      retention: PREPARED.kind === "prepared" ? PREPARED.retention : { kind: "forever" },
    });
  });

  test("a custom queue gives its name, and the priority that the core's accepted config holds for it", async () => {
    const queues: QueueSetup = {
      kind: "custom",
      queues: new Map([["billing", { name: "billing", maxConcurrency: { kind: "coreDefault" } }]]),
    };

    const { context, producer } = harness({
      queues,
      contracts: [billed],
      script: { prepared: [preparedWith({ kind: "configured", priority: 7 })] },
    });

    const sent = await sendTask(context, billed, {}, {});

    assert.equal(sent.ok, true);
    assert.deepEqual(
      [producer.enqueues[0]?.request.queueName, producer.enqueues[0]?.request.priority],
      ["billing", 7],
    );
  });

  test("the observer wraps the enqueue: it gets the facts, and its carrier goes to the core", async () => {
    const carrier: TraceArgument = { kind: "carrier", carrier: { traceparent: "00-a-b-01" }, traceIdHex: "a".repeat(32) };
    const observed: object[] = [];

    const observer: SendObserver = {
      observeSend: async (facts, run) => {
        observed.push(facts);

        return run(carrier);
      },
      activeCarrier: () => carrier,
    };

    const { context, producer } = harness({ observer });

    await sendReport(context);
    assert.deepEqual(observed, [{ taskName: "report", queueName: "default", taskId: TASK_ID }]);
    assert.equal(producer.enqueues[0]?.trace, carrier);
  });
});

describe("the send error codes", () => {
  test("SEND_SUPPRESSED, with no prepare and no enqueue", async () => {
    const { context, producer } = harness({ suppression: { kind: "suppressed", reason: "checkCommand" } });

    assert.equal(codeOf(await sendReport(context)), "SEND_SUPPRESSED");
    assert.deepEqual([producer.prepares.length, producer.enqueues.length], [0, 0]);
  });

  test("VALIDATION_FAILED for a contract that the app does not list, with the precondition cause", async () => {
    const { context, producer } = harness();
    const sent = await sendTask(context, unlisted, {}, {});
    const error = sent.ok ? undefined : sent.error;

    assert.equal(error?.code, "VALIDATION_FAILED");
    assert.deepEqual(error?.code === "VALIDATION_FAILED" ? [error.cause.kind, "failure" in error.cause ? error.cause.failure : ""] : [], [
      "coreFailure",
      "preconditionFailed",
    ]);
    assert.equal(producer.enqueues.length, 0);
  });

  test("VALIDATION_FAILED for a refused option, with a rule cause and no prepare", async () => {
    const { context, producer } = harness();
    const error = await sendReport(context, { n: 1 }, { delaySeconds: -1 });

    assert.equal(codeOf(error), "VALIDATION_FAILED");
    assert.equal(error !== "sent" && error.code === "VALIDATION_FAILED" ? error.cause.kind : "", "ruleRefused");
    assert.equal(producer.prepares.length, 0);
  });

  test("VALIDATION_FAILED for an input that does not fit the contract", async () => {
    const { context, producer } = harness();

    assert.equal(codeOf(await sendReport(context, { n: "one" })), "VALIDATION_FAILED");
    assert.equal(codeOf(await sendReport(context, { n: 1, extra: true })), "VALIDATION_FAILED");
    assert.equal(codeOf(await sendReport(context, {})), "VALIDATION_FAILED");
    assert.equal(producer.prepares.length, 0);
  });

  test("VALIDATION_FAILED for a task with a required h.taskOutcome parameter", async () => {
    const { context, producer } = harness();
    const sent = await sendTask(context, upstreamOnly, {}, {});

    assert.equal(sent.ok ? "sent" : sent.error.code, "VALIDATION_FAILED");
    assert.equal(sent.ok ? false : sent.error.message.includes("upstream"), true);
    assert.equal(producer.prepares.length, 0);
  });

  test("VALIDATION_FAILED from the core's prepare step (a retention period that the app does not register)", async () => {
    const { context, producer } = harness({ script: { prepared: [{ kind: "refused", error: rawValidationFailed("not registered") }] } });

    assert.equal(codeOf(await sendReport(context, { n: 1 }, { retention: { kind: "period", days: 9 } })), "VALIDATION_FAILED");
    assert.equal(producer.enqueues.length, 0);
  });

  test("PAYLOAD_TOO_LARGE from the core's prepare step, with no enqueue", async () => {
    const { context, producer } = harness({ script: { prepared: [{ kind: "refused", error: rawPayloadTooLarge() }] } });
    const error = await sendReport(context);

    assert.equal(codeOf(error), "PAYLOAD_TOO_LARGE");
    assert.deepEqual(
      error !== "sent" && error.code === "PAYLOAD_TOO_LARGE" ? [error.sizeBytes, error.limitBytes] : [],
      [2_000_000n, 1_000_000n],
    );
    assert.equal(producer.enqueues.length, 0);
  });

  test("ENQUEUE_FAILED from the enqueue, with its task id and flag", async () => {
    const { context } = harness({ script: { enqueued: [{ kind: "failed", error: rawEnqueueFailed("report", false) }] } });
    const error = await sendReport(context);

    assert.deepEqual(error !== "sent" && error.code === "ENQUEUE_FAILED" ? [error.taskId, error.retryable] : [], [TASK_ID, false]);
  });

  test("PAYLOAD_MISMATCH from the enqueue", async () => {
    const { context } = harness({ script: { enqueued: [{ kind: "failed", error: rawPayloadMismatch("report") }] } });

    assert.equal(codeOf(await sendReport(context)), "PAYLOAD_MISMATCH");
  });

  test("IDEMPOTENCY_KEY_CONFLICT from the enqueue, with the owner's task id, not retryable", async () => {
    const { context } = harness({ script: { enqueued: [{ kind: "failed", error: rawKeyConflict("report") }] } });
    const error = await sendReport(context, { n: 1 }, { idempotencyKey: "key-1" });

    assert.equal(error !== "sent" && error.code === "IDEMPOTENCY_KEY_CONFLICT" ? error.ownerTaskId : "", "0190a5b2-7c3d-7e4f-8a9b-0c1d2e3f4a5c");
    assert.equal(error !== "sent" && error.code === "IDEMPOTENCY_KEY_CONFLICT" ? error.retryable : true, false);
    assert.equal(error !== "sent" ? JSON.stringify(error).includes("payload") : true, false);
    assert.equal(error !== "sent" ? JSON.stringify(error).includes('"retryable":false') : false, true);
  });

  test("RELEASE_LINE_NEWER from the enqueue: not retryable, with the task id, the stored line and the own line", async () => {
    const { context } = harness({
      script: { enqueued: [{ kind: "failed", error: rawReleaseLineRefused("report", "TaskSendReleaseLineNewer") }] },
    });

    const error = await sendReport(context);

    assert.deepEqual(
      error !== "sent" && error.kind === "releaseLineNewer"
        ? [error.code, error.retryable, error.taskId, error.stored, error.ownLine, error.payload.taskName]
        : [],
      ["RELEASE_LINE_NEWER", false, TASK_ID, "Settled(3)", 2, "report"],
    );
    assert.deepEqual(error !== "sent" ? Object.keys(error) : [], ["kind", "code", "retryable", "taskId", "stored", "ownLine"]);
  });

  test("RELEASE_LINE_SUPERSEDED from the enqueue: not retryable, with the task id, the own line and the target line", async () => {
    const { context } = harness({
      script: { enqueued: [{ kind: "failed", error: rawReleaseLineRefused("report", "TaskSendReleaseLineSuperseded") }] },
    });

    const error = await sendReport(context);

    assert.deepEqual(
      error !== "sent" && error.kind === "releaseLineSuperseded"
        ? [error.code, error.retryable, error.taskId, error.ownLine, error.toLine, error.payload.taskName]
        : [],
      ["RELEASE_LINE_SUPERSEDED", false, TASK_ID, 2, 3, "report"],
    );
    assert.deepEqual(error !== "sent" ? Object.keys(error) : [], ["kind", "code", "retryable", "taskId", "ownLine", "toLine"]);
  });

  test("RELEASE_LINE_NOT_YET_ADVANCED from the enqueue: retryable, with the task id, the stored line and the own line", async () => {
    const { context } = harness({
      script: { enqueued: [{ kind: "failed", error: rawReleaseLineRefused("report", "TaskSendReleaseLineNotYetAdvanced") }] },
    });

    const error = await sendReport(context);

    assert.deepEqual(
      error !== "sent" && error.kind === "releaseLineNotYetAdvanced"
        ? [error.code, error.retryable, error.taskId, error.stored, error.ownLine, error.payload.taskName]
        : [],
      ["RELEASE_LINE_NOT_YET_ADVANCED", true, TASK_ID, "Settled(3)", 2, "report"],
    );
    assert.deepEqual(error !== "sent" ? Object.keys(error) : [], ["kind", "code", "retryable", "taskId", "stored", "ownLine"]);
  });

  test("a release line outside 1 to 65535 is a defect of the bridge that names the slot, never a clamp", () => {
    const raw = rawReleaseLineRefused("report", "TaskSendReleaseLineNewer");

    const withLine = (line: bigint): Parameters<typeof sendErrorOfRaw>[0] => ({
      ...raw,
      slots: raw.slots.map((slot) => (slot.name === "own_line" ? { name: slot.name, value: { kind: "integer", value: line } as const } : slot)),
    });

    const lineOf = (line: bigint): unknown => {
      const error = sendErrorOfRaw(withLine(line));

      return error.kind === "releaseLineNewer" ? error.ownLine : error.kind;
    };

    assert.deepEqual([lineOf(1n), lineOf(65_535n)], [1, 65_535]);

    for (const outside of [0n, 65_536n, -1n, 2n ** 64n]) {
      assert.throws(() => lineOf(outside), /releaseLineOfNative: own_line is -?\d+, outside the release lines 1 to 65535/u);
    }
  });

  test("the payload of an error is not in JSON.stringify of the error", async () => {
    const { context } = harness({ script: { enqueued: [{ kind: "failed", error: rawEnqueueFailed("report", true) }] } });
    const error = await sendReport(context);
    const text = JSON.stringify(error);

    assert.equal(text.includes("payload"), false);
    assert.equal(text.includes('\\"n\\":1'), false);
    assert.equal(text.includes("key-1"), false);
    assert.equal(error !== "sent" && error.code === "ENQUEUE_FAILED" ? error.payload.inputJson : "", '{"n":1}');
  });
});

describe("the resend rule", () => {
  const transient = { kind: "failed", error: rawEnqueueFailed("report", true) } as const;
  const final = { kind: "failed", error: rawEnqueueFailed("report", false) } as const;

  test("off: a retryable ENQUEUE_FAILED is given after one enqueue", async () => {
    const { context, producer, pauses } = harness({ script: { enqueued: [transient] } });

    assert.equal(codeOf(await sendReport(context)), "ENQUEUE_FAILED");
    assert.deepEqual([producer.enqueues.length, pauses], [1, []]);
  });

  test("on, with 0 resends: the first enqueue succeeds", async () => {
    const { context, producer, pauses } = harness({ resend: true });

    assert.equal(codeOf(await sendReport(context)), "sent");
    assert.deepEqual([producer.enqueues.length, pauses], [1, []]);
  });

  test("on, with 1 resend: REPEAT after 200 ms, then the handle", async () => {
    const { context, producer, pauses } = harness({ resend: true, script: { enqueued: [transient, { kind: "enqueued", taskId: TASK_ID }] } });

    assert.equal(codeOf(await sendReport(context)), "sent");
    assert.deepEqual(
      producer.enqueues.map((call) => call.sendKind),
      ["FIRST", "REPEAT"],
    );
    assert.deepEqual(pauses, [200]);
    assert.equal(producer.enqueues[1]?.request, producer.enqueues[0]?.request);
  });

  test("on, with 3 resends: the error after 4 enqueues and waits of 200, 400 and 800 ms", async () => {
    const { context, producer, pauses } = harness({ resend: true, script: { enqueued: [transient] } });

    assert.equal(codeOf(await sendReport(context)), "ENQUEUE_FAILED");
    assert.deepEqual(
      producer.enqueues.map((call) => call.sendKind),
      ["FIRST", "REPEAT", "REPEAT", "REPEAT"],
    );
    assert.deepEqual(pauses, [200, 400, 800]);
  });

  test("on: an ENQUEUE_FAILED that is not retryable is not sent again", async () => {
    const { context, producer } = harness({ resend: true, script: { enqueued: [final] } });

    assert.equal(codeOf(await sendReport(context)), "ENQUEUE_FAILED");
    assert.equal(producer.enqueues.length, 1);
  });

  test("on: a refusal of the release line is not sent again, RELEASE_LINE_NOT_YET_ADVANCED included", async () => {
    for (const className of ["TaskSendReleaseLineNewer", "TaskSendReleaseLineSuperseded", "TaskSendReleaseLineNotYetAdvanced"] as const) {
      const { context, producer, pauses } = harness({
        resend: true,
        script: { enqueued: [{ kind: "failed", error: rawReleaseLineRefused("report", className) }] },
      });

      assert.notEqual(codeOf(await sendReport(context)), "sent", className);
      assert.deepEqual([producer.enqueues.length, pauses], [1, []], className);
    }
  });

  test("on: an IDEMPOTENCY_KEY_CONFLICT is not sent again", async () => {
    const { context, producer, pauses } = harness({
      resend: true,
      script: { enqueued: [{ kind: "failed", error: rawKeyConflict("report") }] },
    });

    assert.equal(codeOf(await sendReport(context, { n: 1 }, { idempotencyKey: "key-1" })), "IDEMPOTENCY_KEY_CONFLICT");
    assert.deepEqual([producer.enqueues.length, pauses], [1, []]);
  });
});

describe("the key horizon of a send", () => {
  /** The key of the one enqueue of a send of `contract` with `options`. */
  async function sentKey(contract: object, options: TaskSendOptions): Promise<unknown> {
    const { context, producer } = harness({ contracts: [report, receipt] });
    const sent = await sendTask(context, contract, {}, options);

    assert.equal(sent.ok, true);

    return producer.enqueues[0]?.request.idempotencyKey;
  }

  test("an unkeyed send carries no key", async () => {
    assert.deepEqual(await sentKey(receipt, {}), { kind: "unkeyed" });
  });

  test("a key of a task that declares no horizon carries the app's horizon", async () => {
    const { context, producer } = harness();

    await sendReport(context, { n: 1 }, { idempotencyKey: "key-1" });
    assert.deepEqual(producer.enqueues[0]?.request.idempotencyKey, {
      kind: "keyed",
      key: "key-1",
      horizonMicros: MICROSECONDS_PER_DAY,
    });
  });

  test("a key of a task that declares a horizon carries the task's horizon", async () => {
    assert.deepEqual(await sentKey(receipt, { idempotencyKey: "receipt:42" }), {
      kind: "keyed",
      key: "receipt:42",
      horizonMicros: 7 * MICROSECONDS_PER_DAY,
    });
  });

  test("a key with its own horizon carries it, in place of the task's and the app's", async () => {
    const options: TaskSendOptions = { idempotencyKey: { key: "receipt:42", horizon: Temporal.Duration.from({ hours: 3 }) } };

    assert.deepEqual(await sentKey(receipt, options), {
      kind: "keyed",
      key: "receipt:42",
      horizonMicros: 3 * 3_600_000_000,
    });
  });

  test("a key horizon outside its bounds is VALIDATION_FAILED, with no prepare and no enqueue", async () => {
    const { context, producer } = harness();
    const options: TaskSendOptions = { idempotencyKey: { key: "key-1", horizon: Temporal.Duration.from({ days: 1826 }) } };
    const outcome = await sendReport(context, { n: 1 }, options);

    assert.equal(codeOf(outcome), "VALIDATION_FAILED");
    assert.match(outcome === "sent" ? "" : outcome.message, /idempotencyKey: horizon: a key horizon is from 1 microsecond to 1825 days/);
    assert.deepEqual([producer.prepares.length, producer.enqueues.length], [0, 0]);
  });
});

describe("resend", () => {
  test("of ENQUEUE_FAILED: one REPEAT enqueue of the payload, under the same task id", async () => {
    const { context, producer } = harness();
    const retried = await resend(context, retryable(rawEnqueueFailed("report", true)));

    assert.equal(retried.ok ? retried.value.taskId : "", TASK_ID);
    assert.deepEqual(producer.enqueues[0]?.sendKind, "REPEAT");
    assert.deepEqual(producer.enqueues[0]?.request, {
      taskId: TASK_ID,
      taskName: "report",
      queueName: "default",
      priority: 100,
      inputJson: '{"n":1}',
      sentAtMicros: SENT_AT_MICROS,
      deadline: { kind: "until", epochMicros: SENT_AT_MICROS + 60_000_000n },
      delay: { kind: "seconds", seconds: 30 },
      taskOptions: { kind: "text", text: OPTIONS_TEXT },
      idempotencyKey: { kind: "keyed", key: "key-1", horizonMicros: Number(PAYLOAD_KEY_HORIZON_MICROS) },
      retention: { kind: "forever" },
    });
    assert.equal(producer.prepares.length, 0);
  });

  test("of RELEASE_LINE_NOT_YET_ADVANCED: one REPEAT enqueue of the payload, under the same task id", async () => {
    const { context, producer } = harness();
    const retried = await resend(context, retryable(rawReleaseLineRefused("report", "TaskSendReleaseLineNotYetAdvanced")));

    assert.equal(retried.ok ? retried.value.taskId : "", TASK_ID);
    assert.deepEqual(
      producer.enqueues.map((call) => [call.sendKind, call.request.taskId, call.request.inputJson]),
      [["REPEAT", TASK_ID, '{"n":1}']],
    );
    assert.equal(producer.prepares.length, 0);
  });

  for (const [code, className] of [
    ["RELEASE_LINE_NEWER", "TaskSendReleaseLineNewer"],
    ["RELEASE_LINE_SUPERSEDED", "TaskSendReleaseLineSuperseded"],
  ] as const) {
    test(`of ${code} (not retryable): VALIDATION_FAILED that names the code, and no enqueue`, async () => {
      const { context, producer } = harness();
      const advanced = sendErrorOfRaw(rawReleaseLineRefused("report", className));
      // SAFETY: a JavaScript caller can pass an error that the type of resend refuses.
      const retried = await resend(context, advanced as unknown as RetryableSendError<number, string>);

      assert.equal(retried.ok ? "" : retried.error.code, "VALIDATION_FAILED");
      assert.equal(
        retried.ok ? "" : retried.error.message,
        `resend takes ENQUEUE_FAILED and RELEASE_LINE_NOT_YET_ADVANCED only; ${code} is not retryable`,
      );
      assert.deepEqual(producer.enqueues, []);
  });
  }

  test("of a payload with a key and no key horizon: a ClientDefect, and no enqueue", async () => {
    const { context, producer } = harness();
    const raw = rawEnqueueFailed("report", true);

    const withoutHorizon: RawCatalogError = {
      ...raw,
      slots: raw.slots.map((slot) =>
        slot.value.kind === "sendPayload"
          ? {
              ...slot,
              value: {
                kind: "sendPayload",
                fields: slot.value.fields.map((field) =>
                  field.name === "idempotency_key_horizon_micros" ? { ...field, value: { kind: "absent" } } : field,
                ),
              },
            }
          : slot,
      ),
    };

    await assert.rejects(resend(context, retryable(withoutHorizon)), ClientDefect);
    assert.deepEqual(producer.enqueues, []);
  });

  test("of IDEMPOTENCY_KEY_CONFLICT (not retryable): VALIDATION_FAILED, and no enqueue", async () => {
    const { context, producer } = harness();
    const conflict = sendErrorOfRaw(rawKeyConflict("report"));
    // SAFETY: a JavaScript caller can pass an error that the type of resend refuses.
    const retried = await resend(context, conflict as unknown as RetryableSendError<number, string>);

    assert.equal(retried.ok ? "" : retried.error.code, "VALIDATION_FAILED");
    assert.equal(
      retried.ok ? "" : retried.error.message,
      "resend takes ENQUEUE_FAILED and RELEASE_LINE_NOT_YET_ADVANCED only; IDEMPOTENCY_KEY_CONFLICT is not retryable",
    );
    assert.deepEqual(producer.enqueues, []);
  });

  test("of PAYLOAD_MISMATCH (not retryable): VALIDATION_FAILED that names the code, and no enqueue", async () => {
    const { context, producer } = harness();
    const mismatch = sendErrorOfRaw(rawPayloadMismatch("report"));
    // SAFETY: a JavaScript caller can pass an error that the type of resend refuses.
    const retried = await resend(context, mismatch as unknown as RetryableSendError<number, string>);

    assert.equal(retried.ok ? "" : retried.error.code, "VALIDATION_FAILED");
    assert.equal(
      retried.ok ? "" : retried.error.message,
      "resend takes ENQUEUE_FAILED and RELEASE_LINE_NOT_YET_ADVANCED only; PAYLOAD_MISMATCH is not retryable",
    );
    assert.deepEqual(producer.enqueues, []);
  });

  test("of an error of another app instance whose task this app lists", async () => {
    const first = harness({ script: { enqueued: [{ kind: "failed", error: rawEnqueueFailed("report", true) }] } });
    const second = harness();
    const error = await sendReport(first.context);

    assert.equal(codeOf(error), "ENQUEUE_FAILED");

    const retried =
      error !== "sent" && error.code === "ENQUEUE_FAILED" ? await resend(second.context, error) : undefined;

    assert.equal(retried?.ok, true);
    assert.deepEqual(
      second.producer.enqueues.map((call) => call.sendKind),
      ["REPEAT"],
    );
  });

  test("of an error whose task this app does not list: VALIDATION_FAILED and no enqueue", async () => {
    const { context, producer } = harness();
    const retried = await resend(context, retryable(rawEnqueueFailed("not_listed", true)));

    assert.equal(retried.ok ? "sent" : retried.error.code, "VALIDATION_FAILED");
    assert.equal(producer.enqueues.length, 0);
  });

  test("with sends suppressed: SEND_SUPPRESSED and no enqueue", async () => {
    const { context, producer } = harness({ suppression: { kind: "suppressed", reason: "environment" } });
    const retried = await resend(context, retryable(rawEnqueueFailed("report", true)));

    assert.equal(retried.ok ? "sent" : retried.error.code, "SEND_SUPPRESSED");
    assert.equal(producer.enqueues.length, 0);
  });
});

describe("the suppression of sends", () => {
  async function sendInProcess(start: ProcessStart, variables: Readonly<Record<string, string>> = {}): Promise<string> {
    const environment = fakeEnvironment({ start, variables });
    const created = createHorsies({ database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tasks: [report] }, environment);

    if (!created.ok) {
      throw new Error("the app is refused");
    }

    const sent = await created.value.send(report, { n: 1 });

    return sent.ok ? "sent" : sent.error.code;
  }

  test("a task child before it serves (--horsies-child)", async () => {
    assert.equal(await sendInProcess({ ...PLAIN_START, argumentAfterScript: "--horsies-child" }), "SEND_SUPPRESSED");
  });

  test("a seat isolate before it serves", async () => {
    assert.equal(await sendInProcess({ ...PLAIN_START, seatIsolate: true }), "SEND_SUPPRESSED");
  });

  test("the check command", async () => {
    assert.equal(await sendInProcess({ ...PLAIN_START, argumentAfterScript: "check" }), "SEND_SUPPRESSED");
  });

  test("the scheduler before it serves", async () => {
    assert.equal(await sendInProcess({ ...PLAIN_START, argumentAfterScript: "scheduler" }), "SEND_SUPPRESSED");
    assert.deepEqual(initialSuppression({ ...PLAIN_START, argumentAfterScript: "scheduler" }), {
      kind: "suppressed",
      reason: "schedulerBeforeServe",
    });
  });

  test("HORSIES_SUPPRESS_SENDS=1, with whitespace around it, suppresses; another value does not", async () => {
    assert.equal(await sendInProcess(PLAIN_START, { HORSIES_SUPPRESS_SENDS: "1" }), "SEND_SUPPRESSED");
    assert.equal(await sendInProcess(PLAIN_START, { HORSIES_SUPPRESS_SENDS: " 1\n" }), "SEND_SUPPRESSED");
    assert.equal(await sendInProcess(PLAIN_START, { HORSIES_SUPPRESS_SENDS: "0" }), "sent");
  });

  test("HORSIES_SUPPRESS_SENDS is read at each send: set after Horsies.create, it suppresses", async () => {
    const variables: Record<string, string> = {};
    const created = createHorsies({ database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tasks: [report] }, fakeEnvironment({ variables }));

    if (!created.ok) {
      throw new Error("the app is refused");
    }

    const before = await created.value.send(report, { n: 1 });

    variables["HORSIES_SUPPRESS_SENDS"] = "1";

    const after = await created.value.send(report, { n: 1 });

    assert.equal(before.ok, true);
    assert.equal(after.ok ? "" : after.error.code, "SEND_SUPPRESSED");
  });

  test("a plain process sends", async () => {
    assert.equal(await sendInProcess(PLAIN_START), "sent");
  });

  test("the start of serving opens a task child, a seat and the scheduler, not the check command or the variable", () => {
    const opened = (start: ProcessStart): SendSuppression => {
      const state = new SuppressionState(initialSuppression(start), () => undefined);

      state.startServing();

      return state.current();
    };

    assert.deepEqual(opened({ ...PLAIN_START, argumentAfterScript: "--horsies-child" }), { kind: "open" });
    assert.deepEqual(opened({ ...PLAIN_START, seatIsolate: true }), { kind: "open" });
    assert.deepEqual(opened({ ...PLAIN_START, argumentAfterScript: "scheduler" }), { kind: "open" });
    assert.deepEqual(opened({ ...PLAIN_START, argumentAfterScript: "check" }), { kind: "suppressed", reason: "checkCommand" });
    assert.deepEqual(servingSuppression({ kind: "open" }), { kind: "open" });
  });
});

describe("a send in a worker thread with no core", () => {
  test("throws AddonOutsideMainThread", async () => {
    const created = createHorsies({ database: { databaseUrl: DATABASE_URL }, databaseOutageTolerance: OutageTolerance.none(), idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }), tasks: [report] }, fakeEnvironment({ mainThread: false }));

    if (!created.ok) {
      throw new Error("the app is refused");
    }

    await assert.rejects(created.value.send(report, { n: 1 }), AddonOutsideMainThread);
  });
});
