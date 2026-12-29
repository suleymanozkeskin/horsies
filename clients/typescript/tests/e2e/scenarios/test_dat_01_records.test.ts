// Scenario DAT-01: records cross every edge unchanged and a value over the limit is refused.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import {
  NEAR_LIMIT_MARGIN_BYTES,
  STORED_VALUE_LIMIT_BYTES,
  program,
  type Address,
  type Contact,
  type Customer,
  type DataRejectedData,
  type EchoIn,
  type EchoOut,
  type ImportIn,
  type Violation,
} from "./programs/records.ts";

const RUN_BOUND = H.Duration.seconds(60);
/** How long a run of this scenario may take on a loaded machine (eleven steps in a row for the longest). */

const LIMIT = STORED_VALUE_LIMIT_BYTES;
const STORED_TEXT_OVERHEAD = 3;
/** A str of n ASCII characters is stored as n + 3 bytes: the one-byte codec header that the stored form starts with
 * (`encode_stored_bytes` in the core: the limit counts stored bytes) and the two JSON quotes. */

function instant(
  year: number,
  month: number,
  day: number,
  hour: number,
  minute: number,
  second: number,
  microsecond: number,
): H.Instant {
  const ms = Date.UTC(year, month - 1, day, hour, minute, second);

  return H.Instant.fromEpochMicroseconds(BigInt(ms) * 1000n + BigInt(microsecond));
}

// The specification: the inputs, written as literals, and the outputs that the specified steps give.

const JOINED = instant(2026, 3, 1, 8, 15, 30, 654_321);
const SEEN_AT = instant(2026, 12, 18, 9, 30, 0, 0);
const ECHO_TEXT = "Zo\u00eb \"Zed\" \u{1f40e}\n\\";
const CHECKED_AT = instant(2026, 12, 18, 11, 45, 30, 123_456);

function addDecimal(left: string, right: string): string {
  const parse = (text: string): { readonly negative: boolean; readonly digits: bigint; readonly scale: number } => {
    const negative = text.startsWith("-");
    const unsigned = text.startsWith("+") || negative ? text.slice(1) : text;
    const dot = unsigned.indexOf(".");
    const whole = dot === -1 ? unsigned : unsigned.slice(0, dot);
    const fraction = dot === -1 ? "" : unsigned.slice(dot + 1);

    return {
      negative,
      digits: BigInt(`${whole.length === 0 ? "0" : whole}${fraction}`),
      scale: fraction.length,
    };
  };

  const leftValue = parse(left);
  const rightValue = parse(right);
  const scale = Math.max(leftValue.scale, rightValue.scale);

  const align = (value: { readonly digits: bigint; readonly scale: number }): bigint =>
    value.digits * 10n ** BigInt(scale - value.scale);

  const sum = (leftValue.negative ? -align(leftValue) : align(leftValue))
    + (rightValue.negative ? -align(rightValue) : align(rightValue));

  const negative = sum < 0n;
  const magnitude = negative ? -sum : sum;
  const digits = magnitude.toString().padStart(scale + 1, "0");
  const whole = scale === 0 ? digits : digits.slice(0, digits.length - scale);
  const fraction = scale === 0 ? "" : digits.slice(digits.length - scale);

  return `${negative ? "-" : ""}${whole}${fraction.length === 0 ? "" : `.${fraction}`}`;
}

const FULL: Customer = {
  customerId: "11111111-2222-3333-4444-555555555555",
  name: "Zo\u00eb \"Zed\" \u00dcnal \u{1f40e}\n\t\\",
  age: 41,
  balance: "1234.50",
  credit: 7.25,
  active: true,
  tier: "gold",
  rank: 2,
  joined: JOINED,
  birthday: { year: 1985, month: 7, day: 14 },
  callWindow: { hour: 9, minute: 30, second: 15, microsecond: 250_000 },
  grace: 7_200_000_007,
  avatar: Uint8Array.from([0, 1, 2, 254, 255]),
  tags: ["vip", "east"],
  scores: [9, 3, 5],
  labels: ["a", "b"],
  attributes: new Map([["visits", 3], ["refunds", 0]]),
  addresses: [
    { street: "1 Main St", city: "Springfield", postcode: "12345" },
    { street: "9 Side Rd", city: "Shelbyville", postcode: "00000" },
  ] satisfies Address[],
  contact: { email: "zed@example.test", phone: "+49 30 1234", verified: false, labels: ["x"] } satisfies Contact,
  history: [{ at: JOINED, channel: "phone", note: "called" }],
  nickname: "Zed",
  notes: "n1",
  limitOverride: 5000,
};

const SPARSE: Customer = {
  customerId: "99999999-8888-7777-6666-555555555555",
  name: "plain",
  age: 30,
  balance: "0",
  credit: 0,
  active: false,
  tier: "silver",
  rank: 1,
  joined: JOINED,
  birthday: { year: 1995, month: 1, day: 31 },
  callWindow: { hour: 0, minute: 0, second: 0, microsecond: 0 },
  grace: 0,
  avatar: new Uint8Array(),
  tags: [],
  scores: [],
  labels: [],
  attributes: new Map(),
  addresses: [{ street: "2 Elm", city: "Capital City", postcode: "00000" }],
  contact: { email: "s@example.test", phone: undefined, verified: false, labels: [] },
  history: [],
  nickname: undefined,
  notes: "",
  limitOverride: undefined,
};

const ECHO_IN: EchoIn = {
  number: -(2 ** 40),
  ratio: 7,
  text: ECHO_TEXT,
  flag: true,
  numbers: [3, 1, 2],
  table: new Map([["a", 1], ["b", -2]]),
  pair: [5, 1, 4],
  unique: ["ab", "cd"],
  contact: { email: "e@example.test", phone: undefined, verified: false, labels: [] },
  customerFull: FULL,
  customerSparse: SPARSE,
};

const IMPORT_IN: ImportIn = { echo: ECHO_IN, reject: { customer: FULL } };

/** The customer after the step age_customer, written out: one year older, ten cents more, a day later, an hour of
 * grace more, the tag `seen`, one more interaction, and the note `aged` appended. */
function aged(customer: Customer, changes: Partial<Customer> = {}): Customer {
  return {
    ...customer,
    age: customer.age + 1,
    balance: addDecimal(customer.balance, "0.10"),
    joined: H.Instant.fromEpochMicroseconds(customer.joined.epochMicroseconds + 86_400_000_000n),
    grace: customer.grace + 3_600_000_000,
    tags: [...customer.tags, "seen"],
    history: [...customer.history, { at: SEEN_AT, channel: "mail" as const, note: "" }],
    notes: `${customer.notes}aged`,
    ...changes,
  };
}

const EXPECTED_ECHO: EchoOut = {
  number: -(2 ** 41),
  ratio: 3.5,
  text: `${ECHO_TEXT}!`,
  flag: false,
  numbers: [2, 1, 3],
  table: new Map([["a", 2], ["b", -1]]),
  pair: [1, 4, 5],
  unique: ["AB", "CD"],
  contact: { email: "e@example.test", phone: undefined, verified: true, labels: ["seen"] },
  customerFull: aged(FULL),
  customerSparse: aged(SPARSE),
};

const EXPECTED_REJECTION_DATA: DataRejectedData = {
  customerId: FULL.customerId,
  tier: "gold",
  violations: [
    { field: "balance", limit: "1000.50", seenAt: CHECKED_AT },
    { field: "age", limit: "41", seenAt: CHECKED_AT },
  ] satisfies Violation[],
  context: new Map([["scores", [9, 3, 5]], ["empty", []]]),
  contact: FULL.contact,
  checkedAt: CHECKED_AT,
};

const EXPECTED_REJECTION = { kind: "DATA_REJECTED" as const, ...EXPECTED_REJECTION_DATA };
const EXPECTED_REPORT = { echoed: EXPECTED_ECHO, rejection: EXPECTED_REJECTION_DATA };

/** A text of `size` ASCII characters (`size` bytes) that differs at every offset, so truncation, repetition or a swap
 * changes it. */
function blobOf(size: number): string {
  const parts: string[] = [];

  for (let offset = 0; offset < size; offset += 8) {
    parts.push(offset.toString(16).padStart(8, "0"));
  }

  return parts.join("").slice(0, size);
}

const NEAR_LIMIT_BLOB = blobOf(LIMIT - NEAR_LIMIT_MARGIN_BYTES);

function isInstantLike(value: unknown): value is H.Instant {
  return typeof value === "object"
    && value !== null
    && "epochMicroseconds" in value
    && typeof (value as { readonly epochMicroseconds?: unknown }).epochMicroseconds === "bigint";
}

function runtimeKind(value: unknown): string {
  if (value === undefined) {
    return "undefined";
  }

  if (value === null) {
    return "null";
  }

  if (Array.isArray(value)) {
    return "array";
  }

  if (value instanceof Uint8Array) {
    return "Uint8Array";
  }

  if (value instanceof Map) {
    return "Map";
  }

  if (isInstantLike(value)) {
    return "Instant";
  }

  return typeof value;
}

function valuesEqual(read: unknown, expected: unknown): boolean {
  if (isInstantLike(read) || isInstantLike(expected)) {
    return isInstantLike(read)
      && isInstantLike(expected)
      && read.epochMicroseconds === expected.epochMicroseconds;
  }

  if (read instanceof Uint8Array || expected instanceof Uint8Array) {
    return read instanceof Uint8Array
      && expected instanceof Uint8Array
      && read.length === expected.length
      && read.every((byte, index) => byte === expected[index]);
  }

  if (read instanceof Map || expected instanceof Map) {
    if (!(read instanceof Map) || !(expected instanceof Map) || read.size !== expected.size) {
      return false;
    }

    for (const [key, value] of expected) {
      if (!read.has(key) || !typesEqual(read.get(key), value)) {
        return false;
      }
    }

    return true;
  }

  if (Array.isArray(read) || Array.isArray(expected)) {
    return Array.isArray(read)
      && Array.isArray(expected)
      && read.length === expected.length
      && read.every((item, index) => typesEqual(item, expected[index]));
  }

  if (read !== null && typeof read === "object" && expected !== null && typeof expected === "object") {
    const left = read as Record<string, unknown>;
    const right = expected as Record<string, unknown>;

    const keys = new Set([
      ...Object.keys(left).filter((key) => left[key] !== undefined),
      ...Object.keys(right).filter((key) => right[key] !== undefined),
    ]);

    for (const key of keys) {
      if (!typesEqual(left[key], right[key])) {
        return false;
      }
    }

    return true;
  }

  return Object.is(read, expected);
}

function typesEqual(read: unknown, expected: unknown): boolean {
  // Equality that also needs the same runtime kind: a string 3.5 is not a number, an array is not a Map. The TypeScript
  // client has one number type; h.int() and h.float() are distinct schemas that validate on decode.
  return runtimeKind(read) === runtimeKind(expected) && valuesEqual(read, expected);
}

function formatValue(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === "bigint") {
      return item.toString();
    }

    if (item instanceof Uint8Array) {
      return Array.from(item);
    }

    if (item instanceof Map) {
      return Object.fromEntries(item);
    }

    return item;
  });
}

function assertValuesEqual(read: unknown, expected: unknown, subject: string): void {
  // guarantee: K4
  assert.ok(valuesEqual(read, expected), `${subject}: read ${formatValue(read)}, expected ${formatValue(expected)}`);
}

function assertTypesEqual(read: unknown, expected: unknown, subject: string): void {
  // guarantee: T03p
  assert.ok(
    typesEqual(read, expected),
    `${subject}: read ${formatValue(read)} (${runtimeKind(read)}), expected ${formatValue(expected)} (${runtimeKind(expected)})`,
  );
}

function checkEchoTypes(echo: EchoOut): void {
  // The decoded value has the types of the specification, field by field.
  const names = ["number", "ratio", "text", "flag", "numbers", "table", "pair", "unique", "contact"] as const;
  const readRecord = echo as unknown as Record<string, unknown>;
  const expectedRecord = EXPECTED_ECHO as unknown as Record<string, unknown>;

  for (const name of names) {
    assertTypesEqual(readRecord[name], expectedRecord[name], name);
  }

  for (const name of ["customerFull", "customerSparse"] as const) {
    const read = echo[name];
    const expected = EXPECTED_ECHO[name];

    for (const field of Object.keys(expected) as (keyof Customer)[]) {
      assertTypesEqual(read[field], expected[field], `${name}.${field}`);
    }
  }
}

function isOverRegisteredLimit(refused: unknown): boolean {
  const value = refused as
    | {
        readonly kind?: string;
        readonly reason?: { readonly kind?: string; readonly code?: string };
      }
    | undefined;

  return (value?.kind === "NOT_SENT" || value?.kind === "NOT_STARTED")
    && value.reason?.kind === "DEPLOY_ERROR"
    && value.reason.code === "VALUE_OVER_REGISTERED_LIMIT";
}

async function runRecords(app: H.Perennial, url: string): Promise<void> {
  const prog = program();

  // Records through the caller, a graph, two child durable functions, eleven steps and a report task.
  const started = await harness.whenRangeOpen(() => app.start(prog.customerImport, IMPORT_IN));

  // guarantee: W2
  assert.equal(started.kind, "STARTED", JSON.stringify(started));

  if (started.kind !== "STARTED") {
    return;
  }

  const end = await app.wait(started.run, { maxWait: RUN_BOUND });

  assertValuesEqual(end, { kind: "COMPLETED", value: EXPECTED_REPORT }, "customer import end");
  // guarantee: E5
  assert.equal(end.kind, "COMPLETED", JSON.stringify(end));

  if (end.kind !== "COMPLETED") {
    return;
  }

  checkEchoTypes(end.value.echoed);
  await invariants.checkWorkflowEnd(app, started.run, "COMPLETED", end);
  const readInput = await app.input(started.run);

  // guarantee: G23
  assert.equal(readInput.kind, "FOUND", JSON.stringify(readInput));

  if (readInput.kind === "FOUND") {
    // guarantee: SC15
    assert.ok(
      typesEqual(readInput.value, IMPORT_IN),
      `input: read ${formatValue(readInput.value)}, expected ${formatValue(IMPORT_IN)}`,
    );
  }

  // The same records at each level that carries them: the graph node, the child run, the step's task run.
  const echoNode = await app.step(started.run, "echo", prog.echoAll);

  assert.equal(echoNode.kind, "FOUND", JSON.stringify(echoNode));

  let echoChild: H.DurableRunRef<EchoIn, EchoOut, never> | undefined;

  if (echoNode.kind === "FOUND") {
    assertValuesEqual(echoNode.value.outcome, { kind: "COMPLETED", value: EXPECTED_ECHO }, "echo node");
    const echoFacts = echoNode.value.facts as H.StepFacts;

    assert.ok("run" in echoFacts && echoFacts.run.kind === "RUN", JSON.stringify(echoFacts));

    if ("run" in echoFacts && echoFacts.run.kind === "RUN") {
      echoChild = prog.echoAll.ref(echoFacts.run.runId as H.WorkflowRunId);
      const echoChildEnd = await app.wait(echoChild, { maxWait: RUN_BOUND });

      assertValuesEqual(echoChildEnd, { kind: "COMPLETED", value: EXPECTED_ECHO }, "echo child end");
      await invariants.checkWorkflowEnd(app, echoChild, "COMPLETED", echoChildEnd);
    }
  }

  const rejectNode = await app.step(started.run, "reject", prog.rejectFlow);

  assert.equal(rejectNode.kind, "FOUND", JSON.stringify(rejectNode));

  if (rejectNode.kind === "FOUND") {
    assertValuesEqual(rejectNode.value.outcome, EXPECTED_REJECTION, "reject node");
  }

  const reportNode = await app.step(started.run, "report", prog.reportTask);

  assert.equal(reportNode.kind, "FOUND", JSON.stringify(reportNode));

  if (reportNode.kind === "FOUND") {
    assertValuesEqual(
      reportNode.value.outcome,
      { kind: "COMPLETED", value: EXPECTED_REPORT },
      "report node",
    );
  }

  const rejectId = await invariants.stepRunId(app, started.run, "reject", prog.rejectFlow);

  assert.notEqual(rejectId, undefined, "the reject node made no run");
  const rejectRun = prog.rejectFlow.ref(rejectId as H.WorkflowRunId);
  const rejectEnd = await app.wait(rejectRun, { maxWait: RUN_BOUND });

  assertValuesEqual(rejectEnd, EXPECTED_REJECTION, "reject run end");
  const stepTaskId = await invariants.stepRunId(app, rejectRun, 1, prog.rejectCustomer);

  assert.notEqual(stepTaskId, undefined, "the reject step made no run");

  const rejectTask = prog.rejectCustomer.ref(stepTaskId as H.TaskRunId);

  const rejectStepEnd = await app.wait(rejectTask, {
    maxWait: RUN_BOUND,
  });

  assertValuesEqual(rejectStepEnd, EXPECTED_REJECTION, "reject step end");
  await invariants.checkWorkflowEnd(app, rejectRun, "FAILED", EXPECTED_REJECTION);

  const freshReads: [invariants.AnyWorkflowRunRef | invariants.AnyTaskRunRef, unknown][] = [
    [started.run, end],
  ];

  assert.ok(echoChild !== undefined, "the echo node made no run");

  if (echoChild !== undefined) {
    freshReads.push([echoChild, { kind: "COMPLETED", value: EXPECTED_ECHO }]);
  }

  freshReads.push([rejectRun, EXPECTED_REJECTION], [rejectTask, EXPECTED_REJECTION]);

  if (reportNode.kind === "FOUND") {
    const reportFacts = reportNode.value.facts as H.StepFacts;

    assert.ok("run" in reportFacts && reportFacts.run.kind === "RUN", JSON.stringify(reportFacts));

    if ("run" in reportFacts && reportFacts.run.kind === "RUN") {
      const reportTask = prog.reportTask.ref(reportFacts.run.runId as H.TaskRunId);
      const reportTaskEnd = await app.wait(reportTask, { maxWait: RUN_BOUND });

      assertValuesEqual(reportTaskEnd, { kind: "COMPLETED", value: EXPECTED_REPORT }, "report task end");
      freshReads.push([reportTask, { kind: "COMPLETED", value: EXPECTED_REPORT }]);
    }
  }

  // A value near the limit goes from the caller to the step and back, through a graph and a child durable.
  const blobStarted = await app.start(prog.blobRelay, { blob: NEAR_LIMIT_BLOB });

  assert.equal(blobStarted.kind, "STARTED", JSON.stringify(blobStarted));

  if (blobStarted.kind !== "STARTED") {
    return;
  }

  const blobEnd = await app.wait(blobStarted.run, { maxWait: RUN_BOUND });

  // guarantee: W9
  assert.equal(
    blobEnd.kind,
    "COMPLETED",
    `a value ${String(NEAR_LIMIT_MARGIN_BYTES)} bytes under the limit: ${JSON.stringify(blobEnd)}`,
  );

  if (blobEnd.kind === "COMPLETED") {
    assert.equal(blobEnd.value.blob, NEAR_LIMIT_BLOB, `${String(blobEnd.value.blob.length)} vs ${String(NEAR_LIMIT_BLOB.length)}`);
  }

  await invariants.checkWorkflowEnd(app, blobStarted.run, "COMPLETED", blobEnd);

  // A text that stores as exactly the limit is accepted; one byte more is refused and writes nothing.
  const atLimit = await app.send(prog.textLength, "a".repeat(LIMIT - STORED_TEXT_OVERHEAD));

  assert.equal(atLimit.kind, "SENT", JSON.stringify(atLimit));

  if (atLimit.kind !== "SENT") {
    return;
  }

  const atLimitEnd = await app.wait(atLimit.run, { maxWait: RUN_BOUND });

  assertValuesEqual(
    atLimitEnd,
    { kind: "COMPLETED", value: LIMIT - STORED_TEXT_OVERHEAD },
    "text at the limit",
  );
  const overSend = await app.send(prog.textLength, "a".repeat(LIMIT - STORED_TEXT_OVERHEAD + 1));

  assert.ok(isOverRegisteredLimit(overSend), JSON.stringify(overSend));
  const overStart = await app.start(prog.blobRelay, { blob: "a".repeat(LIMIT) });

  assert.ok(isOverRegisteredLimit(overStart), JSON.stringify(overStart));

  // A result that stores as exactly the limit is kept (the byte over the limit is the xfail test below).
  const fits = await app.send(prog.inflateText, LIMIT - STORED_TEXT_OVERHEAD);

  assert.equal(fits.kind, "SENT", JSON.stringify(fits));

  if (fits.kind !== "SENT") {
    return;
  }

  const fitsEnd = await app.wait(fits.run, { maxWait: RUN_BOUND });

  assert.equal(fitsEnd.kind, "COMPLETED", JSON.stringify(fitsEnd));

  if (fitsEnd.kind === "COMPLETED") {
    assert.equal(typeof fitsEnd.value, "string", JSON.stringify(fitsEnd));
    assert.equal(
      fitsEnd.value.length,
      LIMIT - STORED_TEXT_OVERHEAD,
      `${String(fitsEnd.value.length)} chars, expected ${String(LIMIT - STORED_TEXT_OVERHEAD)}`,
    );
  }

  freshReads.push([atLimit.run, atLimitEnd], [fits.run, fitsEnd], [blobStarted.run, blobEnd]);
  await harness.openApp(prog.definitions, url, async (fresh) => {
    for (const [run, outcome] of freshReads) {
      const read = await invariants.waitWorkflow(fresh, run, H.Duration.microseconds(0));

      assertValuesEqual(read, outcome, `${run.id.toText()}: a fresh app read`);
    }
  });

  // effects_once, bodies_bounded: each step ran once; a refused send or start ran nothing.
  const keys = new Set([
    "double_int",
    "halve_float",
    "exclaim_text",
    "negate_flag",
    "reverse_numbers",
    "bump_table",
    "sort_pair",
    "upper_unique",
    "verify_contact",
    "reject_customer",
    "report",
    "relay_blob",
    `age_customer:${FULL.customerId}`,
    `age_customer:${SPARSE.customerId}`,
    `text_length:${String(LIMIT - STORED_TEXT_OVERHEAD)}`,
    `inflate_text:${String(LIMIT - STORED_TEXT_OVERHEAD)}`,
  ]);

  await invariants.checkEffectsOnce(url, { step: keys });
  const starts: Record<string, number> = {};

  for (const key of keys) {
    starts[invariants.pairKey("step", key)] = 1;
  }

  await invariants.checkBodyStarts(url, starts);
  await invariants.checkNoStuckRun(app);
}

async function runResultTooLarge(app: H.Perennial): Promise<void> {
  const prog = program();
  const sent = await harness.whenRangeOpen(() => app.send(prog.inflateText, LIMIT - STORED_TEXT_OVERHEAD + 1));

  assert.equal(sent.kind, "SENT", JSON.stringify(sent));

  if (sent.kind !== "SENT") {
    return;
  }

  const ended = await app.wait(sent.run, { maxWait: RUN_BOUND });

  assert.equal(
    ended.kind,
    "NOT_COMPLETED",
    `a result of ${String(LIMIT + 1)} stored bytes completed: ${JSON.stringify(ended)}`,
  );

  if (ended.kind === "NOT_COMPLETED") {
    const reason = ended.reason as { readonly kind?: string; readonly code?: string };

    assert.equal(reason.kind, "BUILT_IN_FAILURE", JSON.stringify(ended));
    assert.equal(reason.code, "RESULT_TOO_LARGE", JSON.stringify(ended));
  }
}

describe("DAT-01 records cross every edge unchanged and a value over the limit is refused", () => {
  test("dat_01_records_cross_every_edge_unchanged_and_a_value_over_the_limit_is_refused", async () => {
    await harness.withScenario("dat01_records", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("records:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        await runRecords(app, url);
      });
    });
  }, 180_000);

  test("dat_01_a_task_result_over_the_registered_limit_fails_as_result_too_large", async () => {
    // The Python original marks this test strict xfail for BUG: a task result over the registered
    // stored_value_limit_bytes is stored, not failed as RESULT_TOO_LARGE (promise T03). On this TypeScript branch the
    // check holds: the result of 64 KiB + 1 stored bytes ends NOT_COMPLETED with BUILT_IN_FAILURE RESULT_TOO_LARGE, so
    // the same test is a plain passing test here (no check is removed).
    await harness.withScenario("dat01_result_too_large", async ({ url, workers }) => {
      const prog = program();
      const worker = workers.start("records:shared_async", { name: "w1" });

      await harness.openApp(prog.definitions, url, async (app) => {
        await harness.liveWorkerId(app, worker.pid);
        await runResultTooLarge(app);
      });
    });
  }, 180_000);
});
