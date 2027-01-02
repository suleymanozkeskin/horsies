// Scenario DAT-01: customer records through every edge.
//
// `customer_import` (a graph) has two child durable nodes and a report task:
// - `echo` runs the durable `echo_all`, which runs eleven task steps. Each step takes one value of a kind and returns
//   a changed value of the same kind: an int, a float, a str, a bool, a list, a map, an array, a list, a contact
//   object, and a customer record (an object with every scalar kind, an enum, nested address objects, a nested contact
//   object, and fields with defaults), once with every field given and once with the defaulted fields left out.
// - `reject` runs the durable `reject_flow`, whose step returns the declared error `DataRejected` with nested data;
//   the durable returns it, and the graph node reads it.
// - `report` is a task that takes the value of `echo` and the outcome of `reject`.
//
// `blob_relay` (a graph) passes a value of the registered limit minus 1 KiB from the caller through a child durable to
// a step and back. `text_length` and `inflate_text` are the tasks that the caller sends directly to meet the limit.
//
// The workers register `STORED_VALUE_LIMIT_BYTES` as the cluster limit.
//
// Value-kind differences from the Python program (see `agy-ts-port-readiness.md`): Python dataclasses and pydantic
// models become explicit `h.object` schemas; `Decimal` becomes `h.decimal()` (a string); `datetime` becomes `Instant`
// (`epochMicroseconds`); `date` and `time` become `h.plainDate()` and `h.plainTime()`; `bytes` becomes `Uint8Array`;
// `timedelta` crosses the wire as an integer count of microseconds, so `h.int()` carries it; Python tuples and
// frozensets become `h.array` (the inputs have one fixed order); Python `dict[str, int]` becomes `h.map(h.int())`.

import {
  AllOf,
  Duration,
  Instant,
  Retry,
  defineDurableFunction,
  defineError,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type GraphDefinition,
  type PlainDate,
  type PlainTime,
  RunDeadline,
  type TaskDefinition,
  type Uuid,
  StoredValueLimit,
} from "../../../../perennial/src/index.ts";
import type { NodeOutcome } from "../../../../perennial/src/sets.ts";

import * as ledger from "../ledger.ts";
import {
  BODY_TIMEOUT,
  RETENTION,
  factsOf,
  type Mode,
  type WorkerProfileOptions,
  scenarioDefinitions,
} from "./common.ts";

export const STORED_VALUE_LIMIT_BYTES = 64 * 1024;

/** The registered limit of the scenario. The setting allows 1 KiB to 255 MiB; 64 KiB is far above every record of the
 * scenario (about 2 KiB) and small enough that a value near the limit is a few tens of KiB. */
export const NEAR_LIMIT_MARGIN_BYTES = 1024;

/** The catalog entry: the near-limit value is the limit minus 1 KiB. */
export const WORKFLOW_DEADLINE = Duration.minutes(10);
export const SEATS = 8;

export type Tier = "gold" | "silver";

export type Rank = 1 | 2;

export type Channel = "phone" | "mail";

export interface Address {
  readonly street: string;
  readonly city: string;
  readonly postcode: string;
}

export interface Contact {
  readonly email: string;
  readonly phone: string | undefined;
  readonly verified: boolean;
  readonly labels: readonly string[];
}

export interface Interaction {
  readonly at: Instant;
  readonly channel: Channel;
  readonly note: string;
}

export interface Customer {
  readonly customerId: Uuid;
  readonly name: string;
  readonly age: number;
  readonly balance: string;
  readonly credit: number;
  readonly active: boolean;
  readonly tier: Tier;
  readonly rank: Rank;
  readonly joined: Instant;
  readonly birthday: PlainDate;
  readonly callWindow: PlainTime;
  readonly grace: number;
  readonly avatar: Uint8Array;
  readonly tags: readonly string[];
  readonly scores: readonly number[];
  readonly labels: readonly string[];
  readonly attributes: ReadonlyMap<string, number>;
  readonly addresses: readonly Address[];
  readonly contact: Contact;
  readonly history: readonly Interaction[];
  readonly nickname: string | undefined;
  readonly notes: string;
  readonly limitOverride: number | undefined;
}

export interface EchoIn {
  readonly number: number;
  readonly ratio: number;
  readonly text: string;
  readonly flag: boolean;
  readonly numbers: readonly number[];
  readonly table: ReadonlyMap<string, number>;
  readonly pair: readonly number[];
  readonly unique: readonly string[];
  readonly contact: Contact;
  readonly customerFull: Customer;
  readonly customerSparse: Customer;
}

export type EchoOut = EchoIn;

export interface Violation {
  readonly field: string;
  readonly limit: string;
  readonly seenAt: Instant;
}

export interface DataRejectedData {
  readonly customerId: Uuid;
  readonly tier: Tier;
  readonly violations: readonly Violation[];
  readonly context: ReadonlyMap<string, readonly number[]>;
  readonly contact: Contact;
  readonly checkedAt: Instant;
}

export interface Cleared {
  readonly customerId: Uuid;
}

export interface RejectIn {
  readonly customer: Customer;
}

export interface ImportIn {
  readonly echo: EchoIn;
  readonly reject: RejectIn;
}

export interface ReportOut {
  readonly echoed: EchoOut;
  readonly rejection: DataRejectedData;
}

export interface BlobIn {
  readonly blob: string;
}

export interface BlobOut {
  readonly blob: string;
}

// The expected changes of the steps, written once as data so that the scenario test can state the specification of
// each step without calling the program.
export const STEP_INCREMENT_CENTS = "0.10";
export const STEP_GRACE_MICROSECONDS = 3_600_000_000;
export const STEP_AGE_YEARS = 1;
export const STEP_JOINED_SHIFT_MICROSECONDS = 86_400_000_000n;
export const SEEN_TAG = "seen";
export const SEEN_NOTE = "aged";
export const SEEN_AT = Instant.fromEpochMicroseconds(BigInt(Date.UTC(2026, 11, 18, 9, 30, 0)) * 1000n);
export const REJECT_FIELD = "balance";
export const REJECT_LIMIT = "1000.50";

export const REJECT_CHECKED_AT = Instant.fromEpochMicroseconds(
  BigInt(Date.UTC(2026, 11, 18, 11, 45, 30)) * 1000n + 123_456n,
);

/** Exact addition of two plain decimal texts; the result keeps the larger fraction length. */
export function addDecimal(left: string, right: string): string {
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

export function shiftInstant(instant: Instant, micros: bigint): Instant {
  return Instant.fromEpochMicroseconds(instant.epochMicroseconds + micros);
}

const ContactSchema = h.object({
  email: h.string(),
  phone: h.optional(h.string()),
  verified: h.bool(),
  labels: h.array(h.string()),
});

const AddressSchema = h.object({ street: h.string(), city: h.string(), postcode: h.string() });
const TierSchema = h.enumOf(["gold", "silver"]);
const RankSchema = h.intEnumOf([1, 2]);
const ChannelSchema = h.enumOf(["phone", "mail"]);
const InteractionSchema = h.object({ at: h.instant(), channel: ChannelSchema, note: h.string() });

const CustomerSchema = h.object({
  customerId: h.uuid(),
  name: h.string(),
  age: h.int(),
  balance: h.decimal(),
  credit: h.float(),
  active: h.bool(),
  tier: TierSchema,
  rank: RankSchema,
  joined: h.instant(),
  birthday: h.plainDate(),
  callWindow: h.plainTime(),
  grace: h.int(),
  avatar: h.bytes(),
  tags: h.array(h.string()),
  scores: h.array(h.int()),
  labels: h.array(h.string()),
  attributes: h.map(h.int()),
  addresses: h.array(AddressSchema),
  contact: ContactSchema,
  history: h.array(InteractionSchema),
  nickname: h.optional(h.string()),
  notes: h.string(),
  limitOverride: h.optional(h.int()),
});

const EchoSchema = h.object({
  number: h.int(),
  ratio: h.float(),
  text: h.string(),
  flag: h.bool(),
  numbers: h.array(h.int()),
  table: h.map(h.int()),
  pair: h.array(h.int()),
  unique: h.array(h.string()),
  contact: ContactSchema,
  customerFull: CustomerSchema,
  customerSparse: CustomerSchema,
});

const ViolationSchema = h.object({ field: h.string(), limit: h.decimal(), seenAt: h.instant() });

const DataRejectedDataSchema = h.object({
  customerId: h.uuid(),
  tier: TierSchema,
  violations: h.array(ViolationSchema),
  context: h.map(h.array(h.int())),
  contact: ContactSchema,
  checkedAt: h.instant(),
});

export const DataRejected = defineError("DATA_REJECTED", DataRejectedDataSchema);
export const UnexpectedOutcome = defineError("UNEXPECTED_OUTCOME", h.object({ seen: h.string() }));

export interface ReportIn {
  readonly echoed: EchoOut;
  readonly rejection: NodeOutcome<Cleared, ReturnType<typeof DataRejected>>;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly customerImport: GraphDefinition<ImportIn, ReportOut>;
  readonly blobRelay: GraphDefinition<BlobIn, BlobOut>;
  readonly echoAll: DurableFunctionDefinition<EchoIn, EchoOut, never>;
  readonly rejectFlow: DurableFunctionDefinition<RejectIn, Cleared, ReturnType<typeof DataRejected>>;
  readonly rejectCustomer: TaskDefinition<Customer, Cleared, ReturnType<typeof DataRejected>>;
  readonly textLength: TaskDefinition<string, number, never>;
  readonly inflateText: TaskDefinition<number, string, never>;
  readonly reportTask: TaskDefinition<ReportIn, ReportOut, ReturnType<typeof UnexpectedOutcome>>;
}

function rejectionData(error: ReturnType<typeof DataRejected>): DataRejectedData {
  return {
    customerId: error.customerId,
    tier: error.tier,
    violations: error.violations,
    context: error.context,
    contact: error.contact,
    checkedAt: error.checkedAt,
  };
}

function checkImport(): ImportIn {
  // The input that `perennial check` builds the graph with: any valid value.
  const customer: Customer = {
    customerId: "00000000-0000-0000-0000-000000000001",
    name: "check",
    age: 1,
    balance: "1",
    credit: 1,
    active: true,
    tier: "gold",
    rank: 1,
    joined: SEEN_AT,
    birthday: { year: 2000, month: 1, day: 1 },
    callWindow: { hour: 9, minute: 0, second: 0, microsecond: 0 },
    grace: 0,
    avatar: new Uint8Array(),
    tags: [],
    scores: [],
    labels: [],
    attributes: new Map(),
    addresses: [],
    contact: { email: "c@example.test", phone: undefined, verified: false, labels: [] },
    history: [],
    nickname: undefined,
    notes: "",
    limitOverride: undefined,
  };

  const echo: EchoIn = {
    number: 1,
    ratio: 1,
    text: "check",
    flag: true,
    numbers: [],
    table: new Map(),
    pair: [],
    unique: [],
    contact: { email: "c@example.test", phone: undefined, verified: false, labels: [] },
    customerFull: customer,
    customerSparse: customer,
  };

  return { echo, reject: { customer } };
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const doubleInt = defineTask({
    name: "dat01_double_int",
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const halveFloat = defineTask({
    name: "dat01_halve_float",
    input: h.float(),
    output: h.float(),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const exclaimText = defineTask({
    name: "dat01_exclaim_text",
    input: h.string(),
    output: h.string(),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const negateFlag = defineTask({
    name: "dat01_negate_flag",
    input: h.bool(),
    output: h.bool(),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const reverseNumbers = defineTask({
    name: "dat01_reverse_numbers",
    input: h.array(h.int()),
    output: h.array(h.int()),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const bumpTable = defineTask({
    name: "dat01_bump_table",
    input: h.map(h.int()),
    output: h.map(h.int()),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const sortPair = defineTask({
    name: "dat01_sort_pair",
    input: h.array(h.int()),
    output: h.array(h.int()),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const upperUnique = defineTask({
    name: "dat01_upper_unique",
    input: h.array(h.string()),
    output: h.array(h.string()),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const verifyContact = defineTask({
    name: "dat01_verify_contact",
    input: ContactSchema,
    output: ContactSchema,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const ageCustomer = defineTask({
    name: "dat01_age_customer",
    input: CustomerSchema,
    output: CustomerSchema,
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const rejectCustomer = defineTask({
    name: "dat01_reject_customer",
    input: CustomerSchema,
    output: h.object({ customerId: h.uuid() }),
    errors: [DataRejected],
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const relayBlob = defineTask({
    name: "dat01_relay_blob",
    input: h.object({ blob: h.string() }),
    output: h.object({ blob: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const textLength = defineTask({
    name: "dat01_text_length",
    input: h.string(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const inflateText = defineTask({
    name: "dat01_inflate_text",
    input: h.int(),
    output: h.string(),
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const echoAll = defineDurableFunction({
    name: "dat01_echo_all",
    version: 1,
    input: EchoSchema,
    output: EchoSchema,
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    otherTargets: [
      doubleInt,
      halveFloat,
      exclaimText,
      negateFlag,
      reverseNumbers,
      bumpTable,
      sortPair,
      upperUnique,
      verifyContact,
      ageCustomer,
      rejectCustomer,
      relayBlob,
    ],
    retention: RETENTION,
  });

  const rejectFlow = defineDurableFunction({
    name: "dat01_reject_flow",
    version: 1,
    input: h.object({ customer: CustomerSchema }),
    output: h.object({ customerId: h.uuid() }),
    errors: [DataRejected],
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    otherTargets: [
      doubleInt,
      halveFloat,
      exclaimText,
      negateFlag,
      reverseNumbers,
      bumpTable,
      sortPair,
      upperUnique,
      verifyContact,
      ageCustomer,
      rejectCustomer,
      relayBlob,
    ],
    retention: RETENTION,
  });

  const report = defineTask({
    name: "dat01_report",
    input: h.object({ echoed: EchoSchema, rejection: h.nodeOutcome(rejectFlow) }),
    output: h.object({ echoed: EchoSchema, rejection: DataRejectedDataSchema }),
    errors: [UnexpectedOutcome],
    execution: "SHARED_ASYNC",
    timeout: BODY_TIMEOUT,
    retry: Retry.none(),
    retention: RETENTION,
  });

  const blobSession = defineDurableFunction({
    name: "dat01_blob_session",
    version: 1,
    input: h.object({ blob: h.string() }),
    output: h.object({ blob: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    otherTargets: [
      doubleInt,
      halveFloat,
      exclaimText,
      negateFlag,
      reverseNumbers,
      bumpTable,
      sortPair,
      upperUnique,
      verifyContact,
      ageCustomer,
      rejectCustomer,
      relayBlob,
    ],
    retention: RETENTION,
  });

  const customerImport = defineGraph({
    name: "dat01_customer_import",
    version: 1,
    input: h.object({ echo: EchoSchema, reject: h.object({ customer: CustomerSchema }) }),
    output: h.object({ echoed: EchoSchema, rejection: DataRejectedDataSchema }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const blobRelay = defineGraph({
    name: "dat01_blob_relay",
    version: 1,
    input: h.object({ blob: h.string() }),
    output: h.object({ blob: h.string() }),
    execution: "SHARED_ASYNC",
    deadline: RunDeadline.after(WORKFLOW_DEADLINE),
    retention: RETENTION,
  });

  const begin = async (attempt: Attempt, key: string): Promise<void> => {
    const facts = factsOf(attempt);

    await ledger.recordStart("step", key, facts);
    await ledger.applyEffect("step", key, facts);
  };

  const doubleIntBody = implement(doubleInt, async (attempt, value) => {
    await begin(attempt, "double_int");

    return ok(value * 2);
  });

  const halveFloatBody = implement(halveFloat, async (attempt, value) => {
    await begin(attempt, "halve_float");

    return ok(value / 2);
  });

  const exclaimTextBody = implement(exclaimText, async (attempt, value) => {
    await begin(attempt, "exclaim_text");

    return ok(`${value}!`);
  });

  const negateFlagBody = implement(negateFlag, async (attempt, value) => {
    await begin(attempt, "negate_flag");

    return ok(!value);
  });

  const reverseNumbersBody = implement(reverseNumbers, async (attempt, value) => {
    await begin(attempt, "reverse_numbers");

    return ok([...value].reverse());
  });

  const bumpTableBody = implement(bumpTable, async (attempt, value) => {
    await begin(attempt, "bump_table");

    return ok(new Map([...value.entries()].map(([key, count]) => [key, count + 1] as const)));
  });

  const sortPairBody = implement(sortPair, async (attempt, value) => {
    await begin(attempt, "sort_pair");

    return ok([...value].sort((left, right) => left - right));
  });

  const upperUniqueBody = implement(upperUnique, async (attempt, value) => {
    await begin(attempt, "upper_unique");

    return ok(value.map((item) => item.toUpperCase()));
  });

  const verifyContactBody = implement(verifyContact, async (attempt, value) => {
    await begin(attempt, "verify_contact");

    return ok({ ...value, verified: true, labels: [...value.labels, SEEN_TAG] });
  });

  const ageCustomerBody = implement(ageCustomer, async (attempt, value) => {
    await begin(attempt, `age_customer:${value.customerId}`);

    return ok({
      ...value,
      age: value.age + STEP_AGE_YEARS,
      balance: addDecimal(value.balance, STEP_INCREMENT_CENTS),
      joined: shiftInstant(value.joined, STEP_JOINED_SHIFT_MICROSECONDS),
      grace: value.grace + STEP_GRACE_MICROSECONDS,
      tags: [...value.tags, SEEN_TAG],
      history: [...value.history, { at: SEEN_AT, channel: "mail" as const, note: "" }],
      notes: `${value.notes}${SEEN_NOTE}`,
    });
  });

  const rejectCustomerBody = implement(rejectCustomer, async (attempt, value) => {
    await begin(attempt, "reject_customer");

    const violations: readonly Violation[] = [
      { field: REJECT_FIELD, limit: REJECT_LIMIT, seenAt: REJECT_CHECKED_AT },
      { field: "age", limit: String(value.age), seenAt: REJECT_CHECKED_AT },
    ];

    const context = new Map<string, readonly number[]>([
      ["scores", [...value.scores]],
      ["empty", []],
    ]);

    return err(
      DataRejected({
        customerId: value.customerId,
        tier: value.tier,
        violations,
        context,
        contact: value.contact,
        checkedAt: REJECT_CHECKED_AT,
      }),
    );
  });

  const relayBlobBody = implement(relayBlob, async (attempt, value) => {
    await begin(attempt, "relay_blob");

    return ok({ blob: value.blob });
  });

  const textLengthBody = implement(textLength, async (attempt, value) => {
    await begin(attempt, `text_length:${String(value.length)}`);

    return ok(value.length);
  });

  const inflateTextBody = implement(inflateText, async (attempt, value) => {
    await begin(attempt, `inflate_text:${String(value)}`);

    return ok("a".repeat(value));
  });

  const reportBody = implement(report, async (attempt, value) => {
    await begin(attempt, "report");

    const rejection = value.rejection;

    if (rejection.kind === "DATA_REJECTED") {
      return ok({ echoed: value.echoed, rejection: rejectionData(rejection) });
    }

    if (rejection.kind === "COMPLETED") {
      return err(UnexpectedOutcome({ seen: "Completed" }));
    }

    if (rejection.kind === "NOT_COMPLETED") {
      return err(UnexpectedOutcome({ seen: "NotCompleted" }));
    }

    return err(UnexpectedOutcome({ seen: "NodeNotEnded" }));
  });

  const echoAllBody = implement(echoAll, async (ctx, value) => {
    const number = await ctx.runStep(doubleInt, value.number);

    if (number.kind !== "COMPLETED") {
      return number;
    }

    const ratio = await ctx.runStep(halveFloat, value.ratio);

    if (ratio.kind !== "COMPLETED") {
      return ratio;
    }

    const text = await ctx.runStep(exclaimText, value.text);

    if (text.kind !== "COMPLETED") {
      return text;
    }

    const flag = await ctx.runStep(negateFlag, value.flag);

    if (flag.kind !== "COMPLETED") {
      return flag;
    }

    const numbers = await ctx.runStep(reverseNumbers, value.numbers);

    if (numbers.kind !== "COMPLETED") {
      return numbers;
    }

    const table = await ctx.runStep(bumpTable, value.table);

    if (table.kind !== "COMPLETED") {
      return table;
    }

    const pair = await ctx.runStep(sortPair, value.pair);

    if (pair.kind !== "COMPLETED") {
      return pair;
    }

    const unique = await ctx.runStep(upperUnique, value.unique);

    if (unique.kind !== "COMPLETED") {
      return unique;
    }

    const contact = await ctx.runStep(verifyContact, value.contact);

    if (contact.kind !== "COMPLETED") {
      return contact;
    }

    const full = await ctx.runStep(ageCustomer, value.customerFull);

    if (full.kind !== "COMPLETED") {
      return full;
    }

    const sparse = await ctx.runStep(ageCustomer, value.customerSparse);

    if (sparse.kind !== "COMPLETED") {
      return sparse;
    }

    return ok({
      number: number.value,
      ratio: ratio.value,
      text: text.value,
      flag: flag.value,
      numbers: numbers.value,
      table: table.value,
      pair: pair.value,
      unique: unique.value,
      contact: contact.value,
      customerFull: full.value,
      customerSparse: sparse.value,
    });
  });

  const rejectFlowBody = implement(rejectFlow, async (ctx, value) => {
    const outcome = await ctx.runStep(rejectCustomer, value.customer);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "DATA_REJECTED") {
      return err(outcome);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`reject_flow: step ended ${JSON.stringify(outcome)}`);
  });

  const blobSessionBody = implement(blobSession, async (ctx, value) => {
    const outcome = await ctx.runStep(relayBlob, value);

    if (outcome.kind === "COMPLETED") {
      return ok(outcome.value);
    }

    if (outcome.kind === "NOT_COMPLETED") {
      return outcome;
    }

    throw new Error(`blob_session: step ended ${JSON.stringify(outcome)}`);
  });

  const customerImportBody = implement(customerImport, {
    checkInputs: [checkImport()],
    build(g, value) {
      const echo = g.child("echo", echoAll, value.echo);
      const reject = g.child("reject", rejectFlow, value.reject);

      const done = g.task(
        "report",
        report,
        { echoed: echo.value(), rejection: reject.outcome() },
        { waitsFor: AllOf([echo, reject.ended()]) },
      );

      return g.end({ output: done, completesWhen: AllOf([done]) });
    },
  });

  const blobRelayBody = implement(blobRelay, {
    checkInputs: [{ blob: "check" }],
    build(g, value) {
      const relay = g.child("relay", blobSession, value);

      return g.end({ output: relay, completesWhen: AllOf([relay]) });
    },
  });

  const definitions = scenarioDefinitions({
    tasks: [
      doubleIntBody,
      halveFloatBody,
      exclaimTextBody,
      negateFlagBody,
      reverseNumbersBody,
      bumpTableBody,
      sortPairBody,
      upperUniqueBody,
      verifyContactBody,
      ageCustomerBody,
      rejectCustomerBody,
      reportBody,
      relayBlobBody,
      textLengthBody,
      inflateTextBody,
    ],
    workflows: [echoAllBody, rejectFlowBody, blobSessionBody, customerImportBody, blobRelayBody],
    cluster: { storedValueLimit: StoredValueLimit.atMostBytes(STORED_VALUE_LIMIT_BYTES) },
  });

  cached = {
    definitions,
    customerImport,
    blobRelay,
    echoAll,
    rejectFlow,
    rejectCustomer,
    textLength,
    inflateText,
    reportTask: report,
  };

  return cached;
}

export function workerProfile(_mode: Mode): WorkerProfileOptions {
  return { sharedSeats: SEATS };
}

export function workerName(_mode: Mode): string {
  return "dat01-shared-async";
}
