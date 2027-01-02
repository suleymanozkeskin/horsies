---
title: Wire Types
summary: The h schemas that give a task its input and output types, how each type is stored, and what a refused value looks like.
related: [defining-tasks, sending-tasks, errors, ../configuration/app-config]
tags: [typescript, schemas, h, wire types, validation, serialization]
---

# Wire Types

A task input, a task output and a declared error carry a schema from the `h` namespace. A schema does three jobs. It gives the TypeScript type of the value. It checks the value at run time, because types vanish at run time. It says how the value is stored in the database as JSON.

Perennial checks a value at each point where it crosses the wire: at `send` (the input), when a body returns (the output), and when a stored value is read back. A value that does not fit its schema is refused. A refused input gives `NOT_SENT` with an `INVALID_CALL` reason.

## A Complete Example

`tasks.ts` defines one task whose input and output are the same schema. The task returns its input. `Profile` is the type of the schema, written once with `h.infer`.

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, Retention, type TaskResult } from "perennial-engine";

const profileSchema = h.object({
  userName: h.string(),
  visits: h.int(),
  score: h.float(),
  active: h.bool(),
  joinedAt: h.instant(),
  tags: h.array(h.string()),
  nickname: h.optional(h.string()),
  level: h.enumOf(["LOW", "HIGH"]),
});

/** The type of a profile, written once, from its schema. */
export type Profile = h.infer<typeof profileSchema>;

export const echoProfile = defineTask({
  name: "echo_profile",
  input: profileSchema,
  output: profileSchema,
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
  retention: Retention.days(1),
});

export const echoProfileBody = implement(echoProfile, async (_attempt, input): Promise<TaskResult<Profile>> => ok(input));

export const definitions = Definitions({ tasks: [echoProfileBody] });
```

`app.ts` is the app of the worker, as in [Defining Tasks](/perennial/typescript/tasks/defining-tasks/):

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./tasks.ts";

export { definitions };

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  worker: {
    name: "docs-worker",
    sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
  },
});

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

export const app = created.value;
```

`producer.ts` sends a valid profile and reads it back. Then it sends values that the input schema refuses.

```ts title="producer.ts"
import { Duration, Perennial, Instant } from "perennial-engine";

import { definitions, echoProfile, type Profile } from "./tasks.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;

const profile: Profile = {
  userName: "ada",
  visits: 3,
  score: 0.5,
  active: true,
  joinedAt: Instant.fromDate(new Date("2026-12-18T10:30:00.123Z")),
  tags: ["admin", "beta"],
  nickname: undefined,
  level: "HIGH",
};

try {
  const sent = await app.send(echoProfile, profile);

  if (sent.kind !== "SENT") {
    throw new Error(`send refused: ${sent.kind}`);
  }

  const end = await app.wait(sent.run, { maxWait: Duration.seconds(30) });

  if (end.kind === "COMPLETED") {
    console.log("round trip:", end.value.userName, end.value.visits, end.value.joinedAt.toDate().toISOString(), end.value.tags.join(","));
    console.log("nickname is absent:", end.value.nickname === undefined);
  }

  // A value that the schema refuses is refused at the call. Nothing is written.
  const refused: readonly (readonly [string, unknown])[] = [
    ["visits 1.5", { ...profile, visits: 1.5 }],
    ["visits beyond 2^53", { ...profile, visits: 2 ** 53 }],
    ["level MID", { ...profile, level: "MID" }],
    ["score NaN", { ...profile, score: Number.NaN }],
    ["userName missing", { ...profile, userName: undefined }],
    ["joinedAt a text", { ...profile, joinedAt: "2026-12-18" }],
  ];

  for (const [label, input] of refused) {
    const outcome = await app.send(echoProfile, input as Profile);

    if (outcome.kind === "NOT_SENT") {
      console.log(`${label}: ${outcome.reason.kind} ${outcome.reason.code}`);
    } else {
      console.log(`${label}: ${outcome.kind}`);
    }
  }
} finally {
  await app.close();
}
```

```bash
export DATABASE_URL=postgresql://postgres@127.0.0.1:5432/perennial
perennial check app.ts
perennial worker app.ts
bun producer.ts
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (task echo_profile): default (priority 50)
[DEFAULT] retry (task echo_profile): none (at most one attempt)
[DEFAULT] cancel_grace (task echo_profile): 5 s
[DEFAULT] output_limit (task echo_profile): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
round trip: ada 3 2026-12-18T10:30:00.123Z admin,beta
nickname is absent: true
visits 1.5: INVALID_CALL INPUT_REFUSED
visits beyond 2^53: INVALID_CALL INPUT_REFUSED
level MID: INVALID_CALL INPUT_REFUSED
score NaN: INVALID_CALL INPUT_REFUSED
userName missing: INVALID_CALL INPUT_REFUSED
joinedAt a text: INVALID_CALL INPUT_REFUSED
```

## The Schemas

| Schema | TypeScript type | Rule |
|--------|-----------------|------|
| `h.string()` | `string` | UTF-8 text. |
| `h.int()` | `number` | A whole number from -2^53 + 1 to 2^53 - 1. A fraction, a larger number and a stored `7.0` are refused. |
| `h.float()` | `number` | A finite number. `NaN` and the infinities are refused. |
| `h.bool()` | `boolean` | `true` or `false`. |
| `h.int64()` | `bigint` | A whole number from -2^63 to 2^63 - 1. Use it for a number above 2^53. |
| `h.instant()` | `Instant` | An instant in whole microseconds, in the years 1 to 9999. It is stored as `YYYY-MM-DDTHH:MM:SS[.ffffff]Z`. A `Date`, a text or a number is refused. Make one with `Instant.fromDate(date)` or `Instant.fromEpochMicroseconds(count)`, and read it with `toDate()` or `epochMicroseconds`. |
| `h.plainDate()` | `{ year, month, day }` | A calendar date with no zone. |
| `h.plainTime()` | `{ hour, minute, second, microsecond }` | A time of day with no zone. |
| `h.plainDateTime()` | `{ date, time }` | A date and a time of day with no zone. |
| `h.bytes()` | `Uint8Array` | Bytes. They are stored as padded base64 text. |
| `h.uuid()` | a hyphenated text | A uuid. It is stored in lower case. |
| `h.decimal()` | `string` | The exact text of a finite decimal number (`1.10`, `1E+3`). The text is stored unchanged. |
| `h.json()` | `JsonValue` | Any JSON value of at most 200 levels. A whole number above 2^53 is a `bigint`. No key starts with `__h_` or `__perennial_`: Perennial owns these keys and refuses an input that has one (`INPUT_REFUSED`). |
| `h.map(value)` | `ReadonlyMap<string, T>` | A map with text keys. The order of the entries is kept. |
| `h.intEnumOf([...])` | a union of the listed numbers | One of a closed list of whole numbers. |
| `h.none()` | `null` | No value. Use it for a task with no input or no output. |
| `h.array(item)` | `readonly T[]` | A list of values of one schema. |
| `h.optional(value)` | `T \| undefined` | A field that may be `undefined`. Use it inside `h.object`. The key stays in the type: give `undefined` for no value. |
| `h.enumOf([...])` | a union of the listed texts | One of a closed list of texts. |
| `h.object({ ... })` | an object with those fields | A record with one schema per field. A required field that is missing is refused. A member that the schema does not name is refused too, at a send and at a read. |
| `h.union([...])` | a union of the member types | One of two or more records. See [Unions](#unions). |
| `h.recursive<T>(name, build)` | `T` | A schema that holds itself. See [Recursive Types](#recursive-types). |

Define a schema one time, at the top of a module. The first read of a value under a schema makes a plan of the schema, which takes about 0.1 ms for 60 fields. A schema that a body builds again at each call pays that at each read.

### Unions

`h.union` takes two or more records. A member is `h.object`, or `h.recursive` whose body is `h.object`.

```ts
import { h } from "perennial-engine";

export const Payment = h.union([
  h.object({ kind: h.enumOf(["card"]), last4: h.string() }),
  h.object({ kind: h.enumOf(["transfer"]), iban: h.string() }),
]);
```

The stored form is the fields of the member. Perennial adds no tag.

The members must be told apart by one of these rules:

- A required literal field (`h.enumOf`) whose values are different.
- A required field name that the other member does not take.

`perennial check` refuses members that overlap with `RECORD_UNION_MEMBERS_OVERLAP`. Perennial chooses the one member that fits the literal values, the required names and the known names. A refusal names a field of that member.

For a value that may be absent, use `h.optional`. There is no union of other value types.

### Recursive Types

`h.recursive` builds a schema that holds itself. The function runs one time, at the call. `self` stands for the schema that it builds. TypeScript cannot infer a recursive type, so write it.

```ts
import { h } from "perennial-engine";

export interface Section {
  readonly title: string;
  readonly children: readonly Section[];
}

export const Section = h.recursive<Section>("Section", (section) =>
  h.object({ title: h.string(), children: h.array(section) }),
);
```

A value with a cycle does not fit: it ends at the [depth bound](#depth). A recursive schema reads a stored value of up to 300 levels.

The call throws `PerennialDefect` when the body is the schema itself, with no object, list or map between.

### Depth

A written value has at most 200 JSON levels. Each object, list and map is one level, and the task input object is one of them. A deeper value does not fit, and the refusal names the path. Python counts the levels in the same way.

### Absent and `None`

`h.optional` writes `null` for an absent value, also in a field of `h.object`. Python writes the same bytes for `None`. On a read, TypeScript takes `null` and an absent key as `undefined`, and the object has no such key.

For a Python `T | None` field that a writer can omit, give it a default: `field: T | None = None`.

### Times

Each time that a call gives is an `Instant`: `sentAt` of a run, `endedAt` of a reason, `at` of an event, the answer of `ctx.now()`. An `Instant` holds microseconds, as the database does. A `Date` holds only milliseconds. Each time argument takes a `Date` or an `Instant`.

| Expression | Answer |
|------------|--------|
| `a < b`, `a <= b`, `a > b`, `a >= b` | Compares the two times. |
| `a.equals(b)` | True when both are the same time. `a === b` compares the two objects, as for a `Date`. |
| `a.epochMicroseconds - b.epochMicroseconds` | The difference in microseconds, a `bigint`. |
| `String(a)`, `a.toJSON()` | The text `YYYY-MM-DDTHH:MM:SS[.ffffff]Z`. |
| `a.toDate()` | The `Date`, with the part below one millisecond dropped. |

The compiler refuses `a - b`. In a program without a type check, `a - b` is a `bigint` of microseconds, and a sum or a difference of that `bigint` and a number throws a `TypeError`. `new Date(a)` throws a `TypeError` too: use `a.toDate()`.

`h.infer<typeof schema>` gives the type of a schema. `h.infer<typeof Error>` gives the error value type of an error definition. Write a type once, from its schema, and use it in the body and in the code that sends.

## Schemas of Other Runs

Two schemas read values that Perennial makes. A graph builder uses them in the input of a node.

| Schema | Meaning |
|--------|---------|
| `h.nodeOutcome(definition)` | The outcome of a graph node of that task or child workflow. |
| `h.runEndHookInput(definition)` and `h.stepEndHookInput(definition)` | The input of an end hook: the end of a workflow run or of a step. |

See [Workflow API](/perennial/typescript/concepts/workflows/workflow-api/).

## Where a Value Is Checked

| Point | What is checked | If it does not fit |
|-------|-----------------|--------------------|
| `send`, `sendKeyed`, `sendBatch`, `start` | The input against the schema of the definition. | `NOT_SENT` (or `NOT_STARTED`) with `INVALID_CALL` and the code `INPUT_REFUSED`. Nothing is written. |
| The body returns | The value against the output schema. A declared error against its data schema. | The attempt ends with `RETURN_TYPE_MISMATCH`. |
| A stored value is read | The stored value against the schema. | The attempt ends with `STORED_INPUT_UNREADABLE`, or the read gives `NOT_READ`. |

Each schema of `h` has a JSON form, so each type that a definition declares crosses the wire. An input or a payload over the size limit of a stored value is refused at the call with `VALUE_OVER_REGISTERED_LIMIT`. In a durable body, `ctx.signal` and `ctx.signalOrStart` refuse such a payload with the `INVALID_CALL` code `VALUE_TOO_LARGE`. A result over the limit ends the run with `RESULT_TOO_LARGE`.

## Next Steps

- [Defining Tasks](/perennial/typescript/tasks/defining-tasks/)
- [Sending Tasks](/perennial/typescript/tasks/sending-tasks/)
- [Errors Reference](/perennial/typescript/tasks/errors/)
