// The record of the core answers and refusals that the tests of the Python client write
// (`clients/python/tests/wire_answer_outcomes.py`), and the comparison of an outcome of this client with it.
//
// The tables below are the only differences of form between the two clients. A difference that no table names is a
// defect of one of them.

import { readFileSync } from "node:fs";
import path from "node:path";

import { neutral, snakeCase } from "./neutral_outcomes.ts";
import type { Json } from "./neutral_outcomes.ts";
import { CALLS, appOver } from "./wire_answer_calls.ts";
import type { Call } from "./wire_answer_calls.ts";

const FIXTURES = path.resolve(import.meta.dirname, "../../../../core/tests/fixtures/wire_answers");

export type JsonObject = { readonly [member: string]: Json };

/** One core answer of `operation` and the outcomes of the calls that read it. */
export interface RecordedAnswer {
  readonly operation: string;
  readonly answer: Json;
  /** The bytes of the value slots, in base64. */
  readonly values: string;
  readonly outcomes: readonly { readonly calls: readonly string[]; readonly outcome: Json }[];
}

/** The kind of the outcome and of its reason for each class of refusal, by the call. */
export type RefusalTable = Readonly<Record<string, Readonly<Record<string, readonly [string, string | null]>>>>;

/** A refusal record of the core, as this client gets it. */
export interface RefusalRecord {
  readonly class: string;
  readonly code: string;
  readonly [member: string]: Json;
}

/** The answers of a record: `outcomes.jsonl` (the calls of the app) or `context_outcomes.jsonl` (the replies to a durable
 * body, whose `answer` is the whole reply when it holds no answer). */
export function recordedAnswers(record: "outcomes.jsonl" | "context_outcomes.jsonl"): readonly RecordedAnswer[] {
  const lines = readFileSync(path.join(FIXTURES, record), "utf8").trimEnd().split("\n");

  // SAFETY: each line is the object that the Python writer wrote with these members.
  return lines.map((line) => JSON.parse(line) as RecordedAnswer);
}

/** The members of a refusal record of the fixture that hold a text for each client family. */
interface FixtureRefusal {
  readonly field?: string | { readonly TYPESCRIPT: string };
  readonly cause?: FixtureRefusal;
}

/** `refused` with the text of this client as its field, also inside its cause. */
function inTypeScript(refused: FixtureRefusal): FixtureRefusal {
  return {
    ...refused,
    ...(typeof refused.field === "object" ? { field: refused.field.TYPESCRIPT } : {}),
    ...(refused.cause === undefined ? {} : { cause: inTypeScript(refused.cause) }),
  };
}

/** Each refusal record with the texts of this client, by its index. */
export function refusalRecords(): readonly RefusalRecord[] {
  // SAFETY: the fixture of the core test `answer_fixtures.rs`: `field` holds the text of each client family.
  const fixture = JSON.parse(readFileSync(path.join(FIXTURES, "refusals.json"), "utf8")) as { readonly records: readonly FixtureRefusal[] };

  // SAFETY: each entry is a refusal record of the core once its fields are texts.
  return fixture.records.map(inTypeScript) as unknown as readonly RefusalRecord[];
}

/** The neutral reason of each refusal record, by its index, and the outcomes of each call. */
export interface RecordedRefusals {
  readonly reasons: Readonly<Record<string, Json>>;
  readonly calls: RefusalTable;
}

export function recordedRefusals(): RecordedRefusals {
  // SAFETY: the file that the Python writer wrote with these members.
  return JSON.parse(readFileSync(path.join(FIXTURES, "refusal_outcomes.json"), "utf8")) as RecordedRefusals;
}

/** The commands of `attempt.app`: the table of this client has only the commands of the app, which run the same code. */
export const ATTEMPT_COMMANDS = /^no_wait_app\./u;

/** The call `name` of `operation`. */
export function callOf(operation: string, name: string): Call {
  const call = CALLS[operation]?.[name];

  if (call === undefined) {
    throw new Error(`the table of the calls has no ${name} of ${operation}`);
  }

  return call;
}

/** The neutral outcome of `call` when the core gives it the reply `meta` with the value bytes `values` (base64). */
export async function outcomeOf(call: Call, answered: boolean, meta: Json, values = ""): Promise<Json> {
  const reply = { answered, meta: Buffer.from(JSON.stringify(meta)), values: Buffer.from(values, "base64") };

  return neutral(await call(appOver(reply)));
}

// --- The planned differences of form

/** Records that have no `kind` in TypeScript, because no union holds them. */
const PLAIN_RECORDS: ReadonlySet<string> = new Set([
  "CHECK_SUBJECT",
  "CHILD_PROCESS_FACTS",
  "CONFIG_PROBLEM",
  "END_HOOKS_STARTED",
  "EVENT_AT_POSITION",
  "HEALTH_CHECK",
  "HEALTH_REPORT",
  "NO_SOURCE_LOCATION",
  "OUTPUT_CHUNK",
  "PAGE",
  "QUARANTINE",
  "QUEUE_STATE",
  "REASON_SUBJECT",
  "REGISTERED_VERSION",
  "REGISTERED_WORKFLOW",
  "REPLAY_COULD_NOT_TEST_GROUP",
  "REPLAY_QUARANTINE_GROUP",
  "REPLAY_REPORT",
  "RUN_LIMIT_STATE",
  "RUN_PAGE",
  "SCHEDULE_CREATED",
  "SCHEDULE_STATE",
  "SHORT_SAMPLE",
  "SIGNAL_AWAITING_REPLY",
  "SIGNAL_SENT",
  "SOURCE_LOCATION",
  "STEP_STATE",
  "SUSPECT_GROUP",
  "TASK_RUN_FACTS",
  "WORKER_FACTS",
  "WORKFLOW_RUN_FACTS",
]);

/** Members of a union whose kind has no prefix in TypeScript. */
const SHORT_KINDS: ReadonlyMap<string, string> = new Map([
  ["ATTEMPT_ENDED", "ENDED"],
  ["ATTEMPT_OPEN", "OPEN"],
  ["ATTEMPT_RELEASED_AT_DRAIN", "RELEASED_AT_DRAIN"],
  ["DRAIN_CLOCK_RUNNING", "RUNNING"],
  ["HELD_CALL_DEFINITION_NOT_NAMED", "NOT_NAMED"],
  ["HELD_CALL_DEFINITION_NOT_REGISTERED", "NOT_REGISTERED"],
  ["HELD_CALL_NOT_READABLE", "CALL_NOT_READABLE"],
  ["HELD_CALL_RUNS_OF_BATCH", "RUNS_OF_BATCH"],
  ["HELD_CALL_TASK", "TASK"],
  ["HELD_CALL_WORKFLOW", "WORKFLOW"],
  ["HELD_CALL_WORKFLOW_OF_ANY_VERSION", "WORKFLOW_OF_ANY_VERSION"],
  ["KEYED_RUN_ENDED", "ENDED"],
  ["KEYED_RUN_OPEN", "OPEN"],
  ["RUN_ENDED", "ENDED"],
  ["STEP_HAS_NO_RUN", "NO_RUN"],
  ["STEP_HAS_RUN", "RUN"],
  ["STEP_RUN_NOT_MADE_YET", "NOT_MADE_YET"],
  ["TASK_RUN_OPEN", "OPEN"],
  ["TASK_RUN_SUMMARY", "TASK"],
  ["WORKFLOW_RUN_OPEN", "OPEN"],
  ["WORKFLOW_RUN_PAUSED", "PAUSED"],
  ["WORKFLOW_RUN_QUARANTINED", "QUARANTINED"],
  ["WORKFLOW_RUN_QUARANTINED_WHILE_PAUSED", "QUARANTINED_WHILE_PAUSED"],
  ["WORKFLOW_RUN_SUMMARY", "WORKFLOW"],
]);

/** The facts of a step: `kind` is the kind of the step, and `state` tells the variants apart. */
const STEP_FACTS: ReadonlySet<string> = new Set(["STEP_ENDED", "STEP_OPEN", "STEP_KEPT_RUNNING", "STEP_SKIPPED"]);

/** The end of a run in its event: the members `end` and `cause` stand together in `ended`. */
const RUN_ENDED_EVENTS: ReadonlySet<string> = new Set(["TASK_RUN_ENDED_EVENT", "WORKFLOW_RUN_ENDED_EVENT"]);

/** The start of the text of a run id, by the kind that the run of a refused held call has beside its id. Python has a class
 * for each id, so its record holds the id only. */
const ID_START_OF_RUN_KIND: ReadonlyMap<string, string> = new Map([
  ["TASK_RUN", "tr_"],
  ["WORKFLOW_RUN", "wr_"],
]);

/** The run of a refused held call as the record holds it. A kind that is not the one of its id stays, so it differs. */
function heldCallRunInRecordedForm(run: Json): Json {
  if (!isObject(run) || typeof run["id"] !== "string") {
    return run;
  }

  const start = ID_START_OF_RUN_KIND.get(String(run["kind"]));

  return start !== undefined && run["id"].startsWith(start) ? run["id"] : run;
}

/** Reasons whose `detail` is a sentence of the client, not a text of the core. */
const OWN_DETAILS: ReadonlySet<string> = new Set([
  "CANCELLED",
  "CHILD_STEP_KEPT_RUNNING",
  "DEADLINE_PASSED",
  "END_JOIN_NOT_MET",
  "NODE_SKIPPED",
  "RUN_VALUE_UNREADABLE",
]);

export function isObject(value: Json | undefined): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** `found` with the names and the places that the record has for an object of the kind `kind`. The field of an invalid
 * call is the name of the argument in the language of the client. */
function inRecordedForm(kind: string, found: JsonObject): JsonObject {
  if (STEP_FACTS.has(kind)) {
    const { kind: stepKind, state, ...members } = found;

    // The state of an ended step is only its variant.
    return { ...members, ...(state === "ENDED" ? {} : { state: state ?? null }), step_kind: stepKind ?? null, kind };
  }

  if (RUN_ENDED_EVENTS.has(kind) && isObject(found["ended"])) {
    const { ended, ...members } = found;

    return { ...members, ...(ended as JsonObject) };
  }

  if (kind === "HELD_CALL_REFUSED_EVENT") {
    return { ...found, run: heldCallRunInRecordedForm(found["run"] ?? null) };
  }

  if (kind === "INVALID_CALL" && typeof found["field"] === "string") {
    return { ...found, field: snakeCase(found["field"]) };
  }

  if (SHORT_KINDS.get(kind) === found["kind"] || (found["kind"] === undefined && PLAIN_RECORDS.has(kind))) {
    return { ...found, kind };
  }

  return found;
}

/** Whether the member `name` of the recorded object is not in the types of this client, or is its own text. `found`: the
 * object of this client. */
function isNotCompared(recorded: JsonObject, found: JsonObject, name: string): boolean {
  if (name === "detail") {
    return OWN_DETAILS.has(String(recorded["kind"])) || OWN_DETAILS.has(String(recorded["code"]));
  }

  // The name of the signal tells the signals of a wait apart in TypeScript; Python has the class of the payload.
  if (name === "signal" && recorded["kind"] === "SIGNAL_RECEIVED") {
    return true;
  }

  const member = recorded[name];

  // An open step has no outcome in TypeScript.
  return name === "outcome" && !("outcome" in found) && isObject(member) && member["kind"] === "SUBJECT_NOT_ENDED";
}

/** `outcome` without the `detail` of its reasons: the core sends no text with the answer of a call of a body, so each
 * client writes its own. */
export function withoutDetails(outcome: Json): Json {
  if (Array.isArray(outcome)) {
    return outcome.map((item) => withoutDetails(item));
  }

  if (!isObject(outcome)) {
    return outcome;
  }

  const isReason = "code" in outcome && "retry" in outcome;
  const members = Object.entries(outcome).filter(([name]) => !(isReason && name === "detail"));

  return Object.fromEntries(members.map(([name, member]) => [name, withoutDetails(member)]));
}

/** The differences between the recorded outcome and `found`, each with the path of its member. Empty: the same outcome. */
export function differences(recorded: Json, found: Json, at = "outcome"): string[] {
  if (Array.isArray(recorded)) {
    // An event of a history is a pair with its time in Python, and an object in TypeScript.
    const items = isObject(found) && "at" in found && "event" in found ? [found["at"], found["event"]] : found;

    if (!Array.isArray(items) || items.length !== recorded.length) {
      return [`${at}: ${JSON.stringify(recorded)} is ${JSON.stringify(found)}`];
    }

    return recorded.flatMap((item, index) => differences(item, items[index] ?? null, `${at}[${index}]`));
  }

  if (isObject(recorded) && isObject(found)) {
    const members = inRecordedForm(String(recorded["kind"]), found);
    const names = new Set([...Object.keys(recorded), ...Object.keys(members)]);

    return [...names]
      .filter((name) => !isNotCompared(recorded, members, name))
      .flatMap((name) => differences(recorded[name] ?? null, members[name] ?? null, `${at}.${name}`));
  }

  return recorded === found ? [] : [`${at}: ${JSON.stringify(recorded)} is ${JSON.stringify(found)}`];
}
