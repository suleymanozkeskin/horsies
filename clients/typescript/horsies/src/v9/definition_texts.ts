// The texts of the definitions that UTF-8 cannot encode: a text with a lone surrogate. The bundle of the definitions
// reaches the core as JSON, and the native layer refuses the JSON escape of a lone surrogate, so the core cannot read
// such definitions at all. `check`, `Horsies.create` and `TestRuntime.create` answer these problems before the core
// check, as they answer a database URL or a worker name with a lone surrogate.
//
// The code of each problem is the code of the cause in the core: a name is `NAME_INVALID`, an error code text is
// `ERROR_CODE_TEXT_INVALID`, a time zone is `TIME_ZONE_UNKNOWN`, a cron text is `CRON_EXPRESSION_MALFORMED` (a pattern
// of the builder is JSON text, whose escapes are always UTF-8). The subject is the subject of the core's check for the
// same declaration.

import { checkSubject } from "../api/invalid_config.ts";
import type { CheckProblemCode, ConfigProblem } from "../api/types.ts";
import type {
  DatabaseStepTaskDefinitionInternal,
  DefinitionsInternal,
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  QueueInternal,
  RetryInternal,
  RunLimitInternal,
  ScheduleInternal,
  TaskDefinitionInternal,
  TaskImplementationInternal,
  WorkflowImplementationInternal,
} from "./definitions.ts";
import { schedulePatternText } from "./schedule_checks.ts";
import { retryCodeStrings } from "./serialize.ts";
import { hasLoneSurrogate } from "./text_utf8.ts";
import type { AnyErrorDefinition, Definitions } from "./types.ts";

/** Adds the problem `code` of `subject` when `text` has a lone surrogate. `field` names the text in the detail. */
type AddText = (code: CheckProblemCode, subject: string, field: string, text: string) => void;

/** The texts of a queue and of a run limit that a task or a workflow names. */
function queueAndLimitTexts(queue: QueueInternal, limit: RunLimitInternal | undefined, add: AddText): void {
  add("NAME_INVALID", `queue ${queue.name}`, "queue name", queue.name);

  if (limit !== undefined) {
    add("NAME_INVALID", `run limit ${limit.name}`, "run limit name", limit.name);

    if (limit._keyField !== undefined) {
      add("NAME_INVALID", `run limit ${limit.name}`, "key field", limit._keyField);
    }
  }
}

/** The declared error codes and the retry codes of an owner (`task <name>`, `workflow <name>`). */
function errorCodeTexts(
  owner: string,
  errors: readonly AnyErrorDefinition[],
  retry: RetryInternal<AnyErrorDefinition> | undefined,
  add: AddText,
): void {
  const retryCodes = retry === undefined ? [] : retryCodeStrings(retry).strings;

  for (const code of [...errors.map((error) => error.code), ...retryCodes]) {
    add("ERROR_CODE_TEXT_INVALID", `error code ${code}`, `error code of ${owner}`, code);
  }
}

/** The texts of one task or database step task. */
function taskTexts(impl: TaskImplementationInternal, add: AddText): void {
  const subject = `task ${impl._definition.name}`;

  add("NAME_INVALID", subject, "task name", impl._definition.name);

  if (impl._kind === "DATABASE_STEP") {
    // SAFETY: an implementation of kind DATABASE_STEP holds a database step task definition.
    const def = impl._definition as DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>;

    errorCodeTexts(subject, def._signature.errors ?? [], def._retry, add);

    return;
  }

  // SAFETY: an implementation of kind TASK holds a task definition.
  const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;

  errorCodeTexts(subject, def._signature.errors ?? [], def._retry, add);
  queueAndLimitTexts(def._execution._queue, def._runLimit, add);

  for (const published of def._published) {
    add("NAME_INVALID", subject, "published value name", published.name);
  }
}

/** The texts of one workflow version: its names, signals, published values, wait targets and end hook targets. */
function workflowTexts(impl: WorkflowImplementationInternal, add: AddText): void {
  const def: DurableFunctionDefinitionInternal<unknown, unknown, unknown> | GraphDefinitionInternal<unknown, unknown> =
    impl._definition;

  const owner = `workflow ${def.name}`;
  const version = `workflow ${def.name} version ${String(def.version)}`;

  add("NAME_INVALID", owner, "workflow name", def.name);
  queueAndLimitTexts(def._execution._queue, def._runLimit, add);

  for (const signal of def._signals) {
    add("NAME_INVALID", owner, "signal name", signal.name);
  }

  for (const published of def._published) {
    add("NAME_INVALID", owner, "published value name", published.name);
  }

  for (const target of def._waitsOn) {
    add("NAME_INVALID", version, "wait target name", target.name);
  }

  for (const hook of def._endHooks) {
    // A hook that names no target was not built by `EndHook`: the serializer of the definitions raises that defect.
    const target = hook._kind === "TASK" ? hook._taskName : hook._workflowName;

    if (target !== undefined) {
      add("NAME_INVALID", version, "end hook target name", target);
    }
  }

  if (impl._kind === "DURABLE_FUNCTION") {
    // SAFETY: an implementation of kind DURABLE_FUNCTION holds a durable function definition.
    const durable = def as DurableFunctionDefinitionInternal<unknown, unknown, unknown>;

    errorCodeTexts(owner, durable._signature.errors ?? [], undefined, add);
  }
}

/** The texts of one code schedule: its name, the name of its target, its time zone and its pattern text. */
function scheduleTexts(schedule: ScheduleInternal, add: AddText): void {
  const subject = `schedule ${schedule.name}`;

  add("NAME_INVALID", subject, "schedule name", schedule.name);
  add("NAME_INVALID", subject, "target name", schedule._target.name);
  add("TIME_ZONE_UNKNOWN", subject, "time zone", schedule._timeZone);
  add("CRON_EXPRESSION_MALFORMED", subject, "pattern text", schedulePatternText(schedule._pattern));
}

/** The problems of the texts of `definitions` that UTF-8 cannot encode, in the order of the declarations; one problem
 * for each distinct code, subject, field and text (a queue that two tasks name is one problem). The detail writes the
 * text as a JSON string, which writes a lone surrogate as its escape. Pure. */
export function definitionTextProblems(definitions: Definitions): readonly ConfigProblem[] {
  // SAFETY: a `Definitions` value is built by this package with its internal fields.
  const defs = definitions as DefinitionsInternal;
  const found = new Map<string, ConfigProblem>();

  const add: AddText = (code, subject, field, text) => {
    const key = JSON.stringify([code, subject, field, text]);

    if (hasLoneSurrogate(text) && !found.has(key)) {
      found.set(key, {
        severity: "PROBLEM",
        code,
        subject: checkSubject(subject),
        detail: `the ${field} ${JSON.stringify(text)} has a lone surrogate that UTF-8 cannot encode`,
      });
    }
  };

  for (const impl of defs._tasks) {
    taskTexts(impl, add);
  }

  for (const impl of defs._workflows) {
    workflowTexts(impl, add);
  }

  for (const schedule of defs._schedules) {
    scheduleTexts(schedule, add);
  }

  return [...found.values()];
}
