// The texts of the definitions that UTF-8 cannot encode: a text with a lone surrogate. The bundle of the definitions
// reaches the core as JSON, and the native layer refuses the JSON escape of a lone surrogate, so the core cannot read
// such definitions at all. `check`, `Perennial.create` and `TestRuntime.create` answer these problems before the core
// check, as they answer a database URL or a worker name with a lone surrogate.
//
// Every such text is `TEXT_NOT_UTF8`; the subject names which text (its owner and field, or the field when the owner
// holds the bad text). The check of the core owns every other cause of a text: a name shape, an error code text, a
// time zone, a cron text and a schedule pattern.

import { checkSubject } from "../api/invalid_config.ts";
import type { ConfigProblem } from "../api/types.ts";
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
import { codeSchedulesOf } from "./definitions.ts";
import { schedulePatternText } from "./schedule_checks.ts";
import { retryCodeStrings } from "./serialize.ts";
import { hasLoneSurrogate } from "./text_utf8.ts";
import type { AnyErrorDefinition, Definitions } from "./types.ts";

/** Adds a `TEXT_NOT_UTF8` problem when `text` has a lone surrogate. `field` names the text in the detail and the
 * subject: the subject is `<owner> <field>` when the owner text is valid, and `<field>` when the owner itself holds
 * the lone surrogate. */
type AddText = (subject: string, field: string, text: string) => void;

/** The texts of a queue and of a run limit that a task or a workflow names. */
function queueAndLimitTexts(queue: QueueInternal, limit: RunLimitInternal | undefined, add: AddText): void {
  add(`queue ${queue.name}`, "queue name", queue.name);

  if (limit !== undefined) {
    add(`run limit ${limit.name}`, "run limit name", limit.name);

    if (limit._keyField !== undefined) {
      add(`run limit ${limit.name}`, "key field", limit._keyField);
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
    add(owner, "error code text", code);
  }
}

/** The texts of one task or database step task. */
function taskTexts(impl: TaskImplementationInternal, add: AddText): void {
  const subject = `task ${impl._definition.name}`;

  add(subject, "task name", impl._definition.name);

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
    add(subject, "published value name", published.name);
  }
}

/** The texts of one workflow version: its names, signals, published values, wait targets and end hook targets. */
function workflowTexts(impl: WorkflowImplementationInternal, add: AddText): void {
  const def: DurableFunctionDefinitionInternal<unknown, unknown, unknown> | GraphDefinitionInternal<unknown, unknown> =
    impl._definition;

  const owner = `workflow ${def.name}`;
  const version = `workflow ${def.name} version ${String(def.version)}`;

  add(owner, "workflow name", def.name);
  queueAndLimitTexts(def._execution._queue, def._runLimit, add);

  for (const signal of def._signals) {
    add(owner, "signal name", signal.name);
  }

  for (const published of def._published) {
    add(owner, "published value name", published.name);
  }

  for (const target of def._otherTargets) {
    add(version, "wait target name", target.name);
  }

  for (const hook of def._endHooks) {
    // A hook that names no target was not built by `EndHook`: the serializer of the definitions raises that defect.
    const target = hook._kind === "TASK" ? hook._taskName : hook._workflowName;

    if (target !== undefined) {
      add(version, "end hook target name", target);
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

  add(subject, "schedule name", schedule.name);
  add(subject, "schedule target name", schedule._target.name);
  add(subject, "time zone", schedule._timeZone);
  add(subject, "pattern text", schedulePatternText(schedule._pattern));
}

/** The problems of the texts of `definitions` that UTF-8 cannot encode, in the order of the declarations; one problem
 * for each distinct code, subject, field and text (a queue that two tasks name is one problem). The detail writes the
 * text as a JSON string, which writes a lone surrogate as its escape. Pure. */
export function definitionTextProblems(definitions: Definitions): readonly ConfigProblem[] {
  // SAFETY: a `Definitions` value is built by this package with its internal fields.
  const defs = definitions as DefinitionsInternal;
  const found = new Map<string, ConfigProblem>();

  const add: AddText = (subject, field, text) => {
    if (!hasLoneSurrogate(text)) {
      return;
    }

    const named = hasLoneSurrogate(subject) ? field : `${subject} ${field}`;
    const key = JSON.stringify(["TEXT_NOT_UTF8", named, field, text]);

    if (!found.has(key)) {
      found.set(key, {
        severity: "PROBLEM",
        location: { cause: "NOT_CAPTURED" },
        code: "TEXT_NOT_UTF8",
        subject: checkSubject(named),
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

  if (defs._scheduleSet !== undefined) {
    add(`schedule set ${defs._scheduleSet.name}`, "schedule set name", defs._scheduleSet.name);
  }

  for (const schedule of codeSchedulesOf(defs)) {
    scheduleTexts(schedule, add);
  }

  return [...found.values()];
}
