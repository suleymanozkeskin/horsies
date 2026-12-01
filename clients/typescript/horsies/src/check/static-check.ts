// The static check of an app (the `check` command, the worker start and the scheduler start), in phases; it stops at
// the first phase that refuses, as the Python and Rust clients do. No I/O; on a main thread the core's pure code check
// runs through the addon, which starts no core.
//
// 1. Registrations: every refusal of the refusal sink (`app.implement` and the other registrations after
//    `Horsies.create`) whose area is in the scope of the check. An implementation of a contract that the app does
//    not list is such a refusal.
// 2. Workflows (`checkWorkflows`, `src/workflow/check-cases.ts`): each listed workflow with no params and each check
//    case is built and checked, and the walk into its sub-workflows refuses a nesting that fails for certain. The
//    builds are user code that runs on this thread.
// 3. Implementations: each listed contract has an implementation in this entry, so a passing check means that a
//    worker start from the same entry passes the same rule.
// 4. Exception codes: the codes of each implementation's exception list pass the core's code rules.
//
// The scheduler start runs phases 1 and 2 only: the scheduler sends by contract and runs no body, so its entry needs
// no implementation, as the Python scheduler needs no task bodies. Every check runs phase 2: Python's `app.check` and
// the Rust client's `check_scope` check the workflows at each start too.

import { HorsiesErrorCode } from "../_catalog/error_codes.ts";
import type { AppContext } from "../app/context.ts";
import type { ListedEntry } from "../app/contract-list.ts";
import { type CoreChecks, taskOptionsFacts } from "../app/core-checks.ts";
import { exceptionCodeRefusals } from "../app/implement.ts";
import { refusal, type HorsiesError } from "../app/refusal.ts";
import type { RefusalArea } from "../app/refusals.ts";
import { unreachable } from "../native/call/never.ts";
import { storedOptionsText } from "../native/sends/sends.ts";
import { ClientDefect } from "../thrown-errors.ts";
import { checkWorkflows } from "../workflow/check-cases.ts";
import { type CheckOutcome, type CheckPassed, type CheckPhaseName, checkReport, type KeyHorizonTexts } from "./report.ts";

/** Which refusals a check reads: every area, or every area but those that only a scheduler reads. */
export type CheckScope = "withSchedules" | "withoutSchedules";

/** The scopes in which the refusals of `area` count. A new area is a type change here. Pure. */
export function areaScopes(area: RefusalArea): readonly CheckScope[] {
  switch (area) {
    case "contracts":
      return ["withSchedules", "withoutSchedules"];
    case "schedules":
      return ["withSchedules"];
    case "events":
      return ["withSchedules", "withoutSchedules"];
    default:
      return unreachable(area);
  }
}

/**
 * The static check of `context` in `scope`; a report names `phase`. `checks` gives the core's code rules (the
 * addon on a main thread, a fake in a test).
 */
export function staticCheck(
  context: AppContext,
  checks: CoreChecks,
  scope: CheckScope,
  phase: CheckPhaseName,
): CheckOutcome {
  const phases: readonly (() => readonly HorsiesError[])[] = [
    () => registrationRefusals(context, scope),
    () => checkWorkflows(context.workflows),
    ...implementationPhases(context, checks, phase),
  ];

  for (const run of phases) {
    const [first, ...rest] = run();

    if (first !== undefined) {
      return { kind: "refused", report: checkReport(phase, first, rest) };
    }
  }

  return { kind: "passed", passed: passedOf(context, checks) };
}

/**
 * The phases of the implementations in a check of `phase`: `check` and the worker start check them (a worker runs the
 * bodies); the scheduler start checks none (it sends by contract). Pure.
 */
function implementationPhases(
  context: AppContext,
  checks: CoreChecks,
  phase: CheckPhaseName,
): readonly (() => readonly HorsiesError[])[] {
  switch (phase) {
    case "check":
    case "worker-startup":
      return [() => implementationRefusals(context), () => exceptionCodeRefusals(context, checks)];
    case "scheduler-startup":
      return [];
    default:
      return unreachable(phase);
  }
}

/** The refusals of the sink whose area counts in `scope`, in registration order. Pure. */
export function registrationRefusals(context: AppContext, scope: CheckScope): readonly HorsiesError[] {
  return context.refusals
    .recorded()
    .filter((recorded) => areaScopes(recorded.area).includes(scope))
    .map((recorded) => recorded.refusal);
}

/** One refusal per listed contract with no implementation in this entry, in list order. Pure. */
export function implementationRefusals(context: AppContext): readonly HorsiesError[] {
  return context.listed
    .filter((entry) => !context.implementations.has(entry.task.compiled.record.name))
    .map((entry) =>
      refusal(HorsiesErrorCode.TASK_NOT_REGISTERED, entry.path, "the contract has no implementation in this entry", [
        "call app.implement(contract, body) in a module that the entry imports before cli.run",
      ]),
    );
}

/**
 * The summary of a passing check: the listed tasks, the declared codes of each task by name, the crash rule line of
 * each task by name, which the core gives from the stored options text of the task, and the key horizons, which the
 * core writes.
 */
function passedOf(context: AppContext, checks: CoreChecks): CheckPassed {
  const declared = context.listed
    .map((entry) => entry.task.compiled.record)
    .flatMap((record) => (record.codes.kind === "declared" && record.codes.codes.length > 0 ? [[record.name, record.codes.codes] as const] : []))
    .toSorted(([left], [right]) => codeUnitOrder(left, right));

  return {
    taskCount: context.listed.length,
    declaredErrorCodes: new Map(declared),
    crashRules: crashRulesOf(context, checks),
    keyHorizons: keyHorizonsOf(context, checks),
  };
}

/** The app's key horizon and the horizon of each listed task, in task name order, in the core's words. */
function keyHorizonsOf(context: AppContext, checks: CoreChecks): KeyHorizonTexts {
  const entries = context.listed.toSorted((left, right) =>
    codeUnitOrder(left.task.compiled.record.name, right.task.compiled.record.name),
  );

  const lines = checks.keyHorizonLines(
    context.config.keyHorizon,
    entries.map((entry) => entry.task.compiled.record.keyHorizon),
  );

  const pairs = entries.map((entry, index): readonly [string, string] => {
    const text = lines.tasks[index];

    if (text === undefined || lines.tasks.length !== entries.length) {
      throw new ClientDefect({ subject: "check", rule: "the core gives one key horizon text for each listed task" });
    }

    return [entry.task.compiled.record.name, text];
  });

  return { app: lines.app, tasks: new Map(pairs) };
}

/** The crash rule line of each listed task, in task name order: the core reads the stored options text of each. */
function crashRulesOf(context: AppContext, checks: CoreChecks): ReadonlyMap<string, string> {
  const entries = context.listed.toSorted((left, right) =>
    codeUnitOrder(left.task.compiled.record.name, right.task.compiled.record.name),
  );

  const lines = checks.crashRuleLines(entries.map((entry) => storedOptionsTextOf(checks, entry)));

  const pairs = entries.map((entry, index): readonly [string, string] => {
    const line = lines[index];

    if (line === undefined || lines.length !== entries.length) {
      throw new ClientDefect({ subject: "check", rule: "the core gives one crash rule line for each stored options text" });
    }

    return [entry.task.compiled.record.name, line];
  });

  return new Map(pairs);
}

/** The stored options text of a listed task. The options passed the core's check at create, so a refusal is a defect. */
function storedOptionsTextOf(checks: CoreChecks, entry: ListedEntry): string {
  const record = entry.task.compiled.record;
  const checked = checks.checkTaskOptions(taskOptionsFacts(record, entry.task.route));

  switch (checked.kind) {
    case "accepted":
      return storedOptionsText(checked.options);
    case "refused":
      throw new ClientDefect({ subject: "check", rule: `the options of the task ${record.name} passed the core's check at create` });
    default:
      return unreachable(checked);
  }
}

/** The order of two texts by UTF-16 code units, as the Rust client orders the names in a sorted map. Pure. */
function codeUnitOrder(left: string, right: string): number {
  if (left === right) {
    return 0;
  }

  return left < right ? -1 : 1;
}
