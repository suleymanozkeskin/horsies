// The outcomes of a check and their text: the refusals of the first phase that refused, or the passed summary. The
// text is the form of the Python and Rust clients (`ValidationReport`, `CheckPassed`).

import type { HorsiesError } from "../app/refusal.ts";
import type { NonEmpty } from "../wire/builders.ts";

/** The name of the check in a report: `check`, or the check before a worker or a scheduler starts. */
export type CheckPhaseName = "check" | "worker-startup" | "scheduler-startup";

/** The refusals of the first phase of a check that refused, in the order the phase found them. */
export type CheckReport = { readonly phase: CheckPhaseName; readonly refusals: NonEmpty<HorsiesError> };

/**
 * A passing check: the count of listed tasks, the user error codes of each task that declares some, the crash rule of
 * each task, and the key horizon of the app and of each task.
 */
export type CheckPassed = {
  readonly taskCount: number;
  /** By task name, in name order. */
  readonly declaredErrorCodes: ReadonlyMap<string, readonly string[]>;
  /**
   * The line of the core's crash rule (`CrashRule` of the core) of each listed task, by task name, in name order. The
   * core reads the rule from the stored options text of the task as the worker does; the client does not read the rule.
   */
  readonly crashRules: ReadonlyMap<string, string>;
  /** The key horizons, in the core's words. */
  readonly keyHorizons: KeyHorizonTexts;
};

/**
 * The key horizon of the app and of each listed task, as the core writes them: the count in the largest whole unit,
 * then the source that declares it (`1 d (app)`, `7 d (task)`).
 */
export type KeyHorizonTexts = {
  readonly app: string;
  /** By task name, in name order. */
  readonly tasks: ReadonlyMap<string, string>;
};

/** The header of the crash rule section of the success text, as the Python and Rust clients print it. */
const CRASH_RULE_HEADER = "  after a worker crash (WORKER_CRASHED):";

/** The label of the key horizon section of the success text, as the Python and Rust clients print it. */
const KEY_HORIZON_LABEL = "  idempotency key horizon:";

/** How a check ended. */
export type CheckOutcome =
  | { readonly kind: "passed"; readonly passed: CheckPassed }
  | { readonly kind: "refused"; readonly report: CheckReport };

/** The frozen report of `first` and `rest` in `phase`. Pure. */
export function checkReport(phase: CheckPhaseName, first: HorsiesError, rest: readonly HorsiesError[]): CheckReport {
  const refusals: NonEmpty<HorsiesError> = Object.freeze([first, ...rest]);

  return Object.freeze({ phase, refusals });
}

/**
 * Each refusal, then the count: `error[HRS-300]: <message>`, one `  = help: <line>` per help line, and
 * `error: aborting due to <n> previous errors`. Pure.
 */
export function reportText(report: CheckReport): string {
  const lines = report.refusals.flatMap((refused) => [
    `error[${refused.code}]: ${refused.message}`,
    ...refused.helpText.map((line) => `  = help: ${line}`),
  ]);

  return [...lines, `error: aborting due to ${String(report.refusals.length)} previous errors`].join("\n");
}

/**
 * The success text of `check`: the task count, then the declared error codes of each task, or `none`, then, when a
 * task is listed, the crash rule of each task in task name order, then the app's key horizon and the key horizon of
 * each task in task name order. Pure.
 */
export function passedText(passed: CheckPassed): string {
  const head = ["ok: all validations passed", `  ${String(passed.taskCount)} task(s) registered`];
  const tasks = Array.from(passed.declaredErrorCodes, ([name, codes]) => `    ${name}: ${codes.join(", ")}`);
  const codes = passed.declaredErrorCodes.size === 0 ? ["  declared error codes: none"] : ["  declared error codes:", ...tasks];

  const crash =
    passed.crashRules.size === 0
      ? []
      : [CRASH_RULE_HEADER, ...Array.from(passed.crashRules, ([name, line]) => `    ${name}: ${line}`)];

  const horizons = [
    `${KEY_HORIZON_LABEL} ${passed.keyHorizons.app}`,
    ...Array.from(passed.keyHorizons.tasks, ([name, text]) => `    ${name}: ${text}`),
  ];

  return [...head, ...codes, ...crash, ...horizons].join("\n");
}
