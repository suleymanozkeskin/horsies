// The checks of `Horsies.create` that the core makes, through the addon's pure check functions (main thread only),
// and the facts that they take. One source per rule: the core's.

import type { HorsiesErrorCode } from "../_catalog/error_codes.ts";
import type { SchemaMode } from "../_catalog/manifest.ts";
import { HorsiesErrorCode as ErrorCodes } from "../_catalog/error_codes.ts";
import type { ContractRecord, MillisecondsSetting, RetrySetting } from "../contract/definition.ts";
import type { InstallCoverageArg } from "../native/handle/addon.ts";
import type {
  AppConfigCheck,
  CoreRefusal,
  DeclaredCodesCheck,
  DeclaredKeyHorizon,
  KeyHorizonCheck,
  KeyHorizonLines,
  MillisecondsFact,
  NativeSendRules,
  NativeTaskOptions,
  RefusalHelp,
  RetryFacts,
  TaskOptionsCheck,
  TaskOptionsFacts,
} from "../native/sends/addon.ts";
import type { AppDatabasesCheck } from "../native/sends/send-in.ts";
import type { QueueRoute } from "../send/send.ts";
import type { AppDatabases } from "../send-in/app-databases.ts";
import { refusal, type HorsiesError } from "./refusal.ts";

/** The core's pure check functions. On a main thread the addon gives them; a test gives a fake. */
export interface CoreChecks {
  /** The core's rule of the app database names, in the order given: called before `checkAppConfig`. */
  checkAppDatabases(names: readonly string[]): AppDatabasesCheck;
  checkAppConfig(appConfigJson: string, schemaMode: SchemaMode): AppConfigCheck;
  parseDeclaredErrorCodes(codes: readonly string[]): DeclaredCodesCheck;
  checkTaskOptions(facts: TaskOptionsFacts): TaskOptionsCheck;
  /** The `check` line of the crash rule of each stored options text, in list order. */
  crashRuleLines(storedOptions: readonly string[]): readonly string[];
  /** The `check` text of the app's key horizon and of the declared horizon of each task, in list order. */
  keyHorizonLines(appHorizonMicros: number, tasks: readonly DeclaredKeyHorizon[]): KeyHorizonLines;
  /**
   * The cap check of the key horizon of the task `taskName` on `queueName` (its declared horizon, else the app's)
   * under the `rules` of the accepted config.
   */
  keyHorizonCheck(rules: NativeSendRules, taskName: string, queueName: string, declared: DeclaredKeyHorizon): KeyHorizonCheck;
}

/** The facts of an accepted config that the app keeps. */
export type AcceptedConfig = {
  readonly rules: NativeSendRules;
  readonly manifestJson: string;
  readonly installCoverage: InstallCoverageArg;
};

/** The outcome of a core check: its value, or its refusals. */
export type CoreChecked<T> = { readonly kind: "accepted"; readonly value: T } | { readonly kind: "refused"; readonly refusals: readonly HorsiesError[] };

const CATALOG_CODES: ReadonlySet<string> = new Set(Object.values(ErrorCodes));

/** The core check of the config text; the manifest of an accepted config has `schemaMode`. Refusals have the path `config`. */
export function checkConfigWithCore(checks: CoreChecks, appConfigJson: string, schemaMode: SchemaMode): CoreChecked<AcceptedConfig> {
  const checked = checks.checkAppConfig(appConfigJson, schemaMode);

  switch (checked.kind) {
    case "accepted":
      return {
        kind: "accepted",
        value: { rules: checked.rules, manifestJson: checked.manifestJson, installCoverage: checked.installCoverage },
      };
    case "refused":
      return { kind: "refused", refusals: checked.refusals.map((refused) => refusalOfCore("config", refused)) };
    default: {
      const unexpected: never = checked;

      throw new TypeError(`checkConfigWithCore: an outcome outside its type: ${String(unexpected)}`);
    }
  }
}

/**
 * The core's check of the app database names of `databases`: no refusal, or the core's refusal at `appDatabases` with
 * the core's code of the rule (`CONFIG_INVALID_APP_DATABASES`). The core reads the config text only after it passes:
 * its reader refuses the same names.
 */
export function appDatabasesRefusals(checks: CoreChecks, databases: AppDatabases): readonly HorsiesError[] {
  const checked = checks.checkAppDatabases(databases.names);

  switch (checked.kind) {
    case "accepted":
      return [];
    case "refused":
      return [refusalOfCore("appDatabases", checked.refusal)];
    default: {
      const unexpected: never = checked;

      throw new TypeError(`appDatabasesRefusals: an outcome outside its type: ${String(unexpected)}`);
    }
  }
}

/** The core checks of one contract: its declared codes, then its options. Refusals have the path `path`. */
export function checkTaskWithCore(
  checks: CoreChecks,
  record: ContractRecord,
  route: QueueRoute,
  path: string,
): CoreChecked<NativeTaskOptions> {
  const codes = codeRefusals(checks, record, path);
  const options = checks.checkTaskOptions(taskOptionsFacts(record, route));

  switch (options.kind) {
    case "accepted":
      return codes.length === 0 ? { kind: "accepted", value: options.options } : { kind: "refused", refusals: codes };
    case "refused":
      return { kind: "refused", refusals: [...codes, ...options.refusals.map((refused) => refusalOfCore(path, refused))] };
    default: {
      const unexpected: never = options;

      throw new TypeError(`checkTaskWithCore: an outcome outside its type: ${String(unexpected)}`);
    }
  }
}

function codeRefusals(checks: CoreChecks, record: ContractRecord, path: string): readonly HorsiesError[] {
  switch (record.codes.kind) {
    case "open":
      return [];
    case "declared": {
      const checked = checks.parseDeclaredErrorCodes(record.codes.codes);

      return checked.kind === "accepted" ? [] : checked.refusals.map((refused) => refusalOfCore(path, refused));
    }

    default: {
      const unexpected: never = record.codes;

      throw new TypeError(`checkTaskWithCore: codes outside their type: ${String(unexpected)}`);
    }
  }
}

/**
 * The core's cap check of the key horizon of one listed contract under `rules`: none, or the refusal
 * `KEY_HORIZON_ABOVE_RETENTION` at `path`.
 */
export function keyHorizonRefusals(
  checks: CoreChecks,
  rules: NativeSendRules,
  record: ContractRecord,
  route: QueueRoute,
  path: string,
): readonly HorsiesError[] {
  const checked = checks.keyHorizonCheck(rules, record.name, route.queueName, record.keyHorizon);

  switch (checked.kind) {
    case "accepted":
      return [];
    case "refused":
      return [refusalOfCore(path, checked.refusal)];
    default: {
      const unexpected: never = checked;

      throw new TypeError(`keyHorizonRefusals: an outcome outside its type: ${String(unexpected)}`);
    }
  }
}

/** The facts of a contract that its stored options text holds. Pure. */
export function taskOptionsFacts(record: ContractRecord, route: QueueRoute): TaskOptionsFacts {
  return {
    taskName: record.name,
    queue: route.queueName,
    execution: record.execution,
    timeout: millisecondsFact(record.timeout),
    cancelGrace: millisecondsFact(record.cancelGrace),
    retry: retryFacts(record.retry),
    declaredCodes: record.codes.kind === "open" ? { kind: "open" } : { kind: "declared", codes: [...record.codes.codes] },
  };
}

function millisecondsFact(setting: MillisecondsSetting): MillisecondsFact {
  return setting.kind === "set" ? { kind: "set", milliseconds: setting.milliseconds } : { kind: "notSet" };
}

function retryFacts(retry: RetrySetting): RetryFacts {
  switch (retry.kind) {
    case "noRetry":
      return { kind: "noRetry" };
    case "fixed":
      return {
        kind: "fixed",
        intervalsSeconds: [...retry.intervalsSeconds],
        jitter: retry.jitter,
        retryFor: [...retry.retryFor],
      };
    case "exponential":
      return {
        kind: "exponential",
        baseSeconds: retry.baseSeconds,
        maxRetries: retry.maxRetries,
        jitter: retry.jitter,
        maxDelay: retry.maxDelay.kind === "seconds" ? { kind: "seconds", seconds: retry.maxDelay.seconds } : { kind: "noCap" },
        retryFor: [...retry.retryFor],
      };
    default: {
      const unexpected: never = retry;

      throw new TypeError(`taskOptionsFacts: a retry policy outside its type: ${String(unexpected)}`);
    }
  }
}

/** The refusal of a core refusal at `path`. A code that the catalog does not hold is a defect: `TypeError`. Pure. */
export function refusalOfCore(path: string, refused: CoreRefusal): HorsiesError {
  return refusal(catalogCode(refused.code), path, [refused.message, ...refused.notes].join("; "), helpLines(refused.help));
}

/** The help lines of a core refusal: none, or its one line. Pure. */
function helpLines(help: RefusalHelp): readonly string[] {
  switch (help.kind) {
    case "noHelp":
      return [];
    case "help":
      return [help.line];
    default: {
      const unexpected: never = help;

      throw new TypeError(`refusalOfCore: a help outside its type: ${String(unexpected)}`);
    }
  }
}

function catalogCode(code: string): HorsiesErrorCode {
  if (!CATALOG_CODES.has(code)) {
    throw new TypeError(`refusalOfCore: the core gave the code ${code}, which the generated catalog does not hold`);
  }

  // SAFETY: the set of the generated catalog holds the code, checked on the line above.
  return code as HorsiesErrorCode;
}
