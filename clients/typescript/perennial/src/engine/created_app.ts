// The app that a function of a user module creates. The command, a child of the worker and a thread seat of a child load the
// module again, and each of them calls the function. Loads no addon.

import type { InvalidConfig } from "../api/types.ts";
import type { Definitions, Perennial } from "./types.ts";

/** An app of `Perennial.create`, with the definitions that it was created with. */
export type AppOfCreate = Perennial & { readonly _definitions: Definitions };

/** What a function that must return the result of `Perennial.create` gave. */
export type CreatedApp =
  | { readonly kind: "CREATED"; readonly app: AppOfCreate }
  | { readonly kind: "REFUSED"; readonly refusal: InvalidConfig }
  /** `returned` names the kind of the value: the function returned something else. */
  | { readonly kind: "NO_CREATE_RESULT"; readonly returned: string };

/** Whether `value` is a value of `Definitions`: only that value has the list `_tasks`. Pure. */
export function isDefinitions(value: unknown): value is Definitions {
  return value instanceof Object && "_tasks" in value && Array.isArray(value._tasks);
}

/** Whether `value` is an app: `Perennial.create` defines `_definitions`, not enumerable, on every app that it returns, and
 * nothing else does. Pure. */
export function isApp(value: unknown): value is AppOfCreate {
  return value instanceof Object && "_definitions" in value && isDefinitions(value._definitions);
}

function isInvalidConfig(value: unknown): value is InvalidConfig {
  return value instanceof Object && "code" in value && value.code === "INVALID_CONFIG" && "problems" in value && Array.isArray(value.problems);
}

function kindOf(value: unknown): string {
  if (value === null) {
    return "null";
  }

  return value instanceof Promise ? "a promise" : typeof value;
}

/** Calls `build` with no argument and reads its answer. An error that `build` throws leaves this function. */
export function appCreatedBy(build: () => unknown): CreatedApp {
  const answer = build();

  if (answer instanceof Object && "kind" in answer) {
    if (answer.kind === "OK" && "value" in answer && isApp(answer.value)) {
      return { kind: "CREATED", app: answer.value };
    }

    if (answer.kind === "ERR" && "error" in answer && isInvalidConfig(answer.error)) {
      return { kind: "REFUSED", refusal: answer.error };
    }
  }

  if (answer instanceof Promise) {
    answer.catch(() => undefined);
  }

  return { kind: "NO_CREATE_RESULT", returned: kindOf(answer) };
}

/** Whether `value` is a function: `appCreatedBy` calls it with no argument. Pure. */
export function isFunction(value: unknown): value is () => unknown {
  return typeof value === "function";
}
