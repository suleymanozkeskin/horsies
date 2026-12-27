// What `perennial check`, `perennial worker` and a child of the worker command read of the module that the command names.
//
// The app is the one source of its definitions: a worker serves the definitions that its app was created with, so each
// child of it and `check` read the same ones. The export `definitions` is for a module that exports no app. Loads no addon.

import type { Definitions, Perennial } from "../engine/types.ts";

type ModuleExports = Readonly<Record<string, unknown>>;

/** The app that a module exports. */
export interface AppExport {
  readonly name: "app" | "default";
  readonly app: Perennial;
  /** The definitions that the app was created with. */
  readonly definitions: Definitions;
}

/** The definitions that a module exports by themselves. */
export interface DefinitionsExport {
  readonly name: "definitions" | "default";
  readonly definitions: Definitions;
}

/** Whether `value` is a value of `Definitions`: only that value has the list `_tasks`. Pure. */
function isDefinitions(value: unknown): value is Definitions {
  return value instanceof Object && "_tasks" in value && Array.isArray(value._tasks);
}

/** Whether `value` is an app: `Perennial.create` defines `_definitions`, not enumerable, on every app that it returns, and
 * nothing else does. Pure. */
function isApp(value: unknown): value is Perennial & { readonly _definitions: Definitions } {
  return value instanceof Object && "_definitions" in value && isDefinitions(value._definitions);
}

/** The app of the export `app`, else of `default`; `undefined` when neither is an app of `Perennial.create`. Pure. */
export function appExportOf(exports: ModuleExports): AppExport | undefined {
  for (const name of ["app", "default"] as const) {
    const value = exports[name];

    if (isApp(value)) {
      return { name, app: value, definitions: value._definitions };
    }
  }

  return undefined;
}

/** The definitions of the export `definitions`, else of `default`; `undefined` when neither is a value of `Definitions`.
 * Pure. */
export function definitionsExportOf(exports: ModuleExports): DefinitionsExport | undefined {
  for (const name of ["definitions", "default"] as const) {
    const value = exports[name];

    if (isDefinitions(value)) {
      return { name, definitions: value };
    }
  }

  return undefined;
}
