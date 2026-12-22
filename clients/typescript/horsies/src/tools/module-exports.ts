// What `horsies check`, `horsies worker` and a child of the worker command read of the module that the command names.
//
// The app is the one source of its definitions: a worker serves the definitions that its app was created with, so each
// child of it and `check` read the same ones. The export `definitions` is for a module that exports no app. Loads no addon.

import type { Definitions, Horsies } from "../engine/types.ts";

type ModuleExports = Readonly<Record<string, unknown>>;

/** The app that a module exports. */
export interface AppExport {
  readonly name: "app" | "default";
  readonly app: Horsies;
  /** The definitions that the app was created with. */
  readonly definitions: Definitions;
}

/** The definitions that a module exports by themselves. */
export interface DefinitionsExport {
  readonly name: "definitions" | "default";
  readonly definitions: Definitions;
}

/** The app of the export `app`, else of `default`; `undefined` when neither is an app of `Horsies.create`. Pure. */
export function appExportOf(exports: ModuleExports): AppExport | undefined {
  for (const name of ["app", "default"] as const) {
    const value = exports[name];

    if (value instanceof Object && "_definitions" in value) {
      // SAFETY: `Horsies.create` defines `_definitions`, not enumerable, on every app it returns, and nothing else does.
      return { name, app: value as unknown as Horsies, definitions: value._definitions as Definitions };
    }
  }

  return undefined;
}

/** The definitions of the export `definitions`, else of `default`; `undefined` when neither is a value of `Definitions`.
 * Pure. */
export function definitionsExportOf(exports: ModuleExports): DefinitionsExport | undefined {
  for (const name of ["definitions", "default"] as const) {
    const value = exports[name];

    if (value instanceof Object && "_tasks" in value) {
      // SAFETY: only the value that `Definitions` returns has `_tasks`.
      return { name, definitions: value as unknown as Definitions };
    }
  }

  return undefined;
}
