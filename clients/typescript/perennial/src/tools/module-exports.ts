// What `perennial check`, `perennial worker` and a child of the worker command read of the module that the command names.
//
// The app is the one source of its definitions: a worker serves the definitions that its app was created with, so each
// child of it and `check` read the same ones. The export `definitions` is for a module that exports no app. Loads no addon.

import { appCreatedBy, isApp, isDefinitions, isFunction } from "../engine/created_app.ts";
import type { AppOfCreate, CreatedApp } from "../engine/created_app.ts";
import type { Definitions, Perennial } from "../engine/types.ts";

type ModuleExports = Readonly<Record<string, unknown>>;

/** The module of the command line, and which of its exports the command reads. */
export type ModuleLocator =
  /** `app.ts`: the exports with a known name. */
  | { readonly kind: "KNOWN_EXPORTS"; readonly modulePath: string }
  /** `app.ts:buildApp`: the export of that name. */
  | { readonly kind: "NAMED_EXPORT"; readonly modulePath: string; readonly exportName: string };

/** Reads `text` of the command line. `fileExists`: a file whose own name has a colon stays a module path. */
export function moduleLocatorOf(text: string, fileExists: (path: string) => boolean): ModuleLocator {
  const named = /^(?<modulePath>.+):(?<exportName>[\p{ID_Start}$_][\p{ID_Continue}$]*)$/u.exec(text)?.groups;
  const { modulePath, exportName } = named ?? {};

  if (modulePath === undefined || exportName === undefined || fileExists(text)) {
    return { kind: "KNOWN_EXPORTS", modulePath: text };
  }

  return { kind: "NAMED_EXPORT", modulePath, exportName };
}

/** The app that a module exports, or that its exported function creates. */
export interface AppExport {
  readonly name: string;
  readonly app: Perennial;
  /** The definitions that the app was created with. */
  readonly definitions: Definitions;
}

/** The definitions that a module exports by themselves. */
export interface DefinitionsExport {
  readonly name: string;
  readonly definitions: Definitions;
}

/** What a command reads of a module. */
export type LoadedModule =
  | { readonly kind: "APP"; readonly served: AppExport }
  | { readonly kind: "DEFINITIONS"; readonly exported: DefinitionsExport }
  | Exclude<CreatedApp, { readonly kind: "CREATED" }>
  | { readonly kind: "NONE" };

function servedApp(name: string, app: AppOfCreate): LoadedModule {
  return { kind: "APP", served: { name, app, definitions: app._definitions } };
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

function namedExportOf(exports: ModuleExports, name: string): LoadedModule {
  const value = exports[name];

  if (isApp(value)) {
    return servedApp(name, value);
  }

  if (isDefinitions(value)) {
    return { kind: "DEFINITIONS", exported: { name, definitions: value } };
  }

  if (!isFunction(value)) {
    return { kind: "NONE" };
  }

  const created = appCreatedBy(value);

  return created.kind === "CREATED" ? servedApp(name, created.app) : created;
}

/** The app or the definitions that `locator` names in the `exports` of its module. An exported function that the locator
 * names is called; an error that it throws leaves this function. */
export function loadedModuleOf(exports: ModuleExports, locator: ModuleLocator): LoadedModule {
  if (locator.kind === "NAMED_EXPORT") {
    return namedExportOf(exports, locator.exportName);
  }

  const served = appExportOf(exports);

  if (served !== undefined) {
    return { kind: "APP", served };
  }

  const exported = definitionsExportOf(exports);

  return exported === undefined ? { kind: "NONE" } : { kind: "DEFINITIONS", exported };
}
