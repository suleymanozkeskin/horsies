// The app databases of an app: the databases whose transactions `app.sendIn` joins, each by a name that the app
// declares. `AppDatabases.parse` is the one boundary that checks the entries; the app config takes only its value.
//
// - A name is 1 to `APP_DATABASE_NAME_MAX_BYTES` bytes of `[a-z][a-z0-9_]*`: the PostgreSQL identifier limit (the
//   core's `AppDatabaseName`).
// - An app declares at most `MAX_APP_DATABASES` entries (the core's `MAX_APP_DATABASES`).
// - `AppDatabase.sameAsHorsiesDatabase()` is the one location of this build: the caller's transaction runs on the
//   horsies database itself, so the send's statement joins it directly. The value is opaque: a later location is one
//   more constructor, and no caller matches on it.
//
// The rules are the core's (`core/src/core/config/app_databases.rs`). They are checked here in TypeScript because the
// config of a seat isolate is parsed without the addon; the bridge checks the name again at each send.

import { isObjectLike } from "../codec/values.ts";
import { err, ok, type Result } from "../wire/result.ts";

/** The longest app database name in bytes: `NAMEDATALEN` - 1 of PostgreSQL. */
export const APP_DATABASE_NAME_MAX_BYTES = 63;

/** The most app databases that one app declares. */
export const MAX_APP_DATABASES = 64;

declare const appDatabaseBrand: unique symbol;

/** Where an app database is. Opaque: build it with `AppDatabase.sameAsHorsiesDatabase()`. */
export type AppDatabase = { readonly [appDatabaseBrand]: "AppDatabase" };

/** The location of an app database, inside the package. */
type AppDatabaseLocation = { readonly kind: "sameAsHorsiesDatabase" };

/** The location of each value that a constructor of `AppDatabase` made. */
const LOCATIONS = new WeakMap<object, AppDatabaseLocation>();

const SAME_AS_HORSIES_DATABASE: AppDatabaseLocation = Object.freeze({ kind: "sameAsHorsiesDatabase" });

/** The constructors of `AppDatabase`. */
export const AppDatabase: {
  /** The app's tables are in the horsies database: a send joins the caller's transaction on it directly. */
  readonly sameAsHorsiesDatabase: () => AppDatabase;
} = Object.freeze({
  sameAsHorsiesDatabase: (): AppDatabase => {
    const value = Object.freeze({});

    LOCATIONS.set(value, SAME_AS_HORSIES_DATABASE);

    // SAFETY: the brand is the fact that a constructor of this module made the value, recorded in `LOCATIONS`.
    return value as AppDatabase;
  },
});

/** Why a text is not an app database name. Names the rule, never the text. */
export type AppDatabaseNameRefused =
  | { readonly kind: "empty" }
  | { readonly kind: "tooLong"; readonly givenBytes: number }
  | { readonly kind: "firstNotLowercaseLetter" }
  | { readonly kind: "invalidByte"; readonly position: number };

/** Why a set of app database entries is refused. */
export type AppDatabasesRefused =
  | {
      /** The entry `name` breaks the name rule. */
      readonly kind: "name";
      readonly name: string;
      readonly cause: AppDatabaseNameRefused;
    }
  | { readonly kind: "tooMany"; readonly given: number }
  | {
      /** The value of the entry `name` is not a value of an `AppDatabase` constructor. */
      readonly kind: "notAnAppDatabase";
      readonly name: string;
    };

declare const appDatabasesBrand: unique symbol;

/** The app databases that an app declares: each name once, at most `MAX_APP_DATABASES`. Frozen. */
export type AppDatabases = {
  /** The declared names, in name order. */
  readonly names: readonly string[];
  readonly [appDatabasesBrand]: "AppDatabases";
};

/** The declared set of each `AppDatabases` value, inside the package. */
const DECLARED = new WeakMap<object, ReadonlyMap<string, AppDatabaseLocation>>();

/** The set of `entries` by name, or the first refusal in name order. Pure. */
function parseAppDatabases(entries: Readonly<Record<string, AppDatabase>>): Result<AppDatabases, AppDatabasesRefused> {
  const names = Object.keys(entries).sort();

  if (names.length > MAX_APP_DATABASES) {
    return err({ kind: "tooMany", given: names.length });
  }

  const declared = new Map<string, AppDatabaseLocation>();

  for (const name of names) {
    const refused = appDatabaseNameRefusal(name);

    if (refused !== undefined) {
      return err({ kind: "name", name, cause: refused });
    }

    const location = LOCATIONS.get(Object(entries[name]));

    if (location === undefined) {
      return err({ kind: "notAnAppDatabase", name });
    }

    declared.set(name, location);
  }

  return ok(appDatabasesOf(declared));
}

/** The value of a checked set. Pure. */
function appDatabasesOf(declared: ReadonlyMap<string, AppDatabaseLocation>): AppDatabases {
  const value = Object.freeze({ names: Object.freeze([...declared.keys()]) });

  DECLARED.set(value, declared);

  // SAFETY: the brand is the fact that `parseAppDatabases` checked the set, recorded in `DECLARED`.
  return value as AppDatabases;
}

/** The set of an app that declares no app database. */
const NO_APP_DATABASES: AppDatabases = appDatabasesOf(new Map());

/** The parser of app database sets. */
export const AppDatabases: {
  /**
   * The set of `entries`, by name, or why it is refused: a name outside 1 to 63 bytes of `[a-z][a-z0-9_]*`, more
   * than 64 entries, or a value that no `AppDatabase` constructor made. Pure.
   */
  readonly parse: (entries: Readonly<Record<string, AppDatabase>>) => Result<AppDatabases, AppDatabasesRefused>;
  /** The set of an app that declares no app database: every `app.sendIn` is refused with `APP_DATABASE_NOT_DECLARED`. */
  readonly none: () => AppDatabases;
} = Object.freeze({ parse: parseAppDatabases, none: () => NO_APP_DATABASES });

/** Why `text` is not an app database name, or nothing for a name. Pure. */
export function appDatabaseNameRefusal(text: string): AppDatabaseNameRefused | undefined {
  const bytes = new TextEncoder().encode(text);
  const first = bytes[0];

  if (first === undefined) {
    return { kind: "empty" };
  }

  if (bytes.length > APP_DATABASE_NAME_MAX_BYTES) {
    return { kind: "tooLong", givenBytes: bytes.length };
  }

  if (!isLowercaseLetter(first)) {
    return { kind: "firstNotLowercaseLetter" };
  }

  const position = bytes.findIndex((byte) => !(isLowercaseLetter(byte) || isDigit(byte) || byte === UNDERSCORE));

  return position === -1 ? undefined : { kind: "invalidByte", position };
}

const LOWERCASE_A = 0x61;
const LOWERCASE_Z = 0x7a;
const DIGIT_0 = 0x30;
const DIGIT_9 = 0x39;
const UNDERSCORE = 0x5f;

function isLowercaseLetter(byte: number): boolean {
  return byte >= LOWERCASE_A && byte <= LOWERCASE_Z;
}

function isDigit(byte: number): boolean {
  return byte >= DIGIT_0 && byte <= DIGIT_9;
}

/** The text of a refusal of a set of entries. Pure. */
export function appDatabasesRefusedText(refused: AppDatabasesRefused): string {
  switch (refused.kind) {
    case "name":
      return `app database ${JSON.stringify(refused.name)}: ${nameRefusedText(refused.cause)}`;
    case "tooMany":
      return `an app declares at most ${String(MAX_APP_DATABASES)} app databases; it declares ${String(refused.given)}`;
    case "notAnAppDatabase":
      return `app database ${JSON.stringify(refused.name)}: the value is not made by AppDatabase.sameAsHorsiesDatabase()`;
    default: {
      const unexpected: never = refused;

      throw new TypeError(`appDatabasesRefusedText: a refusal outside its type: ${String(unexpected)}`);
    }
  }
}

function nameRefusedText(refused: AppDatabaseNameRefused): string {
  switch (refused.kind) {
    case "empty":
      return "an app database name is not empty";
    case "tooLong":
      return `an app database name has at most ${String(APP_DATABASE_NAME_MAX_BYTES)} bytes; the name has ${String(refused.givenBytes)}`;
    case "firstNotLowercaseLetter":
      return "an app database name starts with a lowercase ASCII letter";
    case "invalidByte":
      return `byte ${String(refused.position)} of an app database name is not a lowercase ASCII letter, a digit or _`;
    default: {
      const unexpected: never = refused;

      throw new TypeError(`nameRefusedText: a refusal outside its type: ${String(unexpected)}`);
    }
  }
}

/** Whether an app declares a name: the declared entry, or the names that it declares. */
export type AppDatabaseLookup =
  | { readonly kind: "declared"; readonly name: string }
  | { readonly kind: "notDeclared"; readonly declared: readonly string[] };

/**
 * The entry `name` of `databases`. A set that `AppDatabases.parse` did not make is a defect of the caller's code:
 * `TypeError` (the config type takes only a parsed set). Pure.
 */
export function lookupAppDatabase(databases: AppDatabases, name: string): AppDatabaseLookup {
  const declared = DECLARED.get(databases);

  if (declared === undefined) {
    throw new TypeError("appDatabases: the value is not made by AppDatabases.parse or AppDatabases.none");
  }

  return declared.has(name) ? { kind: "declared", name } : { kind: "notDeclared", declared: databases.names };
}

/** The manifest text of one location (the core's `AppDatabaseManifest`). */
const LOCATION_KIND: { readonly [K in AppDatabaseLocation["kind"]]: string } = {
  sameAsHorsiesDatabase: "SAME_AS_HORSIES_DATABASE",
};

/**
 * The core's JSON form of a set: the manifest map of the core's `AppConfig.app_databases`,
 * `{"core": {"kind": "SAME_AS_HORSIES_DATABASE"}}`. A set that `AppDatabases.parse` did not make is a defect of the
 * caller's code: `TypeError`. Pure.
 */
export function appDatabasesManifest(databases: AppDatabases): { readonly [name: string]: { readonly kind: string } } {
  const declared = DECLARED.get(databases);

  if (declared === undefined) {
    throw new TypeError("appDatabases: the value is not made by AppDatabases.parse or AppDatabases.none");
  }

  return Object.fromEntries([...declared].map(([name, location]) => [name, { kind: LOCATION_KIND[location.kind] }]));
}

/** Whether `value` is a set that `AppDatabases.parse` or `AppDatabases.none` made. Pure. */
export function isAppDatabases(value: unknown): value is AppDatabases {
  return isObjectLike(value) && DECLARED.has(value);
}
