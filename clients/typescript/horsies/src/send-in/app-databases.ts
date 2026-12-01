// The app databases of an app: the databases whose transactions `app.sendIn` joins, each by a name that the app
// declares in `appDatabases` of its config.
//
// - The core owns the rules of the entries: the name rule and the bound of the count (`AppDatabases::new`).
//   `Horsies.create` refuses a set through the core's check
//   (`checkAppDatabases` of the bridge, before the core reads the config text), with the core's code of the rule
//   (`CONFIG_INVALID_APP_DATABASES`). The parse here checks only what the core cannot see: each value is a value of an
//   `AppDatabase` constructor.
// - `AppDatabase.sameAsHorsiesDatabase()` is the one location of this build: the caller's transaction runs on the
//   horsies database itself, so the send's statement joins it directly. The value is opaque: a later location is one
//   more constructor, and no caller matches on it.
// - A seat isolate builds the app with no addon, so it runs no core check: the main thread of its process checked
//   the same config, and the bridge checks the name again at each send.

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

declare const appDatabasesBrand: unique symbol;

/** The app databases that an app declares, by name. Only the parser makes it. */
export type AppDatabases = {
  /** The declared names, in name order. */
  readonly names: readonly string[];
  readonly [appDatabasesBrand]: "AppDatabases";
};

/** The declared set of each `AppDatabases` value, inside the package. */
const DECLARED = new WeakMap<object, ReadonlyMap<string, AppDatabaseLocation>>();

/**
 * The set of `entries` by name. The core checks the names and the count (`checkAppDatabases`); a value that no
 * `AppDatabase` constructor made is outside its type: `TypeError`. Pure.
 */
export function parseAppDatabases(entries: Readonly<Record<string, AppDatabase>>): AppDatabases {
  const declared = new Map<string, AppDatabaseLocation>();

  for (const name of Object.keys(entries).sort()) {
    const location = LOCATIONS.get(Object(entries[name]));

    if (location === undefined) {
      throw new TypeError(
        `appDatabases: the value of the entry ${JSON.stringify(name)} is not made by AppDatabase.sameAsHorsiesDatabase()`,
      );
    }

    declared.set(name, location);
  }

  return appDatabasesOf(declared);
}

/** The value of a parsed set. Pure. */
function appDatabasesOf(declared: ReadonlyMap<string, AppDatabaseLocation>): AppDatabases {
  const value = Object.freeze({ names: Object.freeze([...declared.keys()]) });

  DECLARED.set(value, declared);

  // SAFETY: the brand is the fact that `parseAppDatabases` built the set, recorded in `DECLARED`.
  return value as AppDatabases;
}

/** The set of an app that declares no app database. */
export const NO_APP_DATABASES: AppDatabases = appDatabasesOf(new Map());

/** Whether an app declares a name: the declared entry, or the names that it declares. */
export type AppDatabaseLookup =
  | { readonly kind: "declared"; readonly name: string }
  | { readonly kind: "notDeclared"; readonly declared: readonly string[] };

/** The entry `name` of `databases`. A set that `parseAppDatabases` did not make is a defect of the package. Pure. */
export function lookupAppDatabase(databases: AppDatabases, name: string): AppDatabaseLookup {
  const declared = DECLARED.get(databases);

  if (declared === undefined) {
    throw new TypeError("appDatabases: a set that parseAppDatabases did not make");
  }

  return declared.has(name) ? { kind: "declared", name } : { kind: "notDeclared", declared: databases.names };
}

/** The manifest text of one location (the core's `AppDatabaseManifest`). */
const LOCATION_KIND: { readonly [K in AppDatabaseLocation["kind"]]: string } = {
  sameAsHorsiesDatabase: "SAME_AS_HORSIES_DATABASE",
};

/**
 * The core's JSON form of a set: the manifest map of the core's `AppConfig.app_databases`,
 * `{"core": {"kind": "SAME_AS_HORSIES_DATABASE"}}`. A set that `parseAppDatabases` did not make is a defect of the
 * package. Pure.
 */
export function appDatabasesManifest(databases: AppDatabases): { readonly [name: string]: { readonly kind: string } } {
  const declared = DECLARED.get(databases);

  if (declared === undefined) {
    throw new TypeError("appDatabases: a set that parseAppDatabases did not make");
  }

  return Object.fromEntries([...declared].map(([name, location]) => [name, { kind: LOCATION_KIND[location.kind] }]));
}
