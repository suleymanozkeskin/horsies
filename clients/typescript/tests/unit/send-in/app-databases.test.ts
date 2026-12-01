// The app databases of an app: the parse of the entries (the core checks the names: `checkAppDatabases`), a value that
// no constructor made, the lookup of a name, and the manifest map.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AppDatabase,
  type AppDatabase as AppDatabaseValue,
  appDatabasesManifest,
  lookupAppDatabase,
  NO_APP_DATABASES,
  parseAppDatabases,
} from "../../../horsies/src/send-in/app-databases.ts";

describe("a set of app databases", () => {
  test("the entries give a set with the names in name order, its lookup and its manifest map", () => {
    const databases = parseAppDatabases({
      reporting: AppDatabase.sameAsHorsiesDatabase(),
      core: AppDatabase.sameAsHorsiesDatabase(),
    });

    assert.deepEqual(databases.names, ["core", "reporting"]);
    assert.deepEqual(lookupAppDatabase(databases, "core"), { kind: "declared", name: "core" });
    assert.deepEqual(lookupAppDatabase(databases, "billing"), { kind: "notDeclared", declared: ["core", "reporting"] });
    assert.deepEqual(appDatabasesManifest(databases), {
      core: { kind: "SAME_AS_HORSIES_DATABASE" },
      reporting: { kind: "SAME_AS_HORSIES_DATABASE" },
    });
  });

  test("the parse leaves the name rule to the core: a name outside it is kept for the core's check", () => {
    assert.deepEqual(parseAppDatabases({ Core: AppDatabase.sameAsHorsiesDatabase() }).names, ["Core"]);
  });

  test("a value that no constructor made is a TypeError that names the entry", () => {
    // SAFETY: a JavaScript caller can pass any value; the test passes a plain object on purpose.
    const forged = {} as AppDatabaseValue;

    assert.throws(() => parseAppDatabases({ core: forged }), /entry "core"/u);
  });

  test("the set of no app databases declares no name", () => {
    assert.deepEqual(NO_APP_DATABASES.names, []);
    assert.deepEqual(lookupAppDatabase(NO_APP_DATABASES, "core"), { kind: "notDeclared", declared: [] });
  });
});
