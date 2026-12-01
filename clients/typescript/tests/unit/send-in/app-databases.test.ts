// The app databases of an app: the name rule of each entry (the core's `AppDatabaseName` cases), the bound of the
// entries, a value that no constructor made, and the lookup of a name.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  APP_DATABASE_NAME_MAX_BYTES,
  AppDatabase,
  type AppDatabase as AppDatabaseValue,
  appDatabaseNameRefusal,
  appDatabasesManifest,
  appDatabasesRefusedText,
  lookupAppDatabase,
  MAX_APP_DATABASES,
  NO_APP_DATABASES,
  parseAppDatabases,
} from "../../../horsies/src/send-in/app-databases.ts";

describe("the name of an app database", () => {
  test("a name of the rule has no refusal", () => {
    for (const name of ["core", "a", "app_2", "a".repeat(APP_DATABASE_NAME_MAX_BYTES)]) {
      assert.equal(appDatabaseNameRefusal(name), undefined, name);
    }
  });

  test("each break of the rule has its cause", () => {
    assert.deepEqual(appDatabaseNameRefusal(""), { kind: "empty" });
    assert.deepEqual(appDatabaseNameRefusal("a".repeat(APP_DATABASE_NAME_MAX_BYTES + 1)), {
      kind: "tooLong",
      givenBytes: APP_DATABASE_NAME_MAX_BYTES + 1,
    });

    for (const name of ["1core", "_core", "Core"]) {
      assert.deepEqual(appDatabaseNameRefusal(name), { kind: "firstNotLowercaseLetter" }, name);
    }

    assert.deepEqual(appDatabaseNameRefusal("coRe"), { kind: "invalidByte", position: 2 });
    assert.deepEqual(appDatabaseNameRefusal("co-re"), { kind: "invalidByte", position: 2 });
    assert.deepEqual(appDatabaseNameRefusal("coré"), { kind: "invalidByte", position: 3 });
  });
});

describe("a set of app databases", () => {
  test("the entries of the rule give a set with the names in name order", () => {
    const parsed = parseAppDatabases({
      reporting: AppDatabase.sameAsHorsiesDatabase(),
      core: AppDatabase.sameAsHorsiesDatabase(),
    });

    assert.ok(parsed.ok);
    assert.deepEqual(parsed.value.names, ["core", "reporting"]);
    assert.deepEqual(lookupAppDatabase(parsed.value, "core"), { kind: "declared", name: "core" });
    assert.deepEqual(lookupAppDatabase(parsed.value, "billing"), { kind: "notDeclared", declared: ["core", "reporting"] });
    assert.deepEqual(appDatabasesManifest(parsed.value), {
      core: { kind: "SAME_AS_HORSIES_DATABASE" },
      reporting: { kind: "SAME_AS_HORSIES_DATABASE" },
    });
  });

  test("an entry name outside the rule is refused with the name and the cause", () => {
    const parsed = parseAppDatabases({ Core: AppDatabase.sameAsHorsiesDatabase() });

    assert.deepEqual(parsed, { ok: false, error: { kind: "name", name: "Core", cause: { kind: "firstNotLowercaseLetter" } } });
    assert.ok(!parsed.ok);
    assert.equal(appDatabasesRefusedText(parsed.error), 'app database "Core": an app database name starts with a lowercase ASCII letter');
  });

  test("more entries than the bound are refused with their count", () => {
    const entries = Object.fromEntries(
      Array.from({ length: MAX_APP_DATABASES + 1 }, (_, index) => [`db_${String(index)}`, AppDatabase.sameAsHorsiesDatabase()]),
    );

    assert.deepEqual(parseAppDatabases(entries), { ok: false, error: { kind: "tooMany", given: MAX_APP_DATABASES + 1 } });
  });

  test("a value that no constructor made is refused", () => {
    // SAFETY: a JavaScript caller can pass any value; the test passes a plain object on purpose.
    const forged = {} as AppDatabaseValue;

    assert.deepEqual(parseAppDatabases({ core: forged }), { ok: false, error: { kind: "notAnAppDatabase", name: "core" } });
  });

  test("the set of no app databases declares no name", () => {
    assert.deepEqual(NO_APP_DATABASES.names, []);
    assert.deepEqual(lookupAppDatabase(NO_APP_DATABASES, "core"), { kind: "notDeclared", declared: [] });
  });
});
