// What the commands read of the module that they name: the app is the one source of its definitions, and the export
// `definitions` counts for a module that exports no app. No addon: an app stands for one that `Perennial.create` returned.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Definitions } from "../../perennial/src/index.ts";
import { appExportOf, definitionsExportOf, loadedModuleOf, moduleLocatorOf } from "../../perennial/src/tools/module-exports.ts";

const OF_THE_APP = Definitions({ tasks: [] });
const BESIDE_THE_APP = Definitions({ tasks: [] });

/** An object with the members of an app that the commands look at. */
function appWith(definitions: Definitions): object {
  return Object.defineProperty({ serve: () => undefined }, "_definitions", { value: definitions, enumerable: false });
}

const APP = appWith(OF_THE_APP);

test("the app of a module is its export app, else its default export, with the definitions that it was created with", () => {
  assert.deepEqual(appExportOf({ app: APP, definitions: BESIDE_THE_APP }), { name: "app", app: APP, definitions: OF_THE_APP });
  assert.deepEqual(appExportOf({ default: APP }), { name: "default", app: APP, definitions: OF_THE_APP });
  assert.equal(appExportOf({ app: APP, definitions: BESIDE_THE_APP })?.definitions, OF_THE_APP);
});

test("an export app that Perennial.create did not return is no app, and the default export counts then", () => {
  const webApp = { fetch: () => undefined, serve: () => undefined };

  assert.equal(appExportOf({ app: webApp }), undefined);
  assert.equal(appExportOf({ app: webApp, default: APP })?.name, "default");
  assert.equal(appExportOf({ app: null, default: 42 }), undefined);
  assert.equal(appExportOf({ definitions: OF_THE_APP, default: OF_THE_APP }), undefined);
});

test("the definitions of a module are its export definitions, else a default export that is no app", () => {
  assert.deepEqual(definitionsExportOf({ definitions: BESIDE_THE_APP, default: OF_THE_APP }), { name: "definitions", definitions: BESIDE_THE_APP });
  assert.equal(definitionsExportOf({ default: OF_THE_APP })?.name, "default");
  assert.equal(definitionsExportOf({ default: APP }), undefined);
  assert.equal(definitionsExportOf({ definitions: 42 }), undefined);
  assert.equal(definitionsExportOf({}), undefined);
});

const NO_FILE = (): boolean => false;

test("a locator is a module path, or a module path with the name of an export", () => {
  assert.deepEqual(moduleLocatorOf("src/app.ts", NO_FILE), { kind: "KNOWN_EXPORTS", modulePath: "src/app.ts" });
  assert.deepEqual(moduleLocatorOf("src/app.ts:buildApp", NO_FILE), { kind: "NAMED_EXPORT", modulePath: "src/app.ts", exportName: "buildApp" });
  assert.deepEqual(moduleLocatorOf("C:/jobs/app.ts", NO_FILE), { kind: "KNOWN_EXPORTS", modulePath: "C:/jobs/app.ts" });
});

test("a file whose own name ends as an export does stays a module path", () => {
  assert.deepEqual(moduleLocatorOf("app:one", () => true), { kind: "KNOWN_EXPORTS", modulePath: "app:one" });
});

const REFUSAL = { kind: "INVALID_CALL", code: "INVALID_CONFIG", detail: "1 problem(s)", problems: [{}] };

const NAMED_EXPORTS: ReadonlyArray<readonly [what: string, value: unknown, loaded: unknown]> = [
  ["an app", APP, { kind: "APP", served: { name: "named", app: APP, definitions: OF_THE_APP } }],
  ["definitions", OF_THE_APP, { kind: "DEFINITIONS", exported: { name: "named", definitions: OF_THE_APP } }],
  ["a function that creates an app", () => ({ kind: "OK", value: APP }), { kind: "APP", served: { name: "named", app: APP, definitions: OF_THE_APP } }],
  ["a function whose app is refused", () => ({ kind: "ERR", error: REFUSAL }), { kind: "REFUSED", refusal: REFUSAL }],
  ["a function that returns a number", () => 7, { kind: "NO_CREATE_RESULT", returned: "number" }],
  ["an async function", async () => ({ kind: "OK", value: APP }), { kind: "NO_CREATE_RESULT", returned: "a promise" }],
  ["another value", 42, { kind: "NONE" }],
  ["no value", undefined, { kind: "NONE" }],
];

for (const [what, value, loaded] of NAMED_EXPORTS) {
  test(`the named export of a module: ${what}`, () => {
    assert.deepEqual(loadedModuleOf({ named: value, app: APP }, { kind: "NAMED_EXPORT", modulePath: "app.ts", exportName: "named" }), loaded);
  });
}

test("a locator with no export name calls no function of the module", () => {
  const fails = (): never => assert.fail("the function was called");

  assert.deepEqual(loadedModuleOf({ app: fails, buildApp: fails }, { kind: "KNOWN_EXPORTS", modulePath: "app.ts" }), { kind: "NONE" });
});

test("a rejected promise from a named function triggers no unhandled rejection", async () => {
  const unhandled: unknown[] = [];

  const onUnhandled = (reason: unknown): void => {
    unhandled.push(reason);
  };

  process.on("unhandledRejection", onUnhandled);

  try {
    const loaded = loadedModuleOf(
      {
        named: async () => {
          throw new Error("missing DATABASE_URL");
        },
      },
      { kind: "NAMED_EXPORT", modulePath: "app.ts", exportName: "named" },
    );

    assert.deepEqual(loaded, { kind: "NO_CREATE_RESULT", returned: "a promise" });

    await new Promise<void>((resolve) => {
      setTimeout(resolve, 0);
    });

    assert.deepEqual(unhandled, []);
  } finally {
    process.off("unhandledRejection", onUnhandled);
  }
});
