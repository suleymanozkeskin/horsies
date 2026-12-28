// What the commands read of the module that they name: the app is the one source of its definitions, and the export
// `definitions` counts for a module that exports no app. No addon: an app stands for one that `Perennial.create` returned.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Definitions } from "../../perennial/src/index.ts";
import { appExportOf, definitionsExportOf } from "../../perennial/src/tools/module-exports.ts";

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
