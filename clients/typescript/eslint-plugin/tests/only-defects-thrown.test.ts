// The cases of `only-defects-thrown`, one per outcome of the rule. Each case is linted as tests/fixtures/file.ts in the
// project of tests/fixtures/tsconfig.json. Runs on Node (`node --test`).

import { after, describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { RuleTester } from "@typescript-eslint/rule-tester";

import { onlyDefectsThrown } from "../src/only-defects-thrown.ts";

RuleTester.afterAll = after;

RuleTester.describe = describe;

RuleTester.it = it;

RuleTester.itOnly = it.only;

const fixtureFolder = fileURLToPath(new URL("fixtures/", import.meta.url));

const ruleTester = new RuleTester({
  languageOptions: {
    parserOptions: { project: "./tsconfig.json", tsconfigRootDir: fixtureFolder },
  },
});

const classes = `
class PerennialDefect extends Error {
  constructor(readonly subject: string, readonly why: string) {
    super(subject + ": " + why);
  }
}
class WireDecodeError extends PerennialDefect {}
class DeeperDefect extends WireDecodeError {}
class Unrelated extends Error {}
`;

const noBoundary = [{ defectClass: "PerennialDefect", boundaries: [] }] as const;

const suspendBoundary = [
  {
    defectClass: "PerennialDefect",
    boundaries: [{ file: "fixtures/file.ts", function: "suspend", reason: "unwinds the body of the user at a wait" }],
  },
] as const;

const privateBoundary = [
  {
    defectClass: "PerennialDefect",
    boundaries: [{ file: "fixtures/file.ts", function: "#suspend", reason: "unwinds the body of the user at a wait" }],
  },
] as const;

ruleTester.run("only-defects-thrown", onlyDefectsThrown, {
  valid: [
    { name: "the defect class", code: `${classes}export function f(): never { throw new PerennialDefect("s", "c"); }`, options: noBoundary },
    { name: "a subclass of the defect class", code: `${classes}export function f(): never { throw new WireDecodeError("s", "c"); }`, options: noBoundary },
    { name: "a subclass of a subclass", code: `${classes}export function f(): never { throw new DeeperDefect("s", "c"); }`, options: noBoundary },
    {
      name: "a function that returns a defect",
      code: `${classes}function why(): PerennialDefect { return new PerennialDefect("s", "c"); }\nexport function f(): never { throw why(); }`,
      options: noBoundary,
    },
    {
      name: "an Error thrown in a named boundary function",
      code: `${classes}export function suspend(): never { throw new Unrelated("unwind"); }`,
      options: suspendBoundary,
    },
    {
      name: "a rethrow in a named boundary method",
      code: `${classes}export const holder = { suspend() { try { return 1; } catch (err) { throw err; } } };`,
      options: suspendBoundary,
    },
    {
      name: "a defect thrown in a private method",
      code: `${classes}export class Holder { #fail(): never { throw new PerennialDefect("s", "c"); } run(): never { return this.#fail(); } }`,
      options: noBoundary,
    },
    {
      name: "an Error thrown in a private method that a boundary names with its `#`",
      code: `${classes}export class Holder { #suspend(): never { throw new Unrelated("unwind"); } run(): never { return this.#suspend(); } }`,
      options: privateBoundary,
    },
    {
      name: "an Error thrown in an arrow function held by a private field that a boundary names with its `#`",
      code: `${classes}export class Holder { #suspend = (): never => { throw new Unrelated("unwind"); }; run(): never { return this.#suspend(); } }`,
      options: privateBoundary,
    },
  ],
  invalid: [
    {
      name: "an Error thrown in a private method that no boundary names",
      code: `${classes}export class Holder { #fail(): never { throw new Unrelated("no"); } run(): never { return this.#fail(); } }`,
      options: privateBoundary,
      errors: [{ messageId: "notADefect", data: { defectClass: "PerennialDefect", function: "#fail" } }],
    },
    {
      name: "an Error thrown in a private field arrow function that no boundary names",
      code: `${classes}export class Holder { #fail = (): never => { throw new Unrelated("no"); }; run(): never { return this.#fail(); } }`,
      options: privateBoundary,
      errors: [{ messageId: "notADefect", data: { defectClass: "PerennialDefect", function: "#fail" } }],
    },
    {
      name: "an Error",
      code: `${classes}export function f(): never { throw new Error("no"); }`,
      options: noBoundary,
      errors: [{ messageId: "notADefect" }],
    },
    {
      name: "a TypeError",
      code: `${classes}export function f(): never { throw new TypeError("no"); }`,
      options: noBoundary,
      errors: [{ messageId: "notADefect" }],
    },
    {
      name: "a class that does not extend the defect class",
      code: `${classes}export function f(): never { throw new Unrelated("no"); }`,
      options: noBoundary,
      errors: [{ messageId: "notADefect" }],
    },
    {
      name: "a rethrow of a caught value",
      code: `${classes}export function f(): void { try { return; } catch (err) { throw err; } }`,
      options: noBoundary,
      errors: [{ messageId: "notADefect" }],
    },
    {
      name: "a string",
      code: `${classes}export function f(): never { throw "no"; }`,
      options: noBoundary,
      errors: [{ messageId: "notADefect" }],
    },
    {
      name: "a union of a defect and an Error",
      code: `${classes}declare const either: PerennialDefect | Error;\nexport function f(): never { throw either; }`,
      options: noBoundary,
      errors: [{ messageId: "notADefect" }],
    },
    {
      name: "a throw outside every function",
      code: `${classes}throw new Unrelated("no");`,
      options: noBoundary,
      errors: [{ messageId: "notADefect", data: { defectClass: "PerennialDefect", function: "<module>" } }],
    },
    {
      name: "a boundary of another function name",
      code: `${classes}export function other(): never { throw new Unrelated("no"); }`,
      options: suspendBoundary,
      errors: [{ messageId: "notADefect" }],
    },
  ],
});
