// The cases of `no-default-value-on-closed-union`, one per outcome of the rule. Each case is linted as tests/fixtures/file.ts in
// the project of tests/fixtures/tsconfig.json. Runs on Node (`node --test`).

import { after, describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { RuleTester } from "@typescript-eslint/rule-tester";

import { noDefaultValueOnClosedUnion } from "../src/no-default-value-on-closed-union.ts";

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

const header = `type Kind = "A" | "B";\ndeclare const kind: Kind;\ndeclare const text: string;\n`;

ruleTester.run("no-default-value-on-closed-union", noDefaultValueOnClosedUnion, {
  valid: [
    { name: "every member named, no default", code: `${header}export function f(): number { switch (kind) { case "A": return 1; case "B": return 2; } }` },
    {
      name: "a default that ends with a never value",
      code: `${header}export function f(): number { switch (kind) { case "A": return 1; case "B": return 2; default: { const unreachable: never = kind; return unreachable; } } }`,
    },
    { name: "a default that throws", code: `${header}export function f(): number { switch (kind) { case "A": return 1; default: throw new Error("no"); } }` },
    { name: "a default that returns nothing", code: `${header}export function f(): void { switch (kind) { case "A": return; default: return; } }` },
    { name: "a switch over a text, which is no closed union", code: `${header}export function f(): number { switch (text) { case "A": return 1; default: return 0; } }` },
    { name: "a switch over a number", code: `declare const n: number;\nexport function f(): number { switch (n) { case 1: return 1; default: return 0; } }` },
    {
      name: "a value returned from a function inside the default",
      code: `${header}export function f(): void { switch (kind) { case "A": return; default: { const g = (): number => 1; g(); return; } } }`,
    },
  ],
  invalid: [
    {
      name: "a default that returns a value for a closed union",
      code: `${header}export function f(): number { switch (kind) { case "A": return 1; default: return 0; } }`,
      errors: [{ messageId: "defaultReturnsValue" }],
    },
    {
      name: "a default that returns a value in a block",
      code: `${header}export function f(): number { switch (kind) { case "A": return 1; case "B": return 2; default: { return 3; } } }`,
      errors: [{ messageId: "defaultReturnsValue" }],
    },
    {
      name: "a default that returns a value under an if",
      code: `${header}export function f(flag: boolean): number { switch (kind) { case "A": return 1; default: if (flag) { return 3; } return 4; } }`,
      errors: [{ messageId: "defaultReturnsValue" }, { messageId: "defaultReturnsValue" }],
    },
    {
      name: "a default for a union with undefined",
      code: `declare const maybe: "A" | undefined;\nexport function f(): number { switch (maybe) { case "A": return 1; default: return 0; } }`,
      errors: [{ messageId: "defaultReturnsValue" }],
    },
  ],
});
