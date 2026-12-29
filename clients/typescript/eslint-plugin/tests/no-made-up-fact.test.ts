// The cases of `no-made-up-fact`, one per outcome of the rule. The rule reads the syntax only. Runs on Node (`node --test`).

import { after, describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { RuleTester } from "@typescript-eslint/rule-tester";

import { noMadeUpFact } from "../src/no-made-up-fact.ts";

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

const header = `declare const raw: { readonly name?: string; readonly count?: number; readonly list?: readonly string[] };\n`;

const allowedReason = "A documented default of an option of the API: a call that leaves it out gets this value.";

ruleTester.run("no-made-up-fact", noMadeUpFact, {
  valid: [
    { name: "a typeof test that picks between two values", code: `declare const v: unknown;\ndeclare const other: string;\nexport const a = typeof v === "string" ? v : other;` },
    { name: "a chain of presence tests that falls back to another value", code: `${header}declare const other: number;\nexport const a = raw.count !== undefined && raw.count >= 1 ? raw.count : other;` },
    { name: "a function that returns a date that is there", code: `declare const ms: number;\nexport function when(): Date {\n  return new Date(ms);\n}` },
    { name: "a value that is there, read without a default", code: `${header}export const a = raw.name;` },
    { name: "a fallback that is another value", code: `${header}declare const other: string;\nexport const a = raw.name ?? other;` },
    { name: "a fallback to null", code: `${header}export const a = raw.name ?? null;` },
    { name: "a fallback to undefined", code: `${header}export const a = raw.name ?? undefined;` },
    { name: "a conditional that picks between two values", code: `${header}export const a = raw.count === undefined ? raw.name : raw.list;` },
    { name: "a conditional with a test that is no missing-value test", code: `declare const flag: boolean;\nexport const a = flag ? "A" : "B";` },
    { name: "an optional property left out by a spread", code: `${header}export const a = { ...(raw.name !== undefined ? { name: raw.name } : {}) };` },
    { name: "a fallback to a template with a placeholder", code: `${header}export const a = raw.name ?? \`n:\${raw.count}\`;` },
    {
      name: "an allowed site with its reason",
      code: `${header}export const a = raw.name ?? "default";`,
      options: [{ allowed: [{ text: 'raw.name ?? "default"', reason: allowedReason }] }],
    },
    {
      name: "an allowed site that spans lines",
      code: `${header}export const a = raw.name ??\n  "default";`,
      options: [{ allowed: [{ text: 'raw.name ?? "default"', reason: allowedReason }] }],
    },
  ],
  invalid: [
    { name: "a chain of presence tests joined by && that falls back to zero", code: `${header}export const a = raw.count !== undefined && raw.count >= 1 ? raw.count : 0;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "a chain of missing tests joined by || that takes an empty text", code: `${header}export const a = raw.name === undefined || raw.count === undefined ? "" : raw.name;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "a typeof test with an empty text", code: `declare const v: unknown;\nexport const a = typeof v === "string" ? v : "";`, errors: [{ messageId: "madeUpFact" }] },
    { name: "a typeof test of the other form with zero", code: `declare const v: unknown;\nexport const a = typeof v !== "number" ? 0 : v;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "a typeof undefined test with a text", code: `declare const v: string | undefined;\nexport const a = typeof v === "undefined" ? "none" : v;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "a function that returns the epoch", code: `export function when(): Date {\n  return new Date(0);\n}`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? an empty text", code: `${header}export const a = raw.name ?? "";`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? a text", code: `${header}export const a = raw.name ?? "UNKNOWN";`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? zero", code: `${header}export const a = raw.count ?? 0;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? a negative number", code: `${header}export const a = raw.count ?? -1;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? false", code: `declare const flag: boolean | undefined;\nexport const a = flag ?? false;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? an empty array", code: `${header}export const a = raw.list ?? [];`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? an empty object", code: `declare const o: Record<string, number> | undefined;\nexport const a = o ?? {};`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? a template without placeholder", code: `${header}export const a = raw.name ?? \`none\`;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "?? the epoch", code: `declare const t: Date | undefined;\nexport const a = t ?? new Date(0);`, errors: [{ messageId: "madeUpFact" }] },
    { name: "|| a text", code: `${header}export const a = raw.name || "";`, errors: [{ messageId: "madeUpFact" }] },
    { name: "a chain that ends with a literal", code: `${header}export const a = raw.name ?? String(raw.count) ?? "";`, errors: [{ messageId: "madeUpFact" }] },
    { name: "=== undefined ? literal : value", code: `${header}export const a = raw.name === undefined ? "" : raw.name;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "== null ? literal : value", code: `${header}export const a = raw.count == null ? 0 : raw.count;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "!== undefined ? value : literal", code: `${header}export const a = raw.count !== undefined ? raw.count : 0;`, errors: [{ messageId: "madeUpFact" }] },
    { name: "!= null ? value : empty array", code: `${header}export const a = raw.list != null ? [...raw.list] : [];`, errors: [{ messageId: "madeUpFact" }] },
    {
      name: "a site that is not in the allowed list",
      code: `${header}export const a = raw.name ?? "other";`,
      options: [{ allowed: [{ text: 'raw.name ?? "default"', reason: allowedReason }] }],
      errors: [{ messageId: "staleAllowedEntry" }, { messageId: "madeUpFact" }],
    },
    {
      name: "an allowed entry that matches no site",
      code: `${header}export const a = raw.name;`,
      options: [{ allowed: [{ text: 'raw.name ?? "default"', reason: allowedReason }] }],
      errors: [{ messageId: "staleAllowedEntry" }],
    },
    {
      name: "an allowed entry with a short reason",
      code: `${header}export const a = raw.name ?? "default";`,
      options: [{ allowed: [{ text: 'raw.name ?? "default"', reason: "api" }] }],
      errors: [{ messageId: "shortReason" }],
    },
  ],
});
