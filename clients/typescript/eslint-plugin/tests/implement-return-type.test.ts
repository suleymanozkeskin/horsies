// The cases of `implement-return-type`, one per outcome of the rule. Each case is linted as tests/fixtures/file.ts in the
// project of tests/fixtures/tsconfig.json. Runs on Node (`node --test`).

import { after, describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { RuleTester } from "@typescript-eslint/rule-tester";

import { implementReturnType } from "../src/implement-return-type.ts";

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

const definition = `
import { defineTask, h, implement, ok, type TaskResult } from "perennial-engine";
const task = defineTask({ name: "t", input: h.string(), output: h.string(), execution: "SHARED_ASYNC" });
`;

const durable = `
import { defineDurableFunction, Duration, h, implement, ok, RunDeadline } from "perennial-engine";
const flow = defineDurableFunction({ name: "f", version: 1, input: h.string(), output: h.string(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) });
`;

const graph = `
import { AllOf, defineGraph, defineTask, Duration, h, implement, RunDeadline } from "perennial-engine";
const task = defineTask({ name: "t", input: h.string(), output: h.string(), execution: "SHARED_ASYNC" });
const fan = defineGraph({ name: "g", version: 1, input: h.string(), output: h.string(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) });
`;

const missing = [{ messageId: "missingReturnType" }] as const;

ruleTester.run("implement-return-type", implementReturnType, {
  valid: [
    { name: "a body with a return type", code: `${definition}export const body = implement(task, async (_a, input): Promise<TaskResult<string>> => ok(input));` },
    {
      name: "a named body with a return type",
      code: `${definition}async function run(_a: unknown, input: string): Promise<TaskResult<string>> { return ok(input); }\nexport const body = implement(task, run);`,
    },
    {
      name: "a function named implement that is not of Perennial",
      code: `function implement(name: string, body: () => number): number { return name.length + body(); }\nexport const n = implement("x", () => 1);`,
    },
    { name: "a graph body, which is no function", code: `${graph}export const body = implement(fan, { checkInputs: ["a"], build: (g, input) => { const n = g.task("n", task, input); return g.end({ output: n, completesWhen: AllOf([n]) }); } });` },
  ],
  invalid: [
    { name: "an arrow body with no return type", code: `${definition}export const body = implement(task, async (_a, input) => ok(input));`, errors: [...missing] },
    {
      name: "a function expression with no return type",
      code: `${definition}export const body = implement(task, async function (_a, input) { return ok(input); });`,
      errors: [...missing],
    },
    {
      name: "a named body with no return type",
      code: `${definition}async function run(_a: unknown, input: string) { return ok(input); }\nexport const body = implement(task, run);`,
      errors: [...missing],
    },
    { name: "a durable function body with no return type", code: `${durable}export const body = implement(flow, async (_ctx, input) => ok(input));`, errors: [...missing] },
  ],
});
