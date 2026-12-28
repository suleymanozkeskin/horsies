// The cases of `no-dropped-result`, one per outcome of the rule. Each case is linted as tests/fixtures/file.ts in the
// project of tests/fixtures/tsconfig.json, where `perennial` is the source of the client. Runs on Node (`node --test`).

import { after, describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { RuleTester } from "@typescript-eslint/rule-tester";

import { noDroppedResult } from "../src/no-dropped-result.ts";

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

// The calls of the client that the cases drop: a send (a Promise of a Result), a wait of a run ref (a Promise of a
// Result), and a function of the user that gives an Ok | InvalidCall union.
const header = `
import {
  defineTask,
  Duration,
  h,
  ignore,
  Queue,
  Retention,
  Retry,
  type Perennial,
  type NotSent,
  type Ok,
  type TaskRunRef,
} from "perennial-engine";

const queue = Queue("default", { priority: 50 });
const report = defineTask({
  name: "report",
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue,
  retry: Retry.none(),
  retention: Retention.days(7),
});

type CountResult = Ok<number> | NotSent;
declare const app: Perennial;
declare const ref: TaskRunRef<{ readonly n: number }, number, never>;
declare function parseCount(text: string): CountResult;
declare const flag: boolean;
`;

ruleTester.run("no-dropped-result", noDroppedResult, {
  valid: [
    { name: "ignore discards a Result", code: `${header}ignore(parseCount("1"));` },
    { name: "ignore discards an awaited outcome", code: `${header}ignore(await app.send(report, { n: 1 }));` },
    {
      name: "an awaited Result that is used",
      code: `${header}const sent = await app.send(report, { n: 1 });\nif (sent.kind !== "SENT") { throw new Error("the send was refused"); }`,
    },
    { name: "a returned Result", code: `${header}export function send() { return app.send(report, { n: 1 }); }` },
    { name: "an assigned Result", code: `${header}let outcome; outcome = await app.wait(ref, { maxWait: Duration.seconds(5) });\nexport { outcome };` },
    { name: "ignore discards a Promise.all of sends", code: `${header}ignore((await Promise.all([app.send(report, { n: 1 }), app.send(report, { n: 2 })]))[0]);` },
    {
      name: "an array of Results that is used",
      code: `${header}const reads = await Promise.all([app.wait(ref, { maxWait: Duration.seconds(5) }), app.wait(ref, { maxWait: Duration.seconds(5) })]);\nconsole.log(reads.length);`,
    },
    { name: "void of a value that is not an outcome", code: `${header}void flag;` },
    { name: "a settled array of values that are not Results", code: `await Promise.allSettled([Promise.resolve(1)]);` },
    { name: "an array of values that are not Results", code: `declare const numbers: number[];\nnumbers.map((n) => n + 1);` },
    { name: "a tuple of values that are not Results", code: `declare function pair(): [number, string];\npair();` },
    { name: "a value that is not a Result", code: `${header}console.log(parseCount("1"));` },
    {
      name: "the shape of an outcome without the brand",
      code: `declare function parseLike(): { kind: "OK"; ok: true; value: number } | { ok: false; kind: "ERR"; error: string };\nparseLike();`,
    },
    {
      name: "a method named send that gives no Result",
      code: `declare const mailer: { send(text: string): Promise<number> };\nawait mailer.send("hello");`,
    },
    {
      name: "a unique symbol key with a text that is not the brand",
      code: `declare const otherBrand: unique symbol;\ndeclare function marked(): { readonly [otherBrand]?: "other.Result" };\nmarked();`,
    },
    {
      name: "the brand text under a computed key that is a text",
      code: `declare const key: "brand";\ndeclare function marked(): { readonly [key]?: "perennial.Result" };\nmarked();`,
    },
    {
      name: "the brand text under a named key",
      code: `declare function marked(): { readonly brand?: "perennial.Result" };\nmarked();`,
    },
  ],
  invalid: [
    {
      name: "void hides an outcome from the rule",
      code: `${header}void parseCount("1");`,
      errors: [{ messageId: "voidedResult" }],
    },
    {
      name: "void hides an awaited outcome",
      code: `${header}void (await app.send(report, { n: 1 }));`,
      errors: [{ messageId: "voidedResult" }],
    },
    {
      name: "a dropped Result",
      code: `${header}parseCount("1");`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped awaited Result of a send",
      code: `${header}await app.send(report, { n: 1 });`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped awaited Result of a read",
      code: `${header}await app.wait(ref, { maxWait: Duration.seconds(5) });`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped Promise of a Result",
      code: `${header}app.send(report, { n: 1 });`,
      errors: [{ messageId: "droppedPromisedResult" }],
    },
    {
      name: "a dropped union with a Result member",
      code: `${header}flag ? parseCount("1") : undefined;`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped tuple of Results",
      code: `${header}declare const pair: [CountResult, Ok<string> | NotSent];\npair;`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped array of Results",
      code: `${header}declare const many: CountResult[];\nmany;`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped readonly array of Results",
      code: `${header}declare const many: readonly CountResult[];\nmany;`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped array of arrays of Results",
      code: `${header}declare const grid: CountResult[][];\ngrid;`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped awaited Promise.all of sends",
      code: `${header}await Promise.all([app.send(report, { n: 1 }), app.send(report, { n: 2 })]);`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped awaited array of reads",
      code: `${header}declare const refs: TaskRunRef<{ readonly n: number }, number, never>[];\nawait Promise.all(refs.map((each) => app.wait(each, { maxWait: Duration.seconds(5) })));`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped awaited Promise.allSettled of sends",
      code: `${header}await Promise.allSettled([app.send(report, { n: 1 }), app.send(report, { n: 2 })]);`,
      errors: [{ messageId: "droppedResult" }],
    },
    {
      name: "a dropped Promise.allSettled of reads that is not awaited",
      code: `${header}Promise.allSettled([app.wait(ref, { maxWait: Duration.seconds(5) })]);`,
      errors: [{ messageId: "droppedPromisedResult" }],
    },
    {
      name: "a dropped Promise.all of sends that is not awaited",
      code: `${header}Promise.all([app.send(report, { n: 1 }), app.send(report, { n: 2 })]);`,
      errors: [{ messageId: "droppedPromisedResult" }],
    },
    {
      name: "the brand of a second copy of Perennial",
      code: `declare const copyBrand: unique symbol;\ndeclare function copied(): { readonly ok: true; readonly [copyBrand]?: "perennial.Result" };\ncopied();`,
      errors: [{ messageId: "droppedResult" }],
    },
  ],
});
