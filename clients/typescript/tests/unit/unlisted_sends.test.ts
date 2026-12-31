import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { provenUnlistedSends, type SentDefinition } from "../../perennial/src/check/unlisted_sends.ts";
import {
  check,
  defineDurableFunction,
  defineTask,
  Definitions,
  Duration,
  h,
  ignore,
  implement,
  ok,
  Retention,
  RunDeadline,
} from "../../perennial/src/index.ts";

const FLOW_OPTIONS = {
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(1)),
  retention: Retention.days(1),
} as const;

const LISTED_TASK = defineTask({ name: "sends_listed", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });
const GHOST_TASK = defineTask({ name: "sends_ghost", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });
const GHOST_ALIAS = [GHOST_TASK][0] ?? LISTED_TASK;
const PROVEN_FLOW = defineDurableFunction({ name: "sends_proven", ...FLOW_OPTIONS });
const ALIAS_FLOW = defineDurableFunction({ name: "sends_alias", ...FLOW_OPTIONS });
const LISTED_BODY = implement(LISTED_TASK, async (_attempt, input) => ok(input));

const PROVEN_BODY = implement(PROVEN_FLOW, async (ctx, input) => {
  ignore(await ctx.send(LISTED_TASK, input));
  ignore(await ctx.send(GHOST_TASK, input));

  return ok(input);
});

const ALIAS_BODY = implement(ALIAS_FLOW, async (ctx, input) => {
  ignore(await ctx.send(GHOST_ALIAS, input));

  return ok(input);
});

const DECLARED = 'const notify = defineTask({ name: "notify_customer", input: h.int() });\n';
const BODY = "const body = implement(flow, async (ctx) => {\n  await ctx.send(notify, 1);\n});\n";

/** The unlisted sends of a file whose body is made by the first `implement(` and sends `path`. */
function sendsOf(source: string, path = "notify", listed: readonly string[] = []): readonly SentDefinition[] {
  const before = source.slice(0, source.indexOf("implement(")).split("\n");

  return provenUnlistedSends({
    calls: [{ method: "send", target: { kind: "PATH", path } }],
    source,
    site: { file: "flow.ts", line: before.length, column: (before.at(-1)?.length ?? 0) + 1 },
    isListed: ({ name }) => listed.includes(name),
  });
}

describe("a send of a definition that the source file proves not to be listed", () => {
  it("is found under the name of the definition, in the forms that prove it", () => {
    const expected = [{ kind: "TASK", name: "notify_customer" }];

    assert.deepEqual(sendsOf(DECLARED + BODY), expected);
    assert.deepEqual(sendsOf(`export ${DECLARED}export ${BODY}`), expected);
    assert.deepEqual(sendsOf(`${DECLARED}export const defs = Definitions({\n  workflows: [\n    implement(flow, body),\n  ],\n});\n`), expected);
    assert.deepEqual(sendsOf(DECLARED.replace("defineTask", "perennial.defineTask") + BODY), expected);
  });

  it("is no problem when a listed definition has the name", () => {
    assert.deepEqual(sendsOf(DECLARED + BODY, "notify", ["notify_customer"]), []);
  });

  const notProven: ReadonlyArray<readonly [string, string, string?]> = [
    ["an imported definition", `import { notify } from "./tasks.ts";\n${BODY}`],
    ["an alias", `const notify = pick(first, second);\n${BODY}`],
    ["a parameter of a factory", `${DECLARED}const make = (notify: Task) =>\n  implement(flow, body);\n`],
    ["a parameter of a function", `${DECLARED}function make(notify: Task) {\n  return implement(flow, body);\n}\n`],
    ["a name that is no literal", `const notify = defineTask({ name: NAME, input: h.int() });\n${BODY}`],
    ["a spread that can give another name", `const notify = defineTask({ name: "notify_customer", ...options });\n${BODY}`],
    ["a declaration in a comment", `/*\n${DECLARED}*/\n${BODY}`],
    ["a member of an object", DECLARED + BODY, "tasks.notify"],
    ["a definition of the other kind", DECLARED.replace("defineTask", "defineGraph") + BODY],
  ];

  for (const [form, source, path] of notProven) {
    it(`is not claimed for ${form}`, () => {
      assert.deepEqual(sendsOf(source, path), []);
    });
  }

  it("is SENT_RUN_NOT_IN_DEFINITIONS of check, and an alias passes", () => {
    const refused = check(Definitions({ tasks: [LISTED_BODY], workflows: [PROVEN_BODY] }));

    assert.equal(refused.kind, "ERR");
    assert.deepEqual(refused.error.problems.map((problem) => problem.code), ["SENT_RUN_NOT_IN_DEFINITIONS"], JSON.stringify(refused));
    assert.match(refused.error.problems[0]?.detail ?? "", /sends_ghost/u);

    const passed = check(Definitions({ tasks: [LISTED_BODY], workflows: [ALIAS_BODY] }));

    assert.equal(passed.kind, "OK", JSON.stringify(passed));
  });
});
