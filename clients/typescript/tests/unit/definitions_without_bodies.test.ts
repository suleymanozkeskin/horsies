// A process that runs no body lists a definition in place of its implementation: `check(definitions)` and an app with
// no `worker` accept it, and a process that runs bodies refuses it (`IMPLEMENTATION_NOT_LISTED`).

import assert from "node:assert/strict";
import { test } from "node:test";

import { AllOf, check, Definitions, defineDatabaseStepTask, defineDurableFunction, defineGraph, defineTask, Duration, h, Perennial, implement, ok, RunDeadline } from "../../perennial/src/index.ts";

const greet = defineTask({
  name: "greet",
  input: h.string(),
  output: h.string(),
  execution: "ISOLATED",
  timeout: Duration.seconds(10),
});

const DATABASE = { url: "postgresql://user@127.0.0.1:1/none" };

test("check of definitions with no body passes", () => {
  const checked = check(Definitions({ tasks: [greet] }));

  assert.equal(checked.kind, "OK", JSON.stringify(checked));
});

test("an app with no worker takes a definition with no body", () => {
  const created = Perennial.create(Definitions({ tasks: [greet] }), { database: DATABASE });

  assert.equal(created.kind, "OK", JSON.stringify(created));
});

test("an app with a worker refuses a definition with no body, and takes its implementation", () => {
  const worker = { name: "w", isolated: { count: 1 } };

  const refused = Perennial.create(Definitions({ tasks: [greet] }), { database: DATABASE, worker });

  assert.equal(refused.kind, "ERR");
  assert.match(JSON.stringify(refused), /IMPLEMENTATION_NOT_LISTED/);

  const body = implement(greet, async (_attempt, input) => ok(input));
  const created = Perennial.create(Definitions({ tasks: [body] }), { database: DATABASE, worker });

  assert.equal(created.kind, "OK", JSON.stringify(created));
});

const writeAudit = defineDatabaseStepTask({ name: "write_audit", input: h.string(), output: h.string(), timeout: Duration.seconds(5) });

const flow = defineDurableFunction({ name: "flow", version: 1, input: h.string(), output: h.string(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) });

const fan = defineGraph({ name: "fan", version: 1, input: h.string(), output: h.string(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) });

const BARE_KINDS = {
  "a database step task": Definitions({ tasks: [writeAudit] }),
  "a durable function": Definitions({ workflows: [flow] }),
  "a graph": Definitions({ workflows: [fan] }),
};

for (const [kind, definitions] of Object.entries(BARE_KINDS)) {
  test(`${kind} with no body passes the check and an app with no worker`, () => {
    const checked = check(definitions);
    const created = Perennial.create(definitions, { database: DATABASE });

    assert.equal(checked.kind, "OK", JSON.stringify(checked));
    assert.equal(created.kind, "OK", JSON.stringify(created));
  });

  test(`an app with a worker refuses ${kind} with no body`, () => {
    const refused = Perennial.create(definitions, { database: DATABASE, worker: { name: "w", isolated: { count: 1 } } });

    assert.equal(refused.kind, "ERR");
    assert.match(JSON.stringify(refused), /IMPLEMENTATION_NOT_LISTED/);
  });
}

test("a workflow implementation and a workflow definition stand in one list", () => {
  const body = implement(flow, async (_ctx, input) => ok(input));


  const built = implement(fan, {
    checkInputs: ["a"],
    build: (g, input) => {
      const first = g.task("first", greet, input);

      return g.end({ output: first, completesWhen: AllOf([first]) });
    },
  });

  const mixed = check(Definitions({ tasks: [greet], workflows: [body, fan] }));
  const other = check(Definitions({ tasks: [greet], workflows: [flow, built] }));

  assert.equal(mixed.kind, "OK", JSON.stringify(mixed));
  assert.equal(other.kind, "OK", JSON.stringify(other));
});
