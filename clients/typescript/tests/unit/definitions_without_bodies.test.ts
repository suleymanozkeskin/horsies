// A process that runs no body lists a definition in place of its implementation: `check(definitions)` and an app with
// no `worker` accept it, and a process that runs bodies refuses it (`IMPLEMENTATION_NOT_LISTED`).

import assert from "node:assert/strict";
import { test } from "node:test";

import { check, Definitions, defineTask, Duration, h, Horsies, implement, ok } from "../../horsies/src/index.ts";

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
  const created = Horsies.create(Definitions({ tasks: [greet] }), { database: DATABASE });

  assert.equal(created.kind, "OK", JSON.stringify(created));
});

test("an app with a worker refuses a definition with no body, and takes its implementation", () => {
  const worker = { name: "w", isolated: { count: 1 } };

  const refused = Horsies.create(Definitions({ tasks: [greet] }), { database: DATABASE, worker });

  assert.equal(refused.kind, "ERR");
  assert.match(JSON.stringify(refused), /IMPLEMENTATION_NOT_LISTED/);

  const body = implement(greet, async (_attempt, input) => ok(input));
  const created = Horsies.create(Definitions({ tasks: [body] }), { database: DATABASE, worker });

  assert.doesNotMatch(JSON.stringify(created), /IMPLEMENTATION_NOT_LISTED/);
});
