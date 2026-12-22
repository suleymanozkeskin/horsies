// What `Horsies.create` does with the values of its configuration that are not bounds: the database URL never reaches
// the app, its JSON, its inspected form or a refusal; a value outside a closed union; a text with a lone surrogate. Each
// one is the refusal that the stub promises (`INVALID_CONFIG`): `Horsies.create` throws for no setting.
// Needs the addon (HORSIES_NATIVE_ADDON_PATH); no database is opened.

import assert from "node:assert/strict";
import { inspect } from "node:util";
import { describe, test } from "bun:test";

import { requireDevAddon } from "../../horsies/src/native/dev-addon.ts";
import { Definitions, defineTask, Horsies, implement, Retention } from "../../horsies/src/index.ts";
import { ok } from "../../horsies/src/engine/results.ts";
import { h } from "../../horsies/src/engine/schema.ts";
import { Duration } from "../../horsies/src/engine/units.ts";

requireDevAddon();

const Work = defineTask({
  name: "old_cfg_work",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

const DEFINITIONS = Definitions({ tasks: [implement(Work, async () => ok(1))] });
const PASSWORD = "secretpw";
const URL = `postgresql://user:${PASSWORD}@127.0.0.1:55433/horsies_cfg_never_opened`;
const SHARED_ASYNC = { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) };

type Config = Parameters<typeof Horsies.create>[1];

/** A config that the types refuse, as a caller with no type check can pass it. */
function untyped(config: Record<string, unknown>): Config {
  return config as unknown as Config;
}

describe("the database URL stays out of the app and out of every refusal", () => {
  test("the app, its JSON and its inspected form do not hold the password", () => {
    const created = Horsies.create(DEFINITIONS, { database: { url: URL } });

    assert.equal(created.kind, "OK");

    if (created.kind !== "OK") {
      return;
    }

    assert.equal(JSON.stringify(created.value).includes(PASSWORD), false);
    assert.equal(inspect(created.value, { depth: 8, showHidden: true }).includes(PASSWORD), false);
  });

  test("a refused configuration does not hold the password", () => {
    const refused = Horsies.create(DEFINITIONS, {
      database: { url: URL },
      worker: { name: "w", sharedAsync: { ...SHARED_ASYNC, count: 0 } },
    });

    assert.equal(refused.kind, "ERR");
    assert.equal(JSON.stringify(refused).includes(PASSWORD), false);
  });
});

describe("a value outside its closed union, and a text with a lone surrogate", () => {
  // The page of the app configuration says that `create` never throws for a setting, and the Python client answers the
  // same problem for the same value.
  test("a log format outside its union is refused as INVALID_CONFIG, not raised", () => {
    const refused = Horsies.create(DEFINITIONS, untyped({ database: { url: URL }, telemetry: { logs: "YAML" } }));

    assert.ok(refused.kind === "ERR");
    assert.deepEqual(refused.error.problems.map((problem) => [problem.code, problem.subject.text]), [["VALUE_OUT_OF_BOUND", "config telemetry.logs"]]);
  });

  test("each log format is accepted, and a config with no telemetry is accepted", () => {
    assert.equal(Horsies.create(DEFINITIONS, { database: { url: URL }, telemetry: { logs: "TEXT" } }).kind, "OK");
    assert.equal(Horsies.create(DEFINITIONS, { database: { url: URL }, telemetry: { logs: "JSON" } }).kind, "OK");
    assert.equal(Horsies.create(DEFINITIONS, { database: { url: URL } }).kind, "OK");
  });

  test("the refusal of a lone surrogate holds no part of the text", () => {
    const refused = Horsies.create(DEFINITIONS, { database: { url: `postgresql://user:${PASSWORD}\ud800@127.0.0.1:55433/x` } });

    assert.ok(refused.kind === "ERR");

    const shown = JSON.stringify(refused.error);

    assert.equal(shown.includes(PASSWORD), false);
    assert.equal(shown.includes("\\ud800"), false);
  });

  test("a database URL with a lone surrogate is refused as INVALID_CONFIG, not raised", () => {
    const refused = Horsies.create(DEFINITIONS, { database: { url: "postgresql://user:\ud800@127.0.0.1:55433/x" } });

    assert.equal(refused.kind, "ERR");
  });

  test("a worker name with a lone surrogate is refused as INVALID_CONFIG, not raised", () => {
    const refused = Horsies.create(DEFINITIONS, { database: { url: URL }, worker: { name: "w\ud800", sharedAsync: SHARED_ASYNC } });

    assert.equal(refused.kind, "ERR");
  });
});
