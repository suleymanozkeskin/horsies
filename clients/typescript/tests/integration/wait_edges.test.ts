// `create` on the programs of the wait edge tests: the registration reads the edges that the client sent and
// answers the same code as `check`. Needs Postgres (PERENNIAL_TEST_DATABASE_URL) and the addon (PERENNIAL_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { TestRuntime } from "../../perennial/src/index.ts";
import type { Definitions } from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";
import { LIMIT_CYCLE, LIMIT_CYCLE_THROUGH_UNLIMITED, UNLIMITED_DURABLE_PARENT, UNLIMITED_GRAPH_PARENT } from "../support/wait_edge_programs.ts";

async function createAnswer(definitions: Definitions): Promise<readonly string[]> {
  return withTempDatabase("wait_edges", async (url) => {
    const created = await TestRuntime.create(definitions, { url });

    if (created.kind === "OK") {
      return [];
    }

    if (created.error.kind !== "INVALID_CONFIG") {
      assert.fail(`create answered ${created.error.kind}, not INVALID_CONFIG`);
    }

    return created.error.problems.map((problem) => problem.code);
  });
}

describe("create on the wait edge programs", () => {
  test("accepts a durable parent with no run limit that runs a durable child with one", async () => {
    assert.deepEqual(await createAnswer(UNLIMITED_DURABLE_PARENT), []);
  });

  test("accepts a graph parent with no run limit that starts a durable child with one", async () => {
    assert.deepEqual(await createAnswer(UNLIMITED_GRAPH_PARENT), []);
  });

  test("refuses two limited durable functions that run each other with RUN_LIMIT_WAIT_CYCLE", async () => {
    assert.deepEqual(await createAnswer(LIMIT_CYCLE), ["RUN_LIMIT_WAIT_CYCLE", "RUN_LIMIT_WAIT_CYCLE"]);
  });

  test("refuses a limited durable function that runs an unlimited one that runs it back with RUN_LIMIT_WAIT_CYCLE", async () => {
    assert.deepEqual(await createAnswer(LIMIT_CYCLE_THROUGH_UNLIMITED), ["RUN_LIMIT_WAIT_CYCLE"]);
  });
});
