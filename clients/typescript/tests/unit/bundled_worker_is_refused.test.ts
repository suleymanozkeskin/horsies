// A child of a worker starts with a file of the Perennial package. A program that holds the package in its own bundle has
// no such file, so `serve` refuses it before a child starts and says what to do. The program of the test runs in its own
// process. No database is needed: the refusal comes before the connect. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

const SOURCE = join(import.meta.dirname, "../../perennial/src");

/** Bun makes the bundle, for the runtime that runs this test. On Node, `bun` stands on the path (`ci/unit.sh`). */
const BUNDLER = process.versions["bun"] === undefined ? { command: "bun", target: "node" } : { command: process.execPath, target: "bun" };

const PROGRAM = `
import { requireDevAddon } from ${JSON.stringify(join(SOURCE, "native/dev-addon.ts"))};
import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(join(SOURCE, "index.ts"))};

requireDevAddon();

const work = defineTask({ name: "bundled", input: h.none(), output: h.none(), execution: "ISOLATED", timeout: Duration.seconds(10), retention: Retention.days(1) });
const created = Perennial.create(Definitions({ tasks: [implement(work, async () => ok(null))] }), {
  database: { url: "postgresql://user@127.0.0.1:1/none" },
  worker: { name: "bundled", isolated: { count: 1 } },
});

if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created));
}

const served = await created.value.serve();

console.log(served.kind === "ERR" ? served.error.code + " " + served.error.detail : served.kind);
process.exit(0);
`;

test("serve refuses a program that holds the package in its own bundle, and names the way out", { timeout: 60_000 }, () => {
  const folder = mkdtempSync(join(tmpdir(), "perennial-bundled-worker-"));

  try {
    const program = join(folder, "program.ts");
    const bundle = join(folder, "bundle.mjs");

    writeFileSync(program, PROGRAM);

    const built = spawnSync(BUNDLER.command, ["build", program, `--target=${BUNDLER.target}`, "--external", "@perennial/*", "--external", "@opentelemetry/*", "--outfile", bundle], { encoding: "utf8" });

    assert.equal(built.status, 0, built.stderr);

    // The preload of the tests stands in `BUN_OPTIONS` and `NODE_OPTIONS`. It loads the addon from the source, and the
    // bundle holds a loader of its own, so the program starts without the preload.
    const { BUN_OPTIONS: _bun, NODE_OPTIONS: _node, ...env } = process.env;
    const ran = spawnSync(process.execPath, [bundle], { cwd: join(import.meta.dirname, "../.."), encoding: "utf8", env, timeout: 50_000 });

    assert.match(ran.stdout, /^WORKER_ENTRY_NOT_RERUNNABLE BUNDLED_WITH_ENGINE: .*keep the package out of the bundle\n$/u, ran.stderr);
    assert.equal(ran.status, 0, ran.stderr);
  } finally {
    rmSync(folder, { recursive: true, force: true });
  }
});
