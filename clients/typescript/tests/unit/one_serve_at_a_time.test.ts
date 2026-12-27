// One program serves one worker at a time: a child of a worker runs the program again, and each `serve` in it would read
// the one socket to the worker. The program of the test runs in its own process. No database is needed: the address has
// no server, and a stop signal ends each `serve` while its worker starts.
// Needs the addon (PERENNIAL_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

const INDEX = join(import.meta.dirname, "../../perennial/src/index.ts");

const PROGRAM = `
import { Definitions, defineTask, Duration, h, Perennial, PerennialDefect, implement, ok, Retention } from ${JSON.stringify(INDEX)};

const work = defineTask({ name: "one_serve", input: h.none(), output: h.none(), execution: "ISOLATED", timeout: Duration.seconds(10), retention: Retention.days(1) });

function app() {
  const created = Perennial.create(Definitions({ tasks: [implement(work, async () => ok(null))] }), {
    database: { url: "postgresql://user@127.0.0.1:1/none" },
    worker: { name: "one_serve", isolated: { count: 1 } },
  });

  if (created.kind !== "OK") {
    throw new Error(JSON.stringify(created));
  }

  return created.value;
}

const first = app().serve();

try {
  await app().serve();
  console.log("second serve: ran");
} catch (error) {
  console.log("second serve: " + (error instanceof PerennialDefect ? error.message : String(error)));
}

process.emit("SIGTERM");
await first;
const again = app().serve();
process.emit("SIGTERM");
await again;
console.log("serve ran again");
process.exit(0);
`;

test("a second serve at the same time is a defect, the first one goes on, and serve runs again after it", { timeout: 60_000 }, () => {
  const folder = mkdtempSync(join(tmpdir(), "perennial-one-serve-"));

  try {
    const program = join(folder, "program.ts");

    writeFileSync(program, PROGRAM);

    const ran = spawnSync(process.execPath, [program], { cwd: join(import.meta.dirname, "../.."), encoding: "utf8", timeout: 50_000 });

    assert.equal(ran.stdout, "second serve: app.serve: a worker of this program runs already: serve one app for each process\nserve ran again\n", ran.stderr);
    assert.equal(ran.status, 0, ran.stderr);
  } finally {
    rmSync(folder, { recursive: true, force: true });
  }
});
