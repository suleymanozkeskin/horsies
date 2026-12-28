// End to end on real processes: `app.serve()` called by a user program (a script, or the `perennial worker` command) under
// Bun and under Node starts its children, and a child re-running the program sees exactly the arguments of its own
// command line (no child marker), never starts children of its own, and never leaves a process behind.
//
// A hard cap guards the machine: processes of the run are counted every second, and past the cap the whole run is
// stopped by pid and the test fails.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, test } from "bun:test";

import { Definitions, Perennial } from "../../perennial/src/index.ts";
import { BIN_PATH, PERENNIAL_INDEX_URL, spawnWorker, untilLive } from "../support/cli_worker.ts";
import { withTempDatabase } from "../support/pg.ts";

const TIMEOUT_MS = 120_000;
const OBSERVE_MS = 5_000;
const PROCESS_CAP = 20;
const EXPECTED_MAXIMUM_PROCESSES = 4;
const PROGRAM_ARGUMENT = "--my-own-argument";

const PROGRAM_SOURCE = (recordFolder: string): string => `
import { writeFileSync } from "node:fs";
import { Definitions, defineTask, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};

writeFileSync(${JSON.stringify(recordFolder)} + "/args-" + process.pid + ".json", JSON.stringify(process.argv.slice(2)));

const task = defineTask({ name: "serve_args_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(1) });
const definitions = Definitions({ tasks: [implement(task, async (_attempt, input) => ok(input))] });
const created = Perennial.create(definitions, {
  database: { url: process.env.PERENNIAL_CLI_DB_URL ?? "" },
  worker: { name: "args-worker", sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5) }, beatInterval: Duration.seconds(1), selfStopAfter: Duration.seconds(10) },
});

if (created.kind !== "OK") { process.exit(2); }

export const app = created.value;
export { definitions };
if (process.env.SERVE_FROM_SCRIPT === "1") {
  await created.value.serve();
  await created.value.close();
  process.exit(0);
}
`;

/** The pids of the processes whose command line holds `needle`, listed by `ps`. */
function pidsWith(needle: string): readonly number[] {
  const listing = execFileSync("ps", ["-ax", "-o", "pid=,command="], { encoding: "utf8" });

  return listing
    .split("\n")
    .filter((line) => line.includes(needle) && !line.includes("ps -ax"))
    .map((line) => Number.parseInt(line.trim().split(/\s+/u)[0] ?? "", 10))
    .filter((pid) => Number.isSafeInteger(pid) && pid !== process.pid);
}

function stopByPid(pids: readonly number[]): void {
  for (const pid of pids) {
    try {
      process.kill(pid, "SIGKILL");
    } catch {
      // The process has ended already.
    }
  }
}

interface RuntimeUnderTest {
  readonly label: string;
  readonly path: string;
}

const RUNTIMES: readonly RuntimeUnderTest[] = [
  { label: "Bun", path: process.execPath },
  { label: "Node", path: execFileSync("which", ["node"], { encoding: "utf8" }).trim() },
];

type Launch = "SCRIPT" | "WORKER_COMMAND";

async function observe(runtime: RuntimeUnderTest, launch: Launch): Promise<void> {
  const directory = mkdtempSync(path.join(tmpdir(), "perennial-serve-args-"));
  const needle = path.basename(directory);

  try {
    await withTempDatabase("serve_args", async (databaseUrl) => {
      const scriptPath = path.join(directory, "program.ts");

      writeFileSync(scriptPath, PROGRAM_SOURCE(directory), "utf8");

      const worker =
        launch === "SCRIPT"
          ? spawnWorker([scriptPath, PROGRAM_ARGUMENT], databaseUrl, { SERVE_FROM_SCRIPT: "1" }, runtime.path)
          : spawnWorker([BIN_PATH, "worker", scriptPath], databaseUrl, {}, runtime.path);

      const probe = Perennial.create(Definitions({}), { database: { url: databaseUrl } });

      assert.ok(probe.kind === "OK");

      let peak = 0;

      try {
        await untilLive(probe.value, worker.stderr);

        const stopAt = Date.now() + OBSERVE_MS;

        while (Date.now() < stopAt) {
          const running = pidsWith(needle);

          peak = Math.max(peak, running.length);

          if (running.length >= PROCESS_CAP) {
            stopByPid(running);

            assert.fail(`${String(running.length)} processes of one worker: a storm; every process was stopped by pid`);
          }

          await new Promise((resolve) => setTimeout(resolve, 1_000));
        }

        assert.ok(peak <= EXPECTED_MAXIMUM_PROCESSES, `${String(peak)} processes of one worker`);

        const recorded = readdirSync(directory).filter((name) => name.startsWith("args-"));
        const argumentsSeen = recorded.map((name) => readFileSync(path.join(directory, name), "utf8"));

        assert.ok(recorded.length >= 2, `the program and a child ran: ${String(recorded.length)} records`);

        const ownArguments = launch === "SCRIPT" ? [PROGRAM_ARGUMENT] : ["worker", scriptPath];

        for (const seen of argumentsSeen) {
          assert.deepEqual(JSON.parse(seen), ownArguments, seen);
        }
      } finally {
        stopByPid(pidsWith(needle));
        await probe.value.close();
      }
    });
  } finally {
    stopByPid(pidsWith(needle));
    rmSync(directory, { recursive: true, force: true });
  }
}

describe("a child of a worker sees exactly its own command-line arguments and starts no children", () => {
  for (const runtime of RUNTIMES) {
    for (const launch of ["SCRIPT", "WORKER_COMMAND"] as const) {
      test(`${runtime.label}: serve() from ${launch === "SCRIPT" ? "a script" : "the perennial worker command"}`, async () => {
        await observe(runtime, launch);
      }, TIMEOUT_MS);
    }
  }
});
