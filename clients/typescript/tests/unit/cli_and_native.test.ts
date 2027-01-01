import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { getAddon, unwrapSync } from "../../perennial/src/engine/bridge.ts";
import { checkChildMode } from "../../perennial/src/engine/child_host.ts";
import { WORKER_DEFECT_EXIT_STATUS } from "../../perennial/src/tools/worker-exit.ts";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const BIN_PATH = path.join(TS_ROOT, "perennial/src/tools/bin.ts");
const PERENNIAL_INDEX_URL = path.join(TS_ROOT, "perennial/src/index.ts");
const LAUNCHER_PATH = path.join(TS_ROOT, "perennial/src/engine/child_launcher.ts");

/** The child exit code of the core for arguments that a child cannot use (`BAD_ARGUMENTS_EXIT_CODE`). */
const BAD_ARGUMENTS_EXIT_CODE = 73;

function runCli(args: readonly string[]): {
  readonly status: number | null;
  readonly stdout: string;
  readonly stderr: string;
} {
  const res = spawnSync(process.execPath, [BIN_PATH, ...args], {
    cwd: TS_ROOT,
    encoding: "utf8",
    timeout: 15_000,
  });

  return {
    status: res.status,
    stdout: res.stdout,
    stderr: res.stderr,
  };
}

describe("checkChildMode argv classification", () => {
  it("returns WORKER when --perennial-child flag is absent", () => {
    const res = checkChildMode(["node", "app.ts", "--port", "8080"]);

    assert.deepEqual(res, { mode: "WORKER", badArgumentsExitCode: BAD_ARGUMENTS_EXIT_CODE });
  });

  it("returns CHILD with socketFd and workerPid for valid --perennial-child argv", () => {
    const res = checkChildMode(["node", "--perennial-child", "7", "4242"]);

    assert.equal(res.mode, "CHILD");
    assert.equal(res.socketFd, 7);
    assert.equal(res.workerPid, 4242);
    assert.equal(res.error, undefined);
  });

  it("returns BAD_ARGUMENTS when --perennial-child arguments are missing, non-numeric, or extra", () => {
    const missing = checkChildMode(["node", "--perennial-child"]);

    assert.equal(missing.mode, "BAD_ARGUMENTS");
    assert.ok(missing.error !== undefined && missing.error.length > 0);

    const missingPid = checkChildMode(["node", "--perennial-child", "7"]);

    assert.equal(missingPid.mode, "BAD_ARGUMENTS");
    assert.ok(missingPid.error !== undefined);

    const badFd = checkChildMode(["node", "--perennial-child", "abc", "4242"]);

    assert.equal(badFd.mode, "BAD_ARGUMENTS");
    assert.ok(badFd.error !== undefined);

    const badPid = checkChildMode(["node", "--perennial-child", "7", "xyz"]);

    assert.equal(badPid.mode, "BAD_ARGUMENTS");
    assert.ok(badPid.error !== undefined);

    const extra = checkChildMode(["node", "--perennial-child", "7", "4242", "extra"]);

    assert.equal(extra.mode, "BAD_ARGUMENTS");
    assert.ok(extra.error !== undefined);
  });
});

describe("native addon exports and pure helpers", () => {
  it("loads the native addon and returns non-empty baselineSqlFileTexts", () => {
    const addon = getAddon();
    const sqlFiles = unwrapSync("baselineSqlFileTexts", () => addon.baselineSqlFileTexts());

    assert.ok(sqlFiles.length > 0);
    assert.ok(sqlFiles.some((sql) => /CREATE TABLE/i.test(sql)));
  });

  it("runs pure formatters, parsers, and blueprint validation cleanly through the native addon", () => {
    const addon = getAddon();
    const uuid = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";

    const trFormatted = unwrapSync("formatTaskRunId", () => addon.formatTaskRunId(uuid));

    assert.equal(trFormatted.ok, true);

    const trParsed = unwrapSync("parseTaskRunId", () =>
      addon.parseTaskRunId(trFormatted.value ?? ""),
    );

    assert.equal(trParsed.ok, true);
    assert.equal(trParsed.value, uuid);

    const wkFormatted = unwrapSync("formatWorkerId", () => addon.formatWorkerId(99));

    assert.equal(wkFormatted.ok, true);

    const wkParsed = unwrapSync("parseWorkerId", () =>
      addon.parseWorkerId(wkFormatted.value ?? ""),
    );

    assert.equal(wkParsed.ok, true);
    assert.equal(wkParsed.value, 99);

    const badBlueprint = unwrapSync("parseGraphBlueprintData", () =>
      addon.parseGraphBlueprintData("{}"),
    );

    assert.equal(badBlueprint.ok, false);
  });
});

describe("CLI perennial/src/tools/bin.ts subprocess execution", () => {
  it("prints usage and exits 0 on --help and -h, and exits 64 on no command, without loading the native addon", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "perennial-no-addon-"));

    try {
      const hook = path.join(tmpDir, typeof Bun !== "undefined" ? "forbid-addon.ts" : "forbid-addon.cjs");

      writeFileSync(
        hook,
        typeof Bun !== "undefined"
          ? [
              "Bun.plugin({",
              "  name: 'forbid-native-addon',",
              "  setup(build) {",
              "    build.onResolve({ filter: /(load\\.ts$|child_host\\.ts$|check-exit\\.ts$|\\.node$|@perennial\\/native-)/ }, (args) => {",
              "      throw new Error('native addon load forbidden: ' + args.path);",
              "    });",
              "  },",
              "});",
              "",
            ].join("\n")
          : [
              "const Module = require('node:module');",
              "const origLoad = Module._load;",
              "Module._load = function (request, parent, isMain) {",
              "  const text = String(request);",
              "  if (text.endsWith('.node') || text.includes('perennial-engine-')) {",
              "    throw new Error('native addon load forbidden: ' + text);",
              "  }",
              "  return origLoad.apply(this, arguments);",
              "};",
              "process.dlopen = function (mod, filename) {",
              "  throw new Error('native addon load forbidden: ' + String(filename));",
              "};",
              "",
            ].join("\n"),
        "utf8",
      );

      const preloadFlag = typeof Bun !== "undefined" ? "--preload" : "--require";

      for (const [args, expected] of [
        [["--help"], 0],
        [["-h"], 0],
        [["check", "--help"], 0],
        [["worker", "--help"], 0],
        [[], 64],
        [["--help", "extra"], 64],
      ] as const) {
        // The dev addon preload of the test run reaches children through these two variables; this child loads no addon.
        const res = spawnSync(process.execPath, [preloadFlag, hook, BIN_PATH, ...args], {
          cwd: TS_ROOT,
          encoding: "utf8",
          env: { ...process.env, NODE_OPTIONS: "", BUN_OPTIONS: "" },
          timeout: 15_000,
        });

        assert.equal(res.status, expected, `${args.join(" ")}: ${res.stderr}`);

        if (expected === 0) {
          assert.match(res.stdout, /usage: perennial/);
          assert.equal(res.stderr, "");
        } else {
          assert.match(res.stderr, /Usage:/);
        }

        assert.doesNotMatch(res.stderr, /native addon load forbidden/);
      }
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  // An end by the signal itself has no exit status here. The kernel drops a signal with no listener for the first process of
  // a container, so the command needs a status of its own.
  for (const command of ["worker", "check"]) {
    it(`exits 143 at a SIGTERM while ${command} loads the module`, async () => {
      const tmpDir = mkdtempSync(path.join(os.tmpdir(), "perennial-cli-stop-"));
      const module = path.join(tmpDir, "app.ts");

      writeFileSync(module, 'process.stdout.write("the import runs\\n");\nawait new Promise((resolve) => setTimeout(resolve, 60_000));\n');

      const child = spawn(process.execPath, [BIN_PATH, command, module], { cwd: TS_ROOT, stdio: ["ignore", "pipe", "ignore"] });

      try {
        await once(child.stdout, "data");

        const ended = once(child, "exit");

        child.kill("SIGTERM");

        assert.deepEqual(await ended, [143, null]);
      } finally {
        child.kill("SIGKILL");
        rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  }

  for (const marker of [["--perennial-child"], ["--perennial-child", "3"], ["--perennial-child", "3", "no-pid"]]) {
    it(`exits 73 (BAD_ARGUMENTS) on the child marker ${marker.join(" ")}, and imports no module`, () => {
      const ended = runCli(["worker", "./no-such-module.ts", ...marker]);

      assert.equal(ended.status, BAD_ARGUMENTS_EXIT_CODE, ended.stderr);
      assert.match(ended.stderr, /^Perennial child process: the arguments are refused: /mu);
    });
  }

  it("exits 73 (BAD_ARGUMENTS) when a child start has no module path", () => {
    const preloadFlag = typeof Bun !== "undefined" ? "--preload" : "--import";

    // The launcher takes the marker of this parent out of the arguments, as in a child of a worker. Descriptor 3 is open.
    const ended = spawnSync(process.execPath, [preloadFlag, LAUNCHER_PATH, BIN_PATH, "worker", "--perennial-child", "3", String(process.pid)], {
      cwd: TS_ROOT,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe", "pipe"],
      timeout: 15_000,
    });

    assert.equal(ended.status, BAD_ARGUMENTS_EXIT_CODE, ended.stderr);
    assert.match(ended.stderr, /missing module path/u);
  });

  it("exits 64 (USAGE_INVALID, EX_USAGE of sysexits.h) when the module path is missing", () => {
    const missingModule = runCli(["check"]);

    assert.equal(missingModule.status, 64);
    assert.match(missingModule.stderr, /Usage:/);
  });

  it("exits 70 (WORKER_DEFECT, EX_SOFTWARE of sysexits.h) when serve throws, and writes the defect", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "perennial-cli-defect-"));

    try {
      const module = path.join(tmpDir, "app.ts");

      writeFileSync(
        module,
        [
          `import { Definitions, Perennial } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
          `const created = Perennial.create(Definitions({}), { database: { url: "postgresql://nobody@127.0.0.1:1/none" } });`,
          `if (created.kind !== "OK") { throw new Error("create"); }`,
          `export const app = created.value;`,
          `Object.defineProperty(app, "serve", { value: async () => { throw new Error("planned end of a service loop"); } });`,
        ].join("\n"),
        "utf8",
      );

      const ended = runCli(["worker", module]);

      assert.equal(ended.status, 70, ended.stderr);
      assert.match(ended.stderr, /planned end of a service loop/u);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("exits 70 (CHECK_CRASHED) when check --live throws and close also throws, and writes both errors", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "perennial-cli-live-check-error-"));

    try {
      const module = path.join(tmpDir, "app.ts");

      writeFileSync(
        module,
        [
          `import { Definitions, Perennial } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
          `const created = Perennial.create(Definitions({}), { database: { url: "postgresql://nobody@127.0.0.1:1/none" } });`,
          `if (created.kind !== "OK") { throw new Error("create"); }`,
          `export const app = created.value;`,
          `Object.defineProperty(app.ops, "checkLive", { value: async () => { throw new Error("live check boom"); } });`,
          `Object.defineProperty(app, "close", { value: async () => { throw new Error("close boom"); } });`,
        ].join("\n"),
        "utf8",
      );

      const ended = runCli(["check", "--live", module]);

      assert.equal(ended.status, 70, ended.stderr);
      assert.match(ended.stderr, /^perennial check --live: close also failed: Error: close boom$/mu);
      assert.match(ended.stderr, /^CHECK_CRASHED: Error: live check boom$/mu);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("exits 64 on a second module path and on an unknown command, and imports no module", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "perennial-cli-words-"));

    try {
      const first = path.join(tmpDir, "first.ts");
      const second = path.join(tmpDir, "second.ts");

      writeFileSync(first, 'process.stdout.write("imported");\n', "utf8");
      writeFileSync(second, 'process.stdout.write("imported");\n', "utf8");

      for (const [args, named] of [
        [["check", first, second], `perennial check: unexpected argument ${second}`],
        [["check", first, "--live", second], `perennial check: unexpected argument ${second}`],
        [["worker", first, second], `perennial worker: unexpected argument ${second}`],
        [["bogus", first], "perennial: unknown command bogus"],
      ] as const) {
        const refused = runCli(args);

        assert.equal(refused.status, 64, refused.stderr);
        assert.equal(refused.stdout, "");
        assert.ok(refused.stderr.startsWith(`${named}\nUsage:`), refused.stderr);
      }
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("exits 0 on `check` for a valid definitions module, 8 for invalid definitions, and 6 if the export is missing (the table of the Python command)", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "perennial-cli-test-"));

    try {
      const validMod = path.join(tmpDir, "valid_defs.ts");
      const invalidMod = path.join(tmpDir, "invalid_defs.ts");
      const emptyMod = path.join(tmpDir, "empty_defs.ts");

      writeFileSync(
        validMod,
        [
          `import { defineTask, Definitions, Duration, h, implement, ok, Queue, Retention, Retry } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
          `const q = Queue("default", { priority: 1 });`,
          `const t = defineTask({`,
          `  name: "cli_ok_task",`,
          `  input: h.none(),`,
          `  output: h.none(),`,
          `  execution: "SHARED_ASYNC",`,
          `  cancelGrace: Duration.seconds(5),`,
          `  queue: q,`,
          `  timeout: Duration.seconds(10),`,
          `  retry: Retry.none(),`,
          `  retention: Retention.days(7),`,
          `});`,
          `export const definitions = Definitions({ tasks: [implement(t, async () => ok(null))] });`,
          "",
        ].join("\n"),
        "utf8",
      );

      writeFileSync(
        invalidMod,
        [
          `import { defineTask, Definitions, Duration, h, implement, ok, Queue, Retention, Retry } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
          `const q = Queue("default", { priority: 1 });`,
          `const t = defineTask({`,
          `  name: "",`,
          `  input: h.none(),`,
          `  output: h.none(),`,
          `  execution: "SHARED_ASYNC",`,
          `  cancelGrace: Duration.seconds(5),`,
          `  queue: q,`,
          `  timeout: Duration.seconds(10),`,
          `  retry: Retry.none(),`,
          `  retention: Retention.days(7),`,
          `});`,
          `export const definitions = Definitions({ tasks: [implement(t, async () => ok(null))] });`,
          "",
        ].join("\n"),
        "utf8",
      );

      writeFileSync(emptyMod, "export const notDefinitions = 42;\n", "utf8");

      const okRes = runCli(["check", validMod]);

      assert.equal(okRes.status, 0, okRes.stderr);
      assert.match(okRes.stdout, /check passed: 1 definitions, 0 builders/);

      const invalidRes = runCli(["check", invalidMod]);

      assert.equal(invalidRes.status, 8, invalidRes.stdout);
      assert.match(invalidRes.stderr, /^\[PROBLEM\] NAME_INVALID \(.*\): /mu);
      assert.match(invalidRes.stderr, /^ {2}--> .*invalid_defs\.ts:\d+:\d+$/mu);

      const missingExportRes = runCli(["check", emptyMod]);

      assert.equal(missingExportRes.status, 6);
      assert.match(missingExportRes.stderr, /no 'definitions' export found/);

      const unknownCmdRes = runCli(["bogus", validMod]);

      // A command that does not exist is a command line called wrong: USAGE_INVALID (64).
      assert.equal(unknownCmdRes.status, 64);
      assert.match(unknownCmdRes.stderr, /Usage:/);

      // Definitions with no app can be checked, and no worker serves them.
      const noAppRes = runCli(["worker", validMod]);

      assert.equal(noAppRes.status, 2, noAppRes.stderr);
      assert.match(noAppRes.stderr, /no Perennial 'app' export found/);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("exits 70 when an error stops a check or a worker: no status of a check that ran, and none of a refused worker", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "perennial-cli-crash-"));

    try {
      const modulePath = path.join(tmpDir, "crash.ts");

      // The command knows an app by its list of tasks: this one has a task that no check can read, and a worker that breaks.
      writeFileSync(
        modulePath,
        'export const app = { _definitions: { _tasks: [null], _workflows: [] }, serve: async () => { throw new Error("planned"); } };\n',
        "utf8",
      );

      const check = runCli(["check", modulePath]);

      assert.equal(check.status, 70, check.stderr);
      assert.match(check.stderr, /^CHECK_CRASHED: TypeError: /mu);

      const worker = runCli(["worker", modulePath]);

      assert.equal(worker.status, 70, worker.stderr);
      assert.match(worker.stderr, /crash\.ts/u);
      assert.match(worker.stderr, /^WORKER_DEFECT: Error: planned$/mu);
      assert.equal(unwrapSync("checkExitCodeNamed", () => getAddon().checkExitCodeNamed("CHECK_CRASHED")), 70);

      // The crash handler keeps its own constant; the table of the core is its source.
      const ofTheCore = unwrapSync("workerExitCodeNamed", () => getAddon().workerExitCodeNamed("WORKER_DEFECT"));

      assert.deepEqual([worker.status, WORKER_DEFECT_EXIT_STATUS], [ofTheCore, ofTheCore]);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("reads the definitions of the app on `check`, and names an export that the worker does not serve", () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "perennial-cli-check-app-"));

    /** A module whose app serves two tasks; `one` is a value of `Definitions` with one task. */
    const moduleOf = (exported: readonly string[]): string =>
      [
        `import { defineTask, Definitions, Duration, h, Perennial, implement, ok, Retention } from ${JSON.stringify(PERENNIAL_INDEX_URL)};`,
        `const bodyOf = (name) => implement(defineTask({ name, input: h.none(), output: h.none(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10), retention: Retention.days(7) }), async () => ok(null));`,
        `const one = Definitions({ tasks: [bodyOf("first")] });`,
        `const two = Definitions({ tasks: [bodyOf("first"), bodyOf("second")] });`,
        `const created = Perennial.create(two, { database: { url: "postgresql://user@127.0.0.1:1/none" } });`,
        `if (created.kind !== "OK") { throw new Error(JSON.stringify(created.error.problems)); }`,
        ...exported,
        "",
      ].join("\n");

    try {
      const checkOf = (name: string, exported: readonly string[]) => {
        const modulePath = path.join(tmpDir, `${name}.ts`);

        writeFileSync(modulePath, moduleOf(exported), "utf8");

        return runCli(["check", modulePath]);
      };

      const notServed = /^perennial check: the export 'definitions' of .*other_definitions\.ts is not the value that its app was created with\. /mu;
      const other = checkOf("other_definitions", [`export const definitions = one;`, `export const app = created.value;`]);

      assert.equal(other.status, 0, other.stderr);
      assert.match(other.stdout, /check passed: 2 definitions, 0 builders/);
      assert.match(other.stderr, notServed);

      for (const [name, exported] of [
        ["same_definitions", [`export const definitions = two;`, `export const app = created.value;`]],
        ["only_the_app", [`export const app = created.value;`]],
        ["default_app", [`export default created.value;`]],
      ] as const) {
        const result = checkOf(name, exported);

        assert.equal(result.status, 0, `${name}: ${result.stderr}`);
        assert.match(result.stdout, /check passed: 2 definitions, 0 builders/, name);
        assert.doesNotMatch(result.stderr, /is not the value that its app was created with/, name);
      }
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
