#!/usr/bin/env node
// Horsies CLI entry point (`horsies check <module>`, `horsies worker <module>`,
// plus automatic child-process bootstrap when spawned by the native worker host).

import path from "node:path";
import { pathToFileURL } from "node:url";
import { processToolDeps, runTool } from "./run.ts";
import type { Definitions, Horsies } from "../v9/types.ts";

function printUsage(): void {
  process.stderr.write(
    [
      "Usage:",
      "  horsies check <module-path>   Check definitions exported by <module-path>",
      "  horsies worker <module-path>  Run app.serve() on the Horsies app exported by <module-path>",
      "  horsies get-docs [--output DIR] [--ref main]  Fetch the docs of this release",
      "  horsies skills install --target DIR [--force]  Copy the agent skill folder to DIR/horsies/",
      "  horsies --version             Print the package version",
      "",
    ].join("\n"),
  );
}

async function importUserModule(specifier: string): Promise<Record<string, unknown>> {
  const resolved = path.resolve(specifier);
  const url = pathToFileURL(resolved).href;

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  return (await import(url)) as Record<string, unknown>;
}

function findExport<T>(mod: Record<string, unknown>, names: readonly string[]): T | undefined {
  for (const name of names) {
    if (mod[name] !== undefined) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      return mod[name] as T;
    }
  }

  return undefined;
}

async function run(): Promise<number> {
  const args = process.argv.slice(2);
  const command = args[0];

  // The tool commands load no native addon: this branch runs before any module of the addon is imported.
  if (command === "get-docs" || command === "skills" || command === "-V" || command === "--version") {
    return runTool(args, processToolDeps());
  }

  const { checkChildMode, serveChildProcess } = await import("../v9/child_host.ts");
  const { childFlagIndex } = await import("../v9/child_flag.ts");
  const childMode = checkChildMode(process.argv);

  if (childMode.mode === "CHILD") {
    const flagIndex = childFlagIndex(process.argv) ?? process.argv.length;
    // The arguments before the flag are the ones of the worker command: `worker <module>`.
    const modulePath = process.argv.slice(2, flagIndex).filter((a) => !a.startsWith("-"))[1];

    if (modulePath === undefined || childMode.socketFd === undefined || childMode.workerPid === undefined) {
      process.stderr.write("horsies child process: missing module path, socket fd, or worker pid\n");

      return 2;
    }

    const mod = await importUserModule(modulePath);
    const definitions = findExport<Definitions>(mod, ["definitions", "default"]);

    if (definitions === undefined) {
      process.stderr.write(`horsies child process: no 'definitions' export found in ${modulePath}\n`);

      return 2;
    }

    return await serveChildProcess({
      socketFd: childMode.socketFd,
      workerPid: childMode.workerPid,
      definitions,
    });
  }

  const modulePath = args[1];

  if (command === undefined || command === "--help" || command === "-h") {
    printUsage();

    return 0;
  }

  if (modulePath === undefined) {
    printUsage();

    return 2;
  }

  const mod = await importUserModule(modulePath);

  if (command === "check") {
    const { check } = await import("../v9/app.ts");
    const definitions = findExport<Definitions>(mod, ["definitions", "default"]);

    if (definitions === undefined) {
      process.stderr.write(`horsies check: no 'definitions' export found in ${modulePath}\n`);

      return 2;
    }

    const result = check(definitions);

    switch (result.kind) {
      case "ERR":
        for (const problem of result.error.problems) {
          process.stderr.write(`[${problem.severity}] [${problem.code}] ${problem.subject}: ${problem.detail}\n`);
        }

        return 1;
      case "OK":
        process.stdout.write(
          `horsies check passed (${result.value.definitions} definitions, ${result.value.buildersRun} builders run)\n`,
        );

        return 0;
      default:
        return result satisfies never;
    }
  }

  if (command === "worker") {
    const app = findExport<Horsies>(mod, ["app", "default"]);

    if (app === undefined || typeof app.serve !== "function") {
      process.stderr.write(`horsies worker: no Horsies 'app' export found in ${modulePath}\n`);

      return 2;
    }

    const result = await app.serve();

    switch (result.kind) {
      case "ERR":
        process.stderr.write(`horsies worker refused [${result.error.code}]: ${result.error.detail}\n`);

        return 1;
      case "OK":
        return 0;
      default:
        return result satisfies never;
    }
  }

  printUsage();

  return 2;
}

run()
  .then((code) => {
    process.exitCode = code;
  })
  .catch((error: unknown) => {
    process.stderr.write(`${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
    process.exitCode = 1;
  });
