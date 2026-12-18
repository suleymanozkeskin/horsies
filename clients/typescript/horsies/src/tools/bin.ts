#!/usr/bin/env node
// Horsies CLI entry point (`horsies check <module>`, `horsies worker <module>`,
// plus automatic child-process bootstrap when spawned by the native worker host).

import path from "node:path";
import { pathToFileURL } from "node:url";
import { check } from "../v9/app.ts";
import { childFlagIndex } from "../v9/child_flag.ts";
import { checkChildMode, serveChildProcess } from "../v9/child_host.ts";
import type { Definitions, FeedEvent, Horsies, ValueCodec } from "../v9/types.ts";

type ChildPartsOfApp = Pick<Parameters<typeof serveChildProcess>[0], "noticeHandlers" | "valueCodec" | "childProcessStart">;

function printUsage(): void {
  process.stderr.write(
    [
      "Usage:",
      "  horsies check <module-path>   Check definitions exported by <module-path>",
      "  horsies worker <module-path>  Run app.serve() on the Horsies app exported by <module-path>",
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

const NO_CHILD_PARTS: ChildPartsOfApp = {};

/**
 * What a child process takes from the app that its module exports: the notice handlers that the module registered
 * (the child delivers the notices to them), the value codec, and the child start hook of the worker config.
 */
function childPartsOfApp(app: Horsies): ChildPartsOfApp {
  // SAFETY: `Horsies.create` defines these three members, not enumerable, on every app it returns.
  const hidden = app as unknown as {
    readonly _noticeHandlers: ReadonlyMap<string, (event: FeedEvent) => void>;
    readonly _valueCodec: ValueCodec | undefined;
    readonly _childProcessStart: (() => Promise<void>) | undefined;
  };

  return {
    noticeHandlers: hidden._noticeHandlers,
    valueCodec: hidden._valueCodec,
    childProcessStart: hidden._childProcessStart,
  };
}

async function run(): Promise<number> {
  const args = process.argv.slice(2);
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
    const app = findExport<Horsies>(mod, ["app", "default"]);
    const childParts = app === undefined ? NO_CHILD_PARTS : childPartsOfApp(app);

    if (definitions === undefined) {
      process.stderr.write(`horsies child process: no 'definitions' export found in ${modulePath}\n`);

      return 2;
    }

    return await serveChildProcess({
      socketFd: childMode.socketFd,
      workerPid: childMode.workerPid,
      definitions,
      ...childParts,
    });
  }

  const command = args[0];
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
    const definitions = findExport<Definitions>(mod, ["definitions", "default"]);

    if (definitions === undefined) {
      process.stderr.write(`horsies check: no 'definitions' export found in ${modulePath}\n`);

      return 2;
    }

    const result = check(definitions);

    switch (result.kind) {
      case "ERR":
        for (const problem of result.error.problems) {
          process.stderr.write(`[${problem.severity}] [${problem.code}] ${problem.subject.text}: ${problem.detail}\n`);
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
