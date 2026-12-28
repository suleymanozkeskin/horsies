// A process of `process_end.test.ts`: it leaves one thing open, as a module of a user does, and ends as a command ends.
// Arguments: the name of what it leaves open, the time for open work, and the time for a cleanup (both in milliseconds).

import { writeSync } from "node:fs";

import { endProcess } from "../../perennial/src/engine/process_end.ts";

/** The exit status of each case: not 0, so that a lost status is seen. */
export const CASE_EXIT_STATUS = 3;

/** How long the cleanup of a case takes. */
export const CASE_CLEANUP_MS = 1_500;

const STDOUT = 1;

function cleanUp(): void {
  setTimeout(() => {
    writeSync(STDOUT, "cleaned up\n");
  }, CASE_CLEANUP_MS);
}

function openTimer(): void {
  setInterval(() => undefined, CASE_CLEANUP_MS);
}

export const LEFT_OPEN = {
  "nothing": () => undefined,
  "a timer that nobody ends": openTimer,
  "a cleanup that began before the end": cleanUp,
  "a cleanup at beforeExit": () => {
    process.once("beforeExit", cleanUp);
  },
  "a cleanup at beforeExit that never ends": () => {
    process.once("beforeExit", openTimer);
  },
} as const satisfies Record<string, () => void>;

function isCase(name: string | undefined): name is keyof typeof LEFT_OPEN {
  return name !== undefined && name in LEFT_OPEN;
}

if (import.meta.main) {
  const [name, openWorkMs, cleanupMs] = process.argv.slice(2);

  if (!isCase(name)) {
    throw new Error(`no case ${String(name)}`);
  }

  process.on("exit", () => {
    writeSync(STDOUT, "exit hooks ran\n");
  });
  LEFT_OPEN[name]();
  endProcess(CASE_EXIT_STATUS, { openWorkMs: Number(openWorkMs), cleanupMs: Number(cleanupMs) });
}
