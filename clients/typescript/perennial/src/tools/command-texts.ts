// The texts that `perennial check` and `perennial worker` write themselves. The core renders the report of a check. Loads no
// addon.

import { fileURLToPath } from "node:url";

import type { WorkerStopped } from "../api/types.ts";
import type { ThrownValue } from "../engine/detached_failures.ts";

/** Whether `line` of a stack is a frame. */
function isFrame(line: string): boolean {
  return /^\s+at /u.test(line);
}

/** Whether `line` is a frame in the code of the user: it ends with a line and a column of a file, which is no file of the
 * runtime and not the command file at `commandUrl`. */
function isFrameOfTheUser(line: string, commandUrl: string): boolean {
  const namesAPlace = isFrame(line) && /:\d+:\d+\)?$/u.test(line);

  return namesAPlace && !/[( ](?:node|native):/u.test(line) && !line.includes(commandUrl) && !line.includes(fileURLToPath(commandUrl));
}

/** Where the parser of Bun stopped. Its error (`BuildMessage`) has this place and no stack. */
interface ParserPosition {
  readonly file: string;
  readonly line: number;
  readonly column: number;
}

function parserPositionOf(error: Error): ParserPosition | undefined {
  if (error.name !== "BuildMessage" || !("position" in error) || error.position === null) {
    return undefined;
  }

  // SAFETY: the `position` of a `BuildMessage` is `null` or this object.
  return error.position as ParserPosition;
}

/**
 * What `error` says about its place in the code of the user: its stack up to the last frame there, or the line that does
 * not parse. `undefined` when it names no such place, for example when the module of the command does not exist.
 */
function placeInTheCode(error: Error, commandUrl: string): string | undefined {
  const lines = String(error.stack ?? "").split("\n");
  const lastOfTheUser = lines.findLastIndex((line) => isFrameOfTheUser(line, commandUrl));

  if (lastOfTheUser !== -1) {
    return lines.slice(0, lastOfTheUser + 1).join("\n");
  }

  if (error instanceof SyntaxError) {
    // Node writes the line that does not parse before the error.
    return lines.filter((line) => !isFrame(line)).join("\n");
  }

  const position = parserPositionOf(error);

  if (position === undefined) {
    return undefined;
  }

  return `${error.name}: ${error.message}\n    at ${position.file}:${String(position.line)}:${String(position.column)}`;
}

/**
 * What a command writes when the import of the module raised `error`: the stack of the error and of each cause, up to the
 * code of the user, then the line `APP_IMPORT_RAISED: <message>`. `commandUrl`: the URL of the command file, whose frames
 * are left out. Pure.
 */
export function importErrorText(error: ThrownValue, commandUrl: string): string {
  const places: string[] = [];
  const seen = new Set<ThrownValue>();
  let current = error;

  while (current instanceof Error && !seen.has(current)) {
    const place = placeInTheCode(current, commandUrl);

    if (place !== undefined) {
      places.push(current === error ? place : `caused by: ${place}`);
    }

    seen.add(current);
    // SAFETY: the cause of an error is any value that the program gave it.
    current = current.cause as ThrownValue;
  }

  return [...places, `APP_IMPORT_RAISED: ${error instanceof Error ? error.message : String(error)}`, ""].join("\n");
}

/** The line of a stopped worker, in the form of the other clients: the fraction of a second has six digits, or is left out
 * when it is zero. Pure. */
export function stoppedWorkerLine(stopped: WorkerStopped): string {
  const inUtc = stopped.stoppedAt.toJSON().slice(0, -"Z".length);

  return `worker stopped (${stopped.cause}) at ${inUtc}+00:00\n`;
}

/** The line about a function of the locator that returned `returned`, which is no result of `Perennial.create`. Pure. */
export function noCreateResultText(returned: string): string {
  return `the function of the module returned ${returned}; it must return the result of Perennial.create`;
}
