// The lines that the bodies of the cases `core/tests/fixtures/body_ends/cases.toml` write, and the rule that these lines
// keep: no body of a run, and no body on a seat, starts beside a body that still runs.
//
// A body writes one line at its start, about every 50 ms while it runs, and at its end. Work that a body left writes in
// the name of its body. A line is one JSON object, and each case has a file of its own.

import { appendFileSync, existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";

/** The time between two lines of a body that runs. */
export const LINE_EVERY_MS = 50;

const FILE_END = ".jsonl";

/** One body of a run. `number`: the number of the attempt or of the wake-up. */
interface BodyFacts {
  readonly caseId: string;
  readonly run: string;
  readonly number: number;
  readonly processId: number;
}

/** The first line of a body. `processesGone`: the processes of earlier bodies of its run that did not live any more. */
interface StartLine extends BodyFacts {
  readonly kind: "STARTS";
  readonly at: number;
  readonly processesGone: readonly number[];
}

interface LaterLine extends BodyFacts {
  readonly kind: "RUNS" | "ENDS";
  readonly at: number;
}

/** One line of a body. `at`: the time of the wall clock, in milliseconds. */
export type BodyLine = StartLine | LaterLine;

/** What the lines say of one body. `lastLine`: the kind of its last line; it is not `ENDS` when the process of the body
 * went away first, and when the host stopped the last work of the body. */
export interface BodyLife extends BodyFacts {
  readonly startedAt: number;
  readonly lastLineAt: number;
  readonly lastLine: BodyLine["kind"];
  readonly processesGone: readonly number[];
}

/** A body that started beside another one. `SAME_RUN`: both belong to one run. `SAME_PROCESS`: both ran in one process,
 * and the processes of the test have one seat each. */
export interface BodiesBesideEachOther {
  readonly shared: "SAME_RUN" | "SAME_PROCESS";
  readonly earlier: string;
  readonly later: string;
}

/** Writes the lines of one body. */
export interface BodyWriter {
  readonly number: number;
  readonly runs: () => void;
  readonly ends: () => void;
}

/** Whether the process `processId` lives. A process of another user is no process of the test. */
export function processLives(processId: number): boolean {
  try {
    return process.kill(processId, 0);
  } catch {
    return false;
  }
}

/** Reads the lines of a directory again and again. It parses each line once. */
export class LineReader {
  readonly #directory: string;
  readonly #lines: BodyLine[] = [];
  /** How many characters of each file are read. */
  readonly #read = new Map<string, number>();

  constructor(directory: string) {
    this.#directory = directory;
  }

  /** Every whole line that stands in the files of the directory now. */
  lines(): readonly BodyLine[] {
    for (const name of readdirSync(this.#directory)) {
      if (name.endsWith(FILE_END)) {
        const read = this.#read.get(name) ?? 0;
        const whole = wholeLinesOf(readFileSync(path.join(this.#directory, name), "utf8").slice(read));

        this.#read.set(name, read + whole.length);
        this.#lines.push(...parsedLines(whole));
      }
    }

    return this.#lines;
  }
}

/** The part of `content` up to its last line end: a writer can be at the last line. Pure. */
function wholeLinesOf(content: string): string {
  return content.slice(0, content.lastIndexOf("\n") + 1);
}

/** The lines of the text `whole`, which ends with a line end or is empty. Pure. */
function parsedLines(whole: string): readonly BodyLine[] {
  return whole
    .split("\n")
    .slice(0, -1)
    .map((line) => JSON.parse(line) as BodyLine);
}

/** The place of the lines of one run: the file of its case in `directory`. */
interface RunPlace {
  readonly directory: string;
  readonly caseId: string;
  readonly run: string;
}

function fileOf({ directory, caseId }: RunPlace): string {
  return path.join(directory, `${caseId}${FILE_END}`);
}

/** The bodies of a run that started so far. */
export function bodiesOfRun(place: RunPlace): readonly BodyLife[] {
  const file = fileOf(place);
  const written = existsSync(file) ? parsedLines(wholeLinesOf(readFileSync(file, "utf8"))) : [];

  return bodiesOf(written.filter((line) => line.run === place.run));
}

/** Writes the first line of a body in the file of its case. A body whose client gives it no number (`COUNTED`) takes the
 * next number of its run. */
export function startBody({ directory, caseId, run, number }: RunPlace & { readonly number: number | "COUNTED" }): BodyWriter {
  const file = fileOf({ directory, caseId, run });
  const earlier = number === 1 ? [] : bodiesOfRun({ directory, caseId, run });
  const facts: BodyFacts = { caseId, run, number: number === "COUNTED" ? earlier.length + 1 : number, processId: process.pid };
  const processesGone = earlier.map((body) => body.processId).filter((processId) => !processLives(processId));

  const write = (line: BodyLine): void => {
    appendFileSync(file, `${JSON.stringify(line)}\n`);
  };

  write({ kind: "STARTS", ...facts, at: Date.now(), processesGone });

  return {
    number: facts.number,
    runs: () => {
      write({ kind: "RUNS", ...facts, at: Date.now() });
    },
    ends: () => {
      write({ kind: "ENDS", ...facts, at: Date.now() });
    },
  };
}

/** The bodies that wrote `lines`, in the order of their starts. Two starts are two bodies, also when all their facts are
 * the same; a later line then belongs to the last of them. Pure. */
export function bodiesOf(lines: readonly BodyLine[]): readonly BodyLife[] {
  const bodies: BodyLife[] = [];
  const lastWithTheseFacts = new Map<string, number>();

  for (const line of [...lines].sort((one, other) => one.at - other.at)) {
    const { caseId, run, number, processId, at } = line;
    const facts = JSON.stringify([caseId, run, number, processId]);

    if (line.kind === "STARTS") {
      lastWithTheseFacts.set(facts, bodies.length);
      bodies.push({ caseId, run, number, processId, startedAt: at, lastLineAt: at, lastLine: "STARTS", processesGone: line.processesGone });
      continue;
    }

    const index = lastWithTheseFacts.get(facts);
    const body = index === undefined ? undefined : bodies[index];

    if (index === undefined || body === undefined) {
      throw new Error(`a line of a body that did not start: ${JSON.stringify(line)}`);
    }

    bodies[index] = { ...body, lastLineAt: at, lastLine: line.kind };
  }

  return bodies;
}

/** The body in the words of a failure text. Pure. */
export function textOfBody(body: BodyLife): string {
  return `${body.caseId} number ${String(body.number)} of ${body.run} in process ${String(body.processId)}, ${String(body.startedAt)} to ${String(body.lastLineAt)} (${body.lastLine})`;
}

/**
 * The bodies that started beside an earlier one:
 * - of the same run: the earlier body wrote a line after the start of the later one, or its last line is not `ENDS` and
 *   its process still lived at that start;
 * - in the same process, when each process has one seat: the earlier body wrote a line after the start of the later one.
 *
 * Pure.
 */
export function bodiesBesideEachOther(lines: readonly BodyLine[]): readonly BodiesBesideEachOther[] {
  const bodies = bodiesOf(lines);

  return bodies.flatMap((later, index) =>
    bodies.slice(0, index).flatMap((earlier): readonly BodiesBesideEachOther[] => {
      const shared = sharedBy(earlier, later);

      return shared === "NOTHING" ? [] : [{ shared, earlier: textOfBody(earlier), later: textOfBody(later) }];
    }),
  );
}

/** What `later` shares with `earlier`, which could still run at the start of `later`. Pure. */
function sharedBy(earlier: BodyLife, later: BodyLife): BodiesBesideEachOther["shared"] | "NOTHING" {
  const wroteAfterTheStart = earlier.lastLineAt > later.startedAt;

  if (earlier.run === later.run) {
    const couldStillRun = earlier.lastLine !== "ENDS" && !later.processesGone.includes(earlier.processId);

    return wroteAfterTheStart || couldStillRun ? "SAME_RUN" : "NOTHING";
  }

  return earlier.processId === later.processId && wroteAfterTheStart ? "SAME_PROCESS" : "NOTHING";
}
