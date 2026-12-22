// The lines that the bodies of the cases `core/tests/fixtures/body_ends/cases.toml` write, and what they say of a body.
//
// A body writes one line at its start, about every 50 ms while it runs, when it sees its stop, and at its end. The work that
// a body starts and does not wait for writes in the name of its body: a line about every 50 ms, and one when it ends by
// itself. A host that stops such work gives it no last line. A line is one JSON object, and each case has a file of its own.

import { appendFileSync, existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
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

/** `WORK_RUNS` and `WORK_ENDS` come from work that the body started, the other lines from the body. */
interface LaterLine extends BodyFacts {
  readonly kind: "RUNS" | "SEES_ITS_STOP" | "ENDS" | "WORK_RUNS" | "WORK_ENDS";
  readonly at: number;
}

/** One line of a body. `at`: the time of the wall clock, in milliseconds. */
export type BodyLine = StartLine | LaterLine;

/** The lines of the work that a body started and did not wait for. `isOver`: the work ended by itself. */
interface WorkOfABody {
  readonly startedAt: number;
  readonly lastLineAt: number;
  readonly isOver: boolean;
}

/** What the lines say of one body. `lastLineAt`: the last line of the body or of its work. */
export interface BodyLife extends BodyFacts {
  readonly startedAt: number;
  readonly stopSeenAt: number | "NOT_SEEN";
  readonly endedAt: number | "NOT_ENDED";
  readonly work: WorkOfABody | "NO_WORK";
  readonly lastLineAt: number;
  readonly processesGone: readonly number[];
}

/** Writes the lines of one body, and of its work. */
export interface BodyWriter {
  readonly number: number;
  readonly runs: () => void;
  readonly seesItsStop: () => void;
  readonly ends: () => void;
  readonly workRuns: () => void;
  readonly workEnds: () => void;
}

/** Whether the process `processId` lives. A process of another user is no process of the test. */
export function processLives(processId: number): boolean {
  try {
    return process.kill(processId, 0);
  } catch {
    return false;
  }
}

/** The body after its line `line`. Pure. */
function afterLine(body: BodyLife, { kind, at }: LaterLine): BodyLife {
  switch (kind) {
    case "RUNS":
      return { ...body, lastLineAt: at };
    case "SEES_ITS_STOP":
      return { ...body, lastLineAt: at, stopSeenAt: at };
    case "ENDS":
      return { ...body, lastLineAt: at, endedAt: at };
    case "WORK_RUNS":
    case "WORK_ENDS":
      return { ...body, lastLineAt: at, work: { startedAt: body.work === "NO_WORK" ? at : body.work.startedAt, lastLineAt: at, isOver: kind === "WORK_ENDS" } };
  }
}

/** Collects the bodies of lines. The lines of one body come in the order of their times. Two starts are two bodies, also
 * when all their facts are the same; a later line then belongs to the last of them. */
class BodyCollector {
  readonly #bodies: BodyLife[] = [];
  readonly #lastWithTheseFacts = new Map<string, number>();

  add(line: BodyLine): void {
    const { caseId, run, number, processId, at } = line;
    const facts = JSON.stringify([caseId, run, number, processId]);

    if (line.kind === "STARTS") {
      this.#lastWithTheseFacts.set(facts, this.#bodies.length);
      this.#bodies.push({ caseId, run, number, processId, startedAt: at, stopSeenAt: "NOT_SEEN", endedAt: "NOT_ENDED", work: "NO_WORK", lastLineAt: at, processesGone: line.processesGone });

      return;
    }

    const index = this.#lastWithTheseFacts.get(facts);
    const body = index === undefined ? undefined : this.#bodies[index];

    if (index === undefined || body === undefined) {
      throw new Error(`a line of a body that did not start: ${JSON.stringify(line)}`);
    }

    this.#bodies[index] = afterLine(body, line);
  }

  /** The bodies so far, in the order of their starts. */
  bodies(): readonly BodyLife[] {
    return this.#bodies.toSorted((one, other) => one.startedAt - other.startedAt);
  }
}

/** The bodies that wrote `lines`, in the order of their starts. Pure. */
export function bodiesOf(lines: readonly BodyLine[]): readonly BodyLife[] {
  const collector = new BodyCollector();

  for (const line of lines) {
    collector.add(line);
  }

  return collector.bodies();
}

/** Reads the bodies of a directory again and again. It parses each line once. */
export class BodyReader {
  readonly #directory: string;
  readonly #collector = new BodyCollector();
  /** How many characters of each file are read. */
  readonly #read = new Map<string, number>();

  constructor(directory: string) {
    this.#directory = directory;
  }

  /** The bodies of every whole line that stands in the files of the directory now, in the order of their starts. */
  bodies(): readonly BodyLife[] {
    for (const name of readdirSync(this.#directory)) {
      if (name.endsWith(FILE_END)) {
        const read = this.#read.get(name) ?? 0;
        const whole = wholeLinesOf(readFileSync(path.join(this.#directory, name), "utf8").slice(read));

        this.#read.set(name, read + whole.length);

        for (const line of parsedLines(whole)) {
          this.#collector.add(line);
        }
      }
    }

    return this.#collector.bodies();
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

function stopFileOf({ directory, run }: Omit<RunPlace, "caseId">): string {
  return path.join(directory, `${run}.stopped`);
}

/** Tells the first body of a run that the test made its stop. A durable body learns of a cancel or of a drain only in a call
 * of its context. */
export function tellOfTheStop(place: Omit<RunPlace, "caseId">): void {
  writeFileSync(stopFileOf(place), "");
}

/** Whether the test made the stop of the run. */
export function isStopMade(place: Omit<RunPlace, "caseId">): boolean {
  return existsSync(stopFileOf(place));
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

  const writerOf = (kind: LaterLine["kind"]) => (): void => {
    write({ kind, ...facts, at: Date.now() });
  };

  write({ kind: "STARTS", ...facts, at: Date.now(), processesGone });

  return {
    number: facts.number,
    runs: writerOf("RUNS"),
    seesItsStop: writerOf("SEES_ITS_STOP"),
    ends: writerOf("ENDS"),
    workRuns: writerOf("WORK_RUNS"),
    workEnds: writerOf("WORK_ENDS"),
  };
}

/** The body in the words of a failure text. The times count from its start. Pure. */
export function textOfBody({ caseId, run, number, processId, startedAt, stopSeenAt, endedAt, lastLineAt, work }: BodyLife): string {
  const after = (at: number | string): string => (typeof at === "number" ? `+${String(at - startedAt)}` : at);

  return `${caseId} number ${String(number)} of ${run} in process ${String(processId)} at ${String(startedAt)}: stop ${after(stopSeenAt)}, end ${after(endedAt)}, last line ${after(lastLineAt)}${work === "NO_WORK" ? "" : `, work ${after(work.startedAt)} to ${after(work.lastLineAt)}`}`;
}
