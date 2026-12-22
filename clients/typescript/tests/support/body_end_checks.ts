// The checks that the live suite of how a body ends makes over the lines of the bodies. All of them are pure.
//
// One check looks for the fault: a body that starts beside one that still runs, in its run or on its seat. The others look
// whether a case could show the fault at all: the body did what its case says, and another run waited for its seat.

import type { BodyEndCase } from "./body_end_cases.ts";
import { TIMEOUT_MS } from "./body_end_cases.ts";
import { LINE_EVERY_MS, textOfBody, type BodyLife } from "./body_end_lines.ts";

/** The least time that a body goes on after its stop, or that the work of a body goes on after its end. It is longer than
 * the shortest wait of a retry (1 s): a retry or another run that waits for nothing starts in this time. */
const GOES_ON_FOR_MS = 2_500;

/** The most time from what ends a body to its end. */
const ENDS_WITHIN_MS = 1_000;

/** The most time between the last line of a body and the end of its process. */
const A_FEW_LINES_MS = 4 * LINE_EVERY_MS;

/** A body that started beside other ones. `SAME_RUN`: an earlier body of its run still ran. `NO_FREE_SEAT`: as many bodies
 * as its process has seats still ran there. */
export interface StartedBeside {
  readonly shared: "SAME_RUN" | "NO_FREE_SEAT";
  readonly later: string;
  readonly earlier: readonly string[];
}

/** Whether `earlier`, or the work that it left, could still run when `later` started. A body that wrote no end runs as
 * long as its process lives: it can be held where it writes no line. */
function stillRanAt(earlier: BodyLife, later: BodyLife): boolean {
  const lived = earlier.processId === later.processId || !later.processesGone.includes(earlier.processId);

  return earlier.lastLineAt > later.startedAt || (earlier.endedAt === "NOT_ENDED" && lived);
}

/** The bodies that started beside an earlier one, when each process has `seats` seats. */
export function startedBeside(bodies: readonly BodyLife[], seats: number): readonly StartedBeside[] {
  const inOrder = bodies.toSorted((one, other) => one.startedAt - other.startedAt);

  return inOrder.flatMap((later, index) => {
    const running = inOrder.slice(0, index).filter((earlier) => stillRanAt(earlier, later));
    const ofTheRun = running.filter((earlier) => earlier.run === later.run);
    const inTheProcess = running.filter((earlier) => earlier.processId === later.processId);
    const found = (shared: StartedBeside["shared"], earlier: readonly BodyLife[]): StartedBeside => ({ shared, later: textOfBody(later), earlier: earlier.map((body) => textOfBody(body)) });

    return [
      ...(ofTheRun.length > 0 ? [found("SAME_RUN", ofTheRun)] : []),
      ...(inTheProcess.length >= seats ? [found("NO_FREE_SEAT", inTheProcess)] : []),
    ];
  });
}

/** The bodies that started while `body`, or its work, still ran: of its run, or on its seat, the only one of its process. */
export function startedWhileItRan(body: BodyLife, bodies: readonly BodyLife[]): readonly string[] {
  return bodies
    .filter((later) => later !== body && later.startedAt >= body.startedAt && (later.run === body.run || later.processId === body.processId) && stillRanAt(body, later))
    .map((later) => textOfBody(later));
}

/** The most bodies that ran at one time in one process. */
export function mostAtOnce(bodies: readonly BodyLife[]): number {
  const besideAtTheStartOf = (body: BodyLife): number => bodies.filter((other) => other.processId === body.processId && other.startedAt <= body.startedAt && other.lastLineAt > body.startedAt).length;

  return Math.max(0, ...bodies.map((body) => besideAtTheStartOf(body)));
}

/** What the lines of `body` do not show of what its case says, or `DONE`. */
export function rowOf(bodyCase: BodyEndCase, body: BodyLife): string {
  switch (bodyCase.does) {
    case "RETURNS":
    case "RAISES":
      return body.endedAt !== "NOT_ENDED" && body.stopSeenAt === "NOT_SEEN" ? "DONE" : "it did not end by itself";
    case "ENDS_ITS_PROCESS":
    case "BLOCKS_ITS_LOOP":
    case "NEVER_ENDS":
      return body.endedAt === "NOT_ENDED" ? "DONE" : "it wrote its end";
    case "STOPS_AT_THE_REQUEST":
    case "ENDS_AT_THE_CANCEL":
      return endsSoon(body);
    case "GOES_ON_FOR_A_TIME":
      return goesOn(bodyCase, body);
    case "LEAVES_WORK":
      return leavesWork(bodyCase, body);
    case "LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL":
    case "LEAVES_WORK_THAT_NEVER_ENDS":
      return body.endedAt !== "NOT_ENDED" && body.work !== "NO_WORK" && body.work.lastLineAt > body.endedAt && !body.work.isOver ? "DONE" : "the host or the end of the process stopped no work that ran after the end of the body";
  }
}

function endsSoon({ stopSeenAt, endedAt }: BodyLife): string {
  if (stopSeenAt === "NOT_SEEN" || endedAt === "NOT_ENDED") {
    return "it did not see its stop and end";
  }

  return endedAt - stopSeenAt <= ENDS_WITHIN_MS ? "DONE" : `it ended only ${String(endedAt - stopSeenAt)} ms after its stop`;
}

/** A body that wrote no end went on up to the end of its process. A database step does not see its stop: its timeout
 * passes. The worker kills a child whose only thread task passed its timeout, at that timeout, so the task may not see its
 * stop before. */
function goesOn({ body: kind }: BodyEndCase, { startedAt, stopSeenAt, endedAt, lastLineAt }: BodyLife): string {
  if (kind === "SHARED_THREAD_TASK" && stopSeenAt === "NOT_SEEN" && endedAt === "NOT_ENDED") {
    return lastLineAt - startedAt >= TIMEOUT_MS - A_FEW_LINES_MS ? "DONE" : "it ended before its timeout";
  }

  const stoppedAt = kind === "DATABASE_STEP" ? startedAt + TIMEOUT_MS : stopSeenAt;

  if (stoppedAt === "NOT_SEEN") {
    return "it did not see its stop";
  }

  return endedAt === "NOT_ENDED" || endedAt - stoppedAt >= GOES_ON_FOR_MS ? "DONE" : `it went on for only ${String(endedAt - stoppedAt)} ms after its stop`;
}

/** The work of a body that ended by itself runs to its own end. The host may stop the work of a body that it stopped: such
 * work was open at the end of the body. */
function leavesWork({ stop }: BodyEndCase, { endedAt, work }: BodyLife): string {
  if (endedAt === "NOT_ENDED" || work === "NO_WORK" || (work.isOver && work.lastLineAt <= endedAt)) {
    return "it did not end while work of it ran";
  }

  const endedByItself = stop === "NOTHING" || stop === "NEW_SEGMENT";

  return !endedByItself || work.lastLineAt - endedAt >= GOES_ON_FOR_MS ? "DONE" : `its work ran for only ${String(work.lastLineAt - endedAt)} ms after its end`;
}

/** What ran beside `body` in its child process, in the word of the list, or what the lines of `neighbour` do not show: it
 * held its seat from before the body to after its last line, and ended by itself. */
export function besideOf(body: BodyLife, neighbour: BodyLife | "NO_NEIGHBOUR"): string {
  if (neighbour === "NO_NEIGHBOUR") {
    return "NOTHING";
  }

  if (neighbour.processId !== body.processId) {
    return "the run beside it has another process";
  }

  return neighbour.startedAt <= body.startedAt && neighbour.endedAt !== "NOT_ENDED" && neighbour.endedAt >= body.lastLineAt ? "A_RUN_WITH_TIME" : "the run beside it did not run the whole time";
}

/** A run that waits for a seat: when the test sent it, and when its body started. */
export interface WaitingRun {
  readonly sentAt: number;
  readonly startedAt: number | "NOT_STARTED";
}

/** How long `body`, or its work, went on after its stop. A body that saw no stop ended by itself. Pure. */
function wentOnFor({ stopSeenAt, endedAt, lastLineAt }: BodyLife): number {
  const stoppedAt = stopSeenAt === "NOT_SEEN" ? endedAt : stopSeenAt;

  return stoppedAt === "NOT_ENDED" ? 0 : lastLineAt - stoppedAt;
}

/** Whether another run could have taken the seat of `body` while it ran: `TAKEN_AFTER_IT`, or what the lines do not show.
 * A run waited for a seat of that kind the whole time, and another run came to the seat after the body. When the body went
 * on for a time after its stop, that run came in less time: it had come beside the body to a seat that was free at the
 * stop. `bodies`: all bodies of the worker. `waiting`: the runs that waited for a seat of that kind. */
export function seatOf(body: BodyLife, child: BodyEndCase["child"], bodies: readonly BodyLife[], waiting: readonly WaitingRun[]): string {
  if (!waiting.some(({ sentAt, startedAt }) => sentAt < body.lastLineAt && (startedAt === "NOT_STARTED" || body.lastLineAt <= startedAt))) {
    return "no run waited for the seat";
  }

  // The seat went away with its process.
  if (child === "REPLACED") {
    return "TAKEN_AFTER_IT";
  }

  const next = bodies.filter((other) => other.processId === body.processId && other.run !== body.run && other.startedAt >= body.lastLineAt).map(({ startedAt }) => startedAt);

  if (next.length === 0) {
    return "no run came to the seat after the body";
  }

  const [after, wentOn] = [Math.min(...next) - body.lastLineAt, wentOnFor(body)];

  return wentOn < GOES_ON_FOR_MS || after < wentOn ? "TAKEN_AFTER_IT" : `the next run came to the seat only ${String(after)} ms after a body that went on for ${String(wentOn)} ms`;
}
