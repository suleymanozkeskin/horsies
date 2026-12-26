// The log output of the core in this process: `configureLogging`.
//
// The core writes its records to 19 named loggers of the `horsies` namespace. Each logger forwards the records at or
// above its threshold. The default threshold is WARNING; a worker process and a worker child take INFO when the
// program set no threshold. The default sink writes one line per record to stderr. A threshold that is set for a
// dotted parent (`horsies.workflow`) applies to the loggers below it, as in Python's `logging`.

import { isMainThread, workerData } from "node:worker_threads";

import type { LoggerKey, LoggerName, LoggingOptions, LogLevels, LogRecord, LogSink, LogThreshold } from "../api/types.ts";
import { getAddon, unwrapSync } from "./bridge.ts";
import type { NativeLogLevels, NativeLogRecord } from "./bridge.ts";
import { thrownText } from "../thrown-facts.ts";
import { seatMarkerOfWorkerData } from "./seat_marker.ts";
import { Instant } from "./value_kinds.ts";

/** The loggers of the core, in the order of the core's list. */
const LOGGER_NAMES = [
  "horsies.app",
  "horsies.bridge",
  "horsies.broker",
  "horsies.cli",
  "horsies.codec",
  "horsies.core",
  "horsies.db",
  "horsies.lifecycle",
  "horsies.listener",
  "horsies.monitoring",
  "horsies.scheduler",
  "horsies.scheduler.state",
  "horsies.sql",
  "horsies.telemetry",
  "horsies.web",
  "horsies.worker",
  "horsies.workflow.engine",
  "horsies.workflow.handle",
  "horsies.workflow.recovery",
] as const satisfies readonly LoggerName[];

/** The dotted parents of the loggers that are no logger themselves. */
const LOGGER_PARENTS = ["horsies", "horsies.workflow"] as const satisfies readonly LoggerKey[];

/** Every logger key ordered longest first so the first matching prefix wins without per-call filtering or sorting. */
const LOGGER_KEYS_LONGEST_FIRST: readonly LoggerKey[] = [...LOGGER_NAMES, ...LOGGER_PARENTS].sort(
  (left, right) => right.length - left.length,
);

/**
 * Set the thresholds and the sink of the core log records of this process. It can run before the first core call and at
 * any later time; it starts no core. The thresholds apply first: if the sink step then throws, the thresholds stay as
 * set. In a thread seat of a `SHARED_THREAD` child it does nothing: no core runs there, and the main thread of the
 * child, which loads the same program, holds the core log of the process.
 */
export function configureLogging(options: LoggingOptions): void {
  if (!isMainThread && seatMarkerOfWorkerData(workerData) !== undefined) {
    return;
  }

  const addon = getAddon();
  const { levels, sink } = options;

  if (levels !== undefined) {
    unwrapSync("setLogLevels", () => addon.setLogLevels(levelsArgument(levels)));
  }

  if (sink === undefined) {
    return;
  }

  switch (sink.kind) {
    case "STDERR":
      unwrapSync("resetLogSink", () => addon.resetLogSink());

      return;
    case "FUNCTION": {
      const guarded = guardedSink(sink.sink, (line) => void process.stderr.write(line));

      unwrapSync("setLogSink", () => addon.setLogSink(guarded));

      return;
    }

    default:
      sink satisfies never;
  }
}

/** The thresholds as the addon takes them: the default, and each logger that a key applies to. Pure. */
export function levelsArgument(levels: LogLevels): NativeLogLevels {
  const keyed = levels.loggers ?? {};

  return {
    defaultLevel: levels.default,
    loggers: LOGGER_NAMES.flatMap((logger) => {
      const level = keyedThreshold(logger, keyed);

      return level === undefined ? [] : [{ logger, level }];
    }),
  };
}

/** The threshold of the longest key that applies to `logger`, or none. Pure. */
function keyedThreshold(logger: LoggerName, keyed: Readonly<Partial<Record<LoggerKey, LogThreshold>>>): LogThreshold | undefined {
  for (let i = 0; i < LOGGER_KEYS_LONGEST_FIRST.length; i += 1) {
    const key = LOGGER_KEYS_LONGEST_FIRST[i];

    if (key === undefined) {
      continue;
    }

    const threshold = keyed[key];

    if (threshold !== undefined && (logger === key || logger.startsWith(`${key}.`))) {
      return threshold;
    }
  }

  return undefined;
}

const EMPTY_LOG_FIELDS: LogRecord["fields"] = Object.freeze([]);
const UNKNOWN_LOG_SOURCE: LogRecord["source"] = Object.freeze({ kind: "UNKNOWN" as const });

/** The public form of one record of the addon. Pure. */
export function publicRecord(record: NativeLogRecord): LogRecord {
  return {
    logger: record.logger,
    level: record.level,
    message: record.message,
    fields:
      record.fields.length === 0
        ? EMPTY_LOG_FIELDS
        : record.fields.map((field) => ({ name: field.name, value: publicFieldValue(field.value) })),
    time: Instant.fromEpochMicroseconds(record.epochMicros),
    thread: record.thread,
    source:
      record.source.kind === "known"
        ? { kind: "KNOWN", file: record.source.file, line: record.source.line }
        : UNKNOWN_LOG_SOURCE,
  };
}

/** The public form of one field value. Pure. */
function publicFieldValue(value: NativeLogRecord["fields"][number]["value"]): LogRecord["fields"][number]["value"] {
  switch (value.kind) {
    case "flag":
      return { kind: "FLAG", value: value.value };
    case "integer":
      return { kind: "INTEGER", value: value.value };
    case "float":
      return { kind: "FLOAT", value: value.value };
    case "text":
      return { kind: "TEXT", text: value.text };
    default:
      return value satisfies never;
  }
}

/**
 * The sink function for the addon: it hands each batch to `sink` and never throws. A throw of `sink` goes to
 * `writeError` as one line, and the answer `false` sends the batch to stderr. A Promise that `sink` returns gets a
 * rejection handler: a rejection goes to `writeError` with the count of rejected batches, and the process goes on. An
 * empty batch (one that the addon abandoned at its answer bound) does not reach `sink`.
 */
export function guardedSink(sink: LogSink, writeError: (line: string) => void): (records: readonly NativeLogRecord[]) => boolean {
  let rejectedBatches = 0;

  const report = (line: string): void => {
    try {
      writeError(line);
    } catch {
      // Nothing more can report it, and a throw must not reach the addon.
    }
  };

  return (records) => {
    if (records.length === 0) {
      return true;
    }

    let returned: unknown;

    try {
      returned = sink(records.map(publicRecord));
    } catch (cause) {
      report(`horsies: the log sink threw: ${thrownText(cause)}\n`);

      return false;
    }

    if (returned !== undefined) {
      const count = records.length;

      Promise.resolve(returned).then(undefined, (cause: unknown) => {
        rejectedBatches += 1;
        report(
          `horsies: the log sink rejected a batch of ${count} records (rejected batches: ${rejectedBatches}); the records are lost: ${thrownText(cause)}\n`,
        );
      });
    }

    return true;
  };
}
