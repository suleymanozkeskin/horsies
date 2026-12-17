// The floor lists of the body scan for TypeScript (section 4.2 of the check design). One entry is a path text that a
// call, a `new` expression or a member read must equal. This file is the TypeScript copy of the shared rule table; the
// generated copy of the rule-table package replaces it when that package is on the program branch.

/** The codes that the scan of a durable body or of a `record` compute produces. */
export type BodyFindingCode =
  | "DURABLE_BODY_READS_CLOCK"
  | "DURABLE_BODY_READS_RANDOMNESS"
  | "DURABLE_BODY_CALLS_NETWORK"
  | "DURABLE_BODY_CALLS_DATABASE"
  | "DURABLE_BODY_READS_ENVIRONMENT"
  | "DURABLE_BODY_READS_FILE"
  | "DURABLE_BODY_CONCURRENCY_PRIMITIVE"
  | "RECORD_FUNCTION_CALLS_HORSIES"
  | "RECORD_FUNCTION_DOES_IO"
  | "GRAPH_BUILDER_READS_CLOCK";

/** How an entry matches a path. `EXACT`: the path equals the entry. `PREFIX`: the path starts with the entry and a dot. */
export type PathMatch = "EXACT" | "PREFIX";

/** The form of the expression that a rule reads. */
export type SiteForm = "CALL" | "NEW" | "CALL_OR_NEW" | "MEMBER_READ";

/** One rule: the path, how it matches, and the forms of expression that it applies to. */
export interface PathRule {
  readonly path: string;
  readonly match: PathMatch;
  readonly form: SiteForm;
}

const exact = (path: string, form: SiteForm = "CALL"): PathRule => ({ path, match: "EXACT", form });
const prefix = (path: string, form: SiteForm = "CALL"): PathRule => ({ path, match: "PREFIX", form });

/** The clock: row 16 (durable body) and row 9 (graph builder). `new Date()` with no argument is read apart. */
export const CLOCK_RULES: readonly PathRule[] = [
  exact("Date.now"),
  exact("Date"),
  exact("performance.now"),
  exact("process.hrtime"),
  exact("process.hrtime.bigint"),
  prefix("Temporal.Now"),
];

export const RANDOMNESS_RULES: readonly PathRule[] = [
  exact("Math.random"),
  exact("crypto.randomUUID"),
  exact("crypto.getRandomValues"),
  exact("crypto.randomBytes"),
  exact("crypto.randomInt"),
];

export const NETWORK_RULES: readonly PathRule[] = [
  exact("fetch"),
  exact("WebSocket", "NEW"),
  exact("XMLHttpRequest", "NEW"),
  exact("http.request"),
  exact("http.get"),
  exact("https.request"),
  exact("https.get"),
  exact("net.connect"),
  exact("net.createConnection"),
  exact("dgram.createSocket"),
];

export const DATABASE_RULES: readonly PathRule[] = [
  exact("pg.Pool", "NEW"),
  exact("pg.Client", "NEW"),
  exact("postgres"),
  exact("PrismaClient", "NEW"),
];

export const ENVIRONMENT_RULES: readonly PathRule[] = [
  exact("process.env", "MEMBER_READ"),
  exact("Bun.env", "MEMBER_READ"),
  exact("Deno.env", "MEMBER_READ"),
];

export const FILE_RULES: readonly PathRule[] = [
  prefix("fs"),
  prefix("fsPromises"),
  exact("Bun.file"),
  exact("Bun.write"),
];

export const CONCURRENCY_RULES: readonly PathRule[] = [
  exact("Promise.all"),
  exact("Promise.allSettled"),
  exact("Promise.race"),
  exact("Promise.any"),
  exact("setTimeout"),
  exact("setInterval"),
  exact("setImmediate"),
  exact("queueMicrotask"),
  exact("Worker", "NEW"),
];

/** The rules of a durable body, by code. */
export const DURABLE_BODY_RULES: ReadonlyArray<{ readonly code: BodyFindingCode; readonly rules: readonly PathRule[] }> = [
  { code: "DURABLE_BODY_READS_CLOCK", rules: CLOCK_RULES },
  { code: "DURABLE_BODY_READS_RANDOMNESS", rules: RANDOMNESS_RULES },
  { code: "DURABLE_BODY_CALLS_NETWORK", rules: NETWORK_RULES },
  { code: "DURABLE_BODY_CALLS_DATABASE", rules: DATABASE_RULES },
  { code: "DURABLE_BODY_READS_ENVIRONMENT", rules: ENVIRONMENT_RULES },
  { code: "DURABLE_BODY_READS_FILE", rules: FILE_RULES },
  { code: "DURABLE_BODY_CONCURRENCY_PRIMITIVE", rules: CONCURRENCY_RULES },
];

/** The rules of a `record` compute: the I/O lists (rows 18, 19, 21) under one code (row 26). */
export const RECORD_IO_RULES: readonly PathRule[] = [...NETWORK_RULES, ...DATABASE_RULES, ...FILE_RULES];

/** The rules of a graph builder: the clock only (row 9). */
export const BUILDER_RULES: ReadonlyArray<{ readonly code: BodyFindingCode; readonly rules: readonly PathRule[] }> = [
  { code: "GRAPH_BUILDER_READS_CLOCK", rules: CLOCK_RULES },
];

/** The most bytes of one body source (the bound `BODY_SCAN_SOURCE_MAXIMUM_BYTES` of the core contract). */
export const BODY_SCAN_SOURCE_MAXIMUM_BYTES = 1_048_576;

/** The deepest nesting that the walk visits (`BODY_SCAN_DEPTH_MAXIMUM`). */
export const BODY_SCAN_DEPTH_MAXIMUM = 256;

/** The context methods whose first argument names a step target. */
export const STEP_CALL_METHODS: ReadonlySet<string> = new Set(["runStep", "startStep", "runChild", "startChild"]);
export const INLINE_STEP_METHODS: ReadonlySet<string> = new Set(["runInlineStep", "runDatabaseStep"]);
