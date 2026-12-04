// `implementation.run(input, runtime)`: a run of a task body with no worker, no database and no addon. It checks the
// input and the output with the contract's types, as a worker does:
// 1. the input encodes with the contract's parameters and reads back (as a send does); a refusal is the outcome
//    `WORKER_SERIALIZATION_ERROR`, with no body call;
// 2. the body runs through the body adapter of the child (the input decode, the body, the read-back of the value,
//    the error mapping). The value goes through the sliced end path of a child, with a port that keeps the pieces of
//    its text in JavaScript under the core's bound of a result (`TestRunBlocks`): the text is never one string;
// 3. the stored outcome reads as a task read gives it: the value (read from the pieces), or the task error. A text
//    above the bound ends with the core's over-bound `WORKER_SERIALIZATION_ERROR`: its message and its data keys come
//    from the core through the catalog.
// A custom code that the core's rules would refuse is not checked here: that check needs the addon.

import {
  MAX_JSON_DEPTH,
  MAX_RESULT_VALUE_BYTES,
  REFUSED_OUTCOME_KEY,
  REFUSED_OUTCOME_VALUE,
  RESULT_OVER_BOUND_BYTES_KEY,
  RESULT_OVER_BOUND_MESSAGE,
  RESULT_OVER_BOUND_TASK_NAME_KEY,
} from "../_catalog/codec_bounds.ts";
import { BUILT_IN_TASK_CODES } from "../_catalog/task_code.ts";
import type { JsonPieces } from "../codec/json-text.ts";
import { encodeParametersWithReadBack } from "../codec/read-back.ts";
import { decodeValueOfPieces } from "../codec/reader.ts";
import { decodeJsonNode } from "../codec/json-value.ts";
import { readTree } from "../codec/number-text.ts";
import { refusalText, ROOT_PATH } from "../codec/refusal.ts";
import { writtenPiecesOf } from "../codec/writer.ts";
import { runBody, type StoredBodyOutcome } from "../child/body.ts";
import type { EndPathAppend, EndPathLatch, EndPathPort, EndPathProgress } from "../child/end-path.ts";
import { NO_BODY_OBSERVER } from "../child/body-observer.ts";
import type { LoopHolder, LoopMarks } from "../child/run-table.ts";
import type { ThreadTaskRuntime } from "../child/runtime.ts";
import { type CompiledContract, compileContract } from "../contract/compile.ts";
import type { ImplementationParts } from "../contract/implementation.ts";
import type { ErrorCodePart } from "../native/sends/addon.ts";
import { ClientDefect } from "../thrown-errors.ts";
import type { BuiltInTaskCode, TaskError, TaskOutcome } from "../wire/task-error.ts";
import { unreachable } from "../wire/unreachable.ts";

/** The loop marks of a test run: no loop watch runs. */
const NO_LOOP_MARKS: LoopMarks = Object.freeze({
  hold: (): LoopHolder => NO_HOLDER,
  restore: (): void => undefined,
  endPath: <T>(work: () => T): T => work(),
});

const NO_HOLDER: LoopHolder = Object.freeze({ kind: "noRun" });

/** Whether the blocks of a test run take pieces: the pieces so far and their bytes, or the over-bound ending. */
type TestBlocksState =
  | { readonly kind: "writing"; readonly pieces: string[]; bytes: number }
  | { readonly kind: "overBound" };

/** What the blocks of a test run hold after the walk: the text in pieces, or the over-bound ending. */
export type TestBlocksWritten = { readonly kind: "written"; readonly text: JsonPieces } | { readonly kind: "overBound" };

const LATCHED: EndPathLatch = Object.freeze({ kind: "latched" });
const CONTINUE: EndPathProgress = Object.freeze({ kind: "continue" });
const APPENDED: EndPathAppend = Object.freeze({ kind: "appended" });
const OVER_BOUND: EndPathAppend = Object.freeze({ kind: "overBound" });

/**
 * The result blocks of a test run, in JavaScript: the pieces that the sliced end path appends, under a bound of bytes
 * (by default the core's bound of a result, `MAX_RESULT_VALUE_BYTES`). A piece that would pass the bound is kept out,
 * and every piece before it is dropped, as the core does. The port has no latch (a test run has no deadline) and no
 * stop; its loop turn is one microtask. Effects: its own fields.
 */
export class TestRunBlocks {
  readonly #bound: number;
  #state: TestBlocksState = { kind: "writing", pieces: [], bytes: 0 };

  /** Blocks of at most `bound` bytes in all. A test gives a lower bound to reach it with a small value. */
  constructor(bound: number = MAX_RESULT_VALUE_BYTES) {
    this.#bound = bound;
  }

  /** The end-path port of the run that writes into these blocks. */
  port(): EndPathPort {
    return {
      latch: () => LATCHED,
      append: (piece) => this.#append(piece),
      work: () => CONTINUE,
      turn: () => Promise.resolve(),
    };
  }

  /** The text that the walk wrote, or the over-bound ending. Pure. */
  written(): TestBlocksWritten {
    const state = this.#state;

    switch (state.kind) {
      case "writing":
        return { kind: "written", text: writtenPiecesOf(state.pieces) };
      case "overBound":
        return { kind: "overBound" };
      default:
        return unreachable(state, "TestRunBlocks.written");
    }
  }

  #append(piece: string): EndPathAppend {
    const state = this.#state;

    switch (state.kind) {
      case "writing": {
        const bytes = state.bytes + Buffer.byteLength(piece, "utf8");

        if (bytes > this.#bound) {
          this.#state = { kind: "overBound" };

          return OVER_BOUND;
        }

        state.pieces.push(piece);
        state.bytes = bytes;

        return APPENDED;
      }

      case "overBound":
        return OVER_BOUND;
      default:
        return unreachable(state, "TestRunBlocks.append");
    }
  }
}

/**
 * Run the body of `implementation` with `input` and `runtime`; give its outcome as a task read gives it. The value
 * goes into `blocks`; a test gives blocks with a lower bound.
 */
export async function runImplementation(
  implementation: ImplementationParts,
  input: object,
  runtime: ThreadTaskRuntime,
  blocks: TestRunBlocks = new TestRunBlocks(),
): Promise<TaskOutcome<unknown>> {
  const compiled = compileContract(implementation.contract);

  if (!compiled.ok) {
    throw new ClientDefect({ subject: "implementation.run", rule: "the contract of the implementation does not compile" });
  }

  const taskName = compiled.value.record.name;
  const written = encodeParametersWithReadBack(compiled.value.parameters, input);

  if (!written.ok) {
    const message = `task input does not encode as ${taskName}.input: ${refusalText(written.error)}`;

    return failed({
      kind: "builtIn",
      code: "WORKER_SERIALIZATION_ERROR",
      message,
      data: { expected_type: `${taskName}.input`, validation_error: message },
      exception: null,
      subWorkflow: null,
    });
  }

  const outcome = await runBody({
    start: { kind: "given", inputJson: written.value, runtime },
    implementation,
    compiled: compiled.value,
    mark: { taskId: runtime.taskId, taskName, attempt: runtime.fencingToken.value },
    marks: NO_LOOP_MARKS,
    observation: NO_BODY_OBSERVER.enter({ kind: "notRecorded" }),
    endPath: { kind: "sliced", port: blocks.port() },
  });

  return outcomeOf(compiled.value, outcome, blocks);
}

function failed(error: TaskError): TaskOutcome<unknown> {
  return Object.freeze({ kind: "failed", error: Object.freeze(error) });
}

/** The read of a stored outcome. A text that the adapter wrote and that does not read again is a defect. */
function outcomeOf(compiled: CompiledContract, outcome: StoredBodyOutcome, blocks: TestRunBlocks): TaskOutcome<unknown> {
  switch (outcome.kind) {
    case "value":
      // A test run walks its value through its blocks: only the `whole` host stores one text.
      throw new ClientDefect({ subject: "implementation.run", rule: "a test run ended a body with one stored text" });
    case "blocks":
      return succeeded(decodeValueOfPieces(compiled.output, writtenText(blocks.written()), "worker"));
    case "overBound":
      return failed(overBoundError(compiled.record.name));
    case "error":
      return failed(storedError(outcome));
    default:
      return unreachable(outcome, "outcomeOf");
  }
}

/** The text in the blocks of a run whose walk ended `written`. Blocks that ended over the bound are a defect then. */
function writtenText(written: TestBlocksWritten): JsonPieces {
  switch (written.kind) {
    case "written":
      return written.text;
    case "overBound":
      throw new ClientDefect({ subject: "implementation.run", rule: "a written walk left its blocks over the bound" });
    default:
      return unreachable(written, "writtenText");
  }
}

/**
 * The core's error of a result above its bound, for the task `taskName`: the message and the data keys of the core,
 * from the catalog, and the core's bound (`MAX_RESULT_VALUE_BYTES`), whatever the bound of the blocks was.
 */
function overBoundError(taskName: string): TaskError {
  return {
    kind: "builtIn",
    code: "WORKER_SERIALIZATION_ERROR",
    message: RESULT_OVER_BOUND_MESSAGE,
    data: {
      [RESULT_OVER_BOUND_TASK_NAME_KEY]: taskName,
      [RESULT_OVER_BOUND_BYTES_KEY]: MAX_RESULT_VALUE_BYTES,
      [REFUSED_OUTCOME_KEY]: REFUSED_OUTCOME_VALUE,
    },
    exception: null,
    subWorkflow: null,
  };
}

/** The outcome of a value that read back. A value that does not read again is a defect. */
function succeeded(value: ReturnType<typeof decodeValueOfPieces>): TaskOutcome<unknown> {
  if (!value.ok) {
    throw new ClientDefect({ subject: "implementation.run", rule: "a value that read back does not read again" });
  }

  return Object.freeze({ kind: "succeeded", value: value.value });
}

/** The task error of a stored error outcome. */
function storedError(outcome: Extract<StoredBodyOutcome, { kind: "error" }>): TaskError {
  const data = decodeJsonNode(readTree(outcome.data), ROOT_PATH, 0, MAX_JSON_DEPTH);

  if (!data.ok) {
    throw new ClientDefect({ subject: "implementation.run", rule: "the error data that the codec wrote does not read again" });
  }

  const parts = outcome.parts;

  return {
    ...codeOfPart(parts.code),
    message: parts.message.kind === "text" ? parts.message.text : null,
    data: data.value,
    exception:
      parts.exception.kind === "record"
        ? {
            type: parts.exception.className,
            module: parts.exception.module,
            message: parts.exception.message,
            repr: parts.exception.repr,
            traceback: parts.exception.traceback,
          }
        : null,
    subWorkflow: null,
  };
}

/** The tag and the code of the code part of the adapter. */
function codeOfPart(
  part: ErrorCodePart,
): { readonly kind: "custom"; readonly code: string } | { readonly kind: "builtIn"; readonly code: BuiltInTaskCode } {
  switch (part.kind) {
    case "custom":
      return { kind: "custom", code: part.code };
    case "builtIn":
      return { kind: "builtIn", code: builtInCode(part.code) };
    default:
      return unreachable(part, "codeOfPart");
  }
}

/** A built-in code of the adapter. Another text is a defect. */
function builtInCode(code: string): BuiltInTaskCode {
  const found = BUILT_IN_TASK_CODES.find((known) => known === code);

  if (found === undefined) {
    throw new ClientDefect({ subject: "implementation.run", rule: `the adapter gave the built-in code ${code}, which the catalog does not hold` });
  }

  return found;
}
