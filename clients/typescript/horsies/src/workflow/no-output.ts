// The value of a graph with no output. A build of a builder with no `outputType` returns `output: noGraphOutput`, and a
// child graph node of such a builder succeeds with it. The core stores that node's result as `{"ok": null}` (Python's
// `_completed_child_node` gives `Ok(None)`); the client reads the stored `null` as the frozen `noGraphOutput` value, so
// no reader sees `null` as a sentinel.
//
// A builder with no `outputType` keeps this wire type as the output of its parameters contract. The node checks, the
// read of a child graph node and an `h.taskOutcome` parameter of the builder then read and compare it as any output.

import type { CheckFailure } from "../codec/conversion.ts";
import { isObjectLike } from "../codec/values.ts";
import { conversionKind, NULL_KIND } from "../wire/kinds.ts";
import { err, ok } from "../wire/result.ts";
import { type Wire, wireOf } from "../wire/wire-type.ts";
import type { NoGraphOutput } from "./node.ts";

/** The one value of `NoGraphOutput`: the `output` of a build of a builder with no `outputType`. */
export const noGraphOutput: NoGraphOutput = Object.freeze({ kind: "noGraphOutput" });

/** The refusal of a value that is not `NoGraphOutput`. It holds no value. */
const NOT_NO_GRAPH_OUTPUT: CheckFailure = Object.freeze({
  issues: Object.freeze([Object.freeze({ kind: "notNoGraphOutput" as const, path: "kind" })]),
});

/** Whether `value` is the `NoGraphOutput` value: an object whose `kind` is `"noGraphOutput"`. Pure. */
export function isNoGraphOutput(value: unknown): value is NoGraphOutput {
  return isObjectLike(value) && "kind" in value && value.kind === noGraphOutput.kind;
}

/** The wire type of the success value of a child graph node of a builder with no output node. */
export const NO_GRAPH_OUTPUT_WIRE: Wire<NoGraphOutput> = wireOf<NoGraphOutput>(
  conversionKind(
    NULL_KIND,
    // The stored kind admits only `null`, so every stored value reads as `noGraphOutput`.
    () => ok(noGraphOutput),
    // A `NoGraphOutput` value is stored as `null`; another value is refused.
    (value) => (isNoGraphOutput(value) ? ok(null) : err(NOT_NO_GRAPH_OUTPUT)),
  ),
);
