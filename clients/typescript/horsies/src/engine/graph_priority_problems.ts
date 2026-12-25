// The node priorities that a blueprint cannot carry to the core: no whole number from 0 to 255. The core reads a
// priority from a byte and judges its bound (1 to 100), so these values never reach it. `check`, `Horsies.create` and
// `TestRuntime.create` answer them before the core check, with the code of the core: `VALUE_OUT_OF_BOUND`.

import { checkSubject } from "../api/invalid_config.ts";
import type { ConfigProblem } from "../api/types.ts";
import type { DefinitionsInternal } from "./definitions.ts";
import { buildGraphBlueprintJson, GraphBuildMistake } from "./graph.ts";
import type { Definitions } from "./types.ts";

/** One problem for each check input on which a graph builder gives a node a priority that the blueprint cannot carry.
 * Effects: runs the builder of each graph on its check inputs. Every other failure of a builder is left to the check. */
export function graphPriorityProblems(definitions: Definitions): readonly ConfigProblem[] {
  // SAFETY: a `Definitions` value is built by this package with its internal fields.
  const defs = definitions as DefinitionsInternal;
  const found: ConfigProblem[] = [];

  for (const impl of defs._workflows) {
    const body = impl._graphBody;

    if (body === undefined) {
      continue;
    }

    const version = `workflow ${impl._definition.name} version ${String(impl._definition.version)}`;

    for (const [index, checkInput] of body.checkInputs.entries()) {
      try {
        buildGraphBlueprintJson(body, checkInput, { kind: "SENT_BY_CALLER" }, { kind: "SENT_BY_CALLER" });
      } catch (thrown) {
        if (thrown instanceof GraphBuildMistake && thrown.code === "VALUE_OUT_OF_BOUND") {
          found.push({
            severity: "PROBLEM",
            location: { cause: "NOT_CAPTURED" },
            code: "VALUE_OUT_OF_BOUND",
            subject: checkSubject(`${version} check input ${String(index)}`),
            detail: thrown.message,
          });
        }
      }
    }
  }

  return found;
}
