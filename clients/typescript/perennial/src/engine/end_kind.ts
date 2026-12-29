// How a run ended, from the text that the core gives for it.

import type { RunEndKind } from "../api/types.ts";
import { PerennialDefect } from "../defect.ts";

/** The end kind that the core names. Defect: a kind that this client does not know. Pure. */
export function runEndKindOf(raw: string, subject: string): RunEndKind {
  switch (raw) {
    case "COMPLETED":
    case "FAILED":
    case "CANCELLED":
    case "DEADLINE_PASSED":
      return raw;
    default:
      throw new PerennialDefect(subject, `the core gave the end kind ${JSON.stringify(raw)}, which is not an end kind of this client`);
  }
}
