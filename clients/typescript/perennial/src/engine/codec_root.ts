// The root of a codec context, from the text that the core gives for it. The core separates the four kinds by a prefix
// (`CodecRoot::to_text`): `tr_` and `wr_` begin the text form of a run id, and `sc_` and `hc_` stand before the uuid of
// a schedule and of a held call.

import { makeTaskRunIdFromWire, makeWorkflowRunIdFromWire, TASK_RUN_ID_PREFIX, WORKFLOW_RUN_ID_PREFIX } from "./ids.ts";
import { PerennialDefect } from "./results.ts";
import type { CodecRoot } from "./types.ts";

const SCHEDULE_ROOT_PREFIX = "sc_";
const HELD_CALL_ROOT_PREFIX = "hc_";

/** The root that `text` names. A text of no known kind is a defect: a codec that takes its key by the root would take the
 * key of another tree. Calls the addon for the id of a run. */
export function codecRootOfText(text: string): CodecRoot {
  const prefix = text.slice(0, text.indexOf("_") + 1);
  const id = text.slice(prefix.length);
  const toText = (): string => text;

  switch (prefix) {
    case TASK_RUN_ID_PREFIX:
      return makeTaskRunIdFromWire(text);
    case WORKFLOW_RUN_ID_PREFIX:
      return makeWorkflowRunIdFromWire(text);
    case SCHEDULE_ROOT_PREFIX:
      return Object.freeze({ kind: "CODEC_SCHEDULE_ROOT", id, toText });
    case HELD_CALL_ROOT_PREFIX:
      return Object.freeze({ kind: "CODEC_HELD_CALL_ROOT", id, toText });
    default:
      throw new PerennialDefect("ValueCodec", `core fact unknown: the codec root ${JSON.stringify(text)} names no run, no schedule and no held call`);
  }
}
