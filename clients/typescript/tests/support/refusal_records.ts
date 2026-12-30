// Refusal records for tests, in the form that the core writes (`core/operations/src/operations/wire/refusal_record.rs`). Each one goes
// through the decoder of the client, so a test holds no record that the client cannot get.

import { decodeRefusalRecord } from "../../perennial/src/_catalog/wire_common.ts";
import type { RefusalRecord, WireJsonObject } from "../../perennial/src/_catalog/wire_common.ts";

/** What a test says about a refusal of the core. */
export interface RefusalOfCore {
  readonly code: string;
  /** Absent: the class of a refusal with a code of its own, which is the name of its kind (`KeyConflict`). */
  readonly refusalClass?: string;
  readonly target?: WireJsonObject;
  /** The argument of an `InvalidCall`. */
  readonly field?: string;
  /** The members of the class. */
  readonly payload?: WireJsonObject;
}

/** The variant name of the kind that `code` names: `KEY_CONFLICT` is `KeyConflict`. */
function kindName(code: string): string {
  return code
    .split("_")
    .map((word) => word.slice(0, 1) + word.slice(1).toLowerCase())
    .join("");
}

/** The record of `refusal`, as the client reads it from the bytes of the core. */
export function refusalRecordOf(refusal: RefusalOfCore): RefusalRecord {
  const { code, refusalClass = kindName(code), target = null, field, payload = {} } = refusal;

  const written = {
    class: refusalClass,
    code,
    retry: "NEVER",
    subject: { call: "SEND", target },
    detail: `detail for ${code}`,
    ...(field === undefined ? {} : { field }),
    ...payload,
  };

  return decodeRefusalRecord(new TextEncoder().encode(JSON.stringify(written)));
}
