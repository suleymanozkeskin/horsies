// The `giveUpAfter` that one call names for itself: the member `give_up_after` of the wire metadata of the call
// (whole microseconds), which the core reads beside `op` and `args` (`Meta::op_args_and_give_up`). A call that names
// none keeps the `giveUpAfter` of the app.

import { HorsiesDefect } from "../defect.ts";
import type { WireCall } from "../_catalog/wire_common.ts";
import type { Duration } from "./types.ts";
import { DurationNotWholeMicroseconds, wholeMicrosOrRefusal } from "./units.ts";

const UTF8_ENCODER = new TextEncoder();
const OPENING_BRACE = "{".charCodeAt(0);
const CLOSING_BRACE = "}".charCodeAt(0);

/** Why a `giveUpAfter` of a call is no bound: a part below one microsecond, or a length below zero. */
export type CallGiveUpRefusal =
  | { readonly kind: "NOT_WHOLE_MICROSECONDS"; readonly refusal: DurationNotWholeMicroseconds }
  | { readonly kind: "NEGATIVE"; readonly micros: number };

/** The bound of a call in whole microseconds (zero: one try), `undefined` when the call names none, or the refusal.
 * Pure. */
export function callGiveUpMicros(giveUpAfter: Duration | undefined): number | undefined | CallGiveUpRefusal {
  if (giveUpAfter === undefined) {
    return undefined;
  }

  const micros = wholeMicrosOrRefusal(giveUpAfter, "giveUpAfter");

  if (micros instanceof DurationNotWholeMicroseconds) {
    return { kind: "NOT_WHOLE_MICROSECONDS", refusal: micros };
  }

  return micros < 0 ? { kind: "NEGATIVE", micros } : micros;
}

/** `call` with the bound `micros` in its metadata. The metadata of a wire call is one JSON object with members
 * (`WireEncoder.finish` writes `op` and `args` with `JSON.stringify`), so the member goes before its closing brace; any
 * other metadata (an empty object included) is a defect of the encoder. Pure. */
export function withCallGiveUp(call: WireCall, micros: number): WireCall {
  const meta = call.meta;
  const last = meta.byteLength - 1;

  if (last < 1 || meta[last] !== CLOSING_BRACE || meta[last - 1] === OPENING_BRACE) {
    throw new HorsiesDefect("withCallGiveUp", "the metadata of a wire call is not one JSON object");
  }

  const member = UTF8_ENCODER.encode(`,"give_up_after":${String(micros)}}`);
  const joined = new Uint8Array(last + member.byteLength);

  joined.set(meta.subarray(0, last), 0);
  joined.set(member, last);

  return { meta: joined, values: call.values };
}
