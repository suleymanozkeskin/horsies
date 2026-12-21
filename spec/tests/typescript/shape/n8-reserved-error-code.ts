// N8: a declared error whose code is a kind of horsies is refused at its definition. A step outcome holds the
// declared errors beside `COMPLETED` and `NOT_COMPLETED`, and `Err.error` holds the reasons of a call failure beside
// the declared errors, so a switch on `kind` would merge the two.
//
// Expected errors (each line carries its `expect:` marker):
// - TS2345 "Argument of type '"COMPLETED"' is not assignable to parameter of type 'never'": an outcome kind.
// - TS2345 for `"OK"` and `"ERR"`: the kinds of `Ok` and `Err`.
// - TS2345 for `"INVALID_CALL"`: a reason kind.
// - TS2345 for `"SYSTEM_FAILURE"`: a run-end reason kind, with data.

import { defineError, h } from "horsies";

export const LooksCompleted = defineError("COMPLETED"); // expect: TS2345
export const LooksOk = defineError("OK"); // expect: TS2345
export const LooksErr = defineError("ERR"); // expect: TS2345
export const LooksInvalid = defineError("INVALID_CALL"); // expect: TS2345
export const LooksFailed = defineError("SYSTEM_FAILURE", h.object({ code: h.string() })); // expect: TS2345
