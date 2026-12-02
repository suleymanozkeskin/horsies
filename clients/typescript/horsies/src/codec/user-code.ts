// The user-code bracket of the codec: where a callback of the user runs inside the end path of a result.
//
// The end path of a result (encode, read-back, the copy of the text) is work of the library, and the loop watch of
// a child leaves its time out of the block measure. A callback of the user that runs inside it (a conversion, a
// check, a default function) is task code, and its time stays measured. `LoopMarks.endPath` opens a scope that holds
// the bracket of the child; each callback site of the codec runs through `measuredUserCode`. Outside such a scope (a
// send, an input decode, a test) the call runs as it is: nothing is excluded there.
//
// The scope lives for the synchronous extent of one `endPath` call, so the slot is never read after a turn of the
// loop.

/** The bracket of one end-path scope: run a user callback so that its time is charged. */
export interface UserCodeScope {
  measured<T>(call: () => T): T;
}

/** The scope in force: no end path, or the scope of the end path that runs now. */
type ScopeSlot = { readonly kind: "none" } | { readonly kind: "endPath"; readonly scope: UserCodeScope };

const NO_SCOPE: ScopeSlot = Object.freeze({ kind: "none" });

let slot: ScopeSlot = NO_SCOPE;

/** Run `work` with `scope` in force; the scope in force before comes back when `work` ends, also when it throws. */
export function withUserCodeScope<T>(scope: UserCodeScope, work: () => T): T {
  const before = slot;

  slot = { kind: "endPath", scope };

  try {
    return work();
  } finally {
    slot = before;
  }
}

/** Run the user callback `call`; inside an end path its time is charged to the task. */
export function measuredUserCode<T>(call: () => T): T {
  switch (slot.kind) {
    case "none":
      return call();
    case "endPath":
      return slot.scope.measured(call);
    default: {
      const unexpected: never = slot;

      throw new TypeError(`measuredUserCode: a scope outside its type: ${String(unexpected)}`);
    }
  }
}
