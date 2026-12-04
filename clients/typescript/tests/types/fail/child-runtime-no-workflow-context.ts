// expect: TS2339 at 12
// The runtime of a task that does not take the workflow context has no `graphContext`.

import { defineTask, h, type Horsies } from "../../../horsies/src/index.ts";

declare const app: Horsies;

const plain = defineTask({ name: "plain", input: {}, output: h.null() });

export const implementation = app.implement(plain, (_input, runtime) => {
  // The member is in the runtime type of a task with `graphContext: true` only.
  void runtime.graphContext;

  return runtime.ok(null);
});
