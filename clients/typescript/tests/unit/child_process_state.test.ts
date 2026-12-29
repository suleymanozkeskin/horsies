// The marker of a child process: taken out of the arguments when the worker that it names started the process.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { childMarkerAtEnd, takeChildMarker } from "../../perennial/src/engine/child_process_state.ts";

describe("takeChildMarker", () => {
  test("a marker at the end that names the parent is taken out of the arguments", () => {
    const argv = ["bun", "app.ts", "--mine", "--perennial-child", "7", "4242"];

    assert.deepEqual(takeChildMarker(argv, 4242), { socketFd: 7, workerPid: 4242 });
    assert.deepEqual(argv, ["bun", "app.ts", "--mine"]);
  });

  test("a marker that names another parent stays in the arguments", () => {
    const argv = ["bun", "app.ts", "--perennial-child", "7", "4242"];

    assert.equal(takeChildMarker(argv, 1), undefined);
    assert.deepEqual(argv, ["bun", "app.ts", "--perennial-child", "7", "4242"]);
  });

  test("arguments with no complete marker at the end are not a child", () => {
    for (const argv of [["bun", "app.ts"], ["bun", "--perennial-child", "7"], ["bun", "--perennial-child", "x", "4242"], ["bun", "--perennial-child", "7", "0"], ["bun", "--perennial-child", "7", "4242", "extra"]]) {
      assert.equal(childMarkerAtEnd(argv), undefined, argv.join(" "));
    }
  });
});
