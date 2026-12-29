// The preload files that a Bun seat worker takes from its process: the command-line flags and `BUN_OPTIONS`, with
// the quoting of a command line.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { bunPreloads, splitOptionWords } from "../../perennial/src/engine/seat_preloads.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";

describe("the words of an option text", () => {
  test("are split at blanks, with quotes and backslashes kept as a command line keeps them", () => {
    assert.deepEqual(splitOptionWords("--preload a.ts  --preload=b.ts"), ["--preload", "a.ts", "--preload=b.ts"]);
    assert.deepEqual(splitOptionWords('--preload "/with space/a.ts"'), ["--preload", "/with space/a.ts"]);
    assert.deepEqual(splitOptionWords("--preload '/with space/a b.ts'"), ["--preload", "/with space/a b.ts"]);
    assert.deepEqual(splitOptionWords("--preload /with\\ space/a.ts"), ["--preload", "/with space/a.ts"]);
    assert.deepEqual(splitOptionWords('"say \\"hi\\""'), ['say "hi"']);
    assert.deepEqual(splitOptionWords('""'), [""]);
    assert.deepEqual(splitOptionWords("   "), []);
  });

  test("refuse a quote that is not closed", () => {
    assert.throws(() => splitOptionWords('--preload "/a.ts'), PerennialDefect);
  });
});

describe("the preload files of a Bun process", () => {
  test("are none without a flag and without options", () => {
    assert.deepEqual(bunPreloads([], undefined), []);
    assert.deepEqual(bunPreloads(["--inspect"], "--smol"), []);
  });

  test("come from the command-line flags first, then from BUN_OPTIONS, each file once", () => {
    assert.deepEqual(
      bunPreloads(["--preload", "/flag.ts", "--preload=/both.ts"], '--preload "/with space/options.ts" --preload=/both.ts'),
      ["/flag.ts", "/both.ts", "/with space/options.ts"],
    );
  });

  test("skip a flag that has no file", () => {
    assert.deepEqual(bunPreloads(["--preload"], "--preload= --preload"), []);
    assert.deepEqual(bunPreloads(["-r"], "--import"), []);
    assert.deepEqual(bunPreloads(["--require=", "-r="], "--import= --require"), []);
  });

  test("are also the files of -r, --require and --import, with a blank or with =", () => {
    assert.deepEqual(bunPreloads(["-r", "a.ts"], undefined), ["a.ts"]);
    assert.deepEqual(bunPreloads(["--require", "a.ts"], undefined), ["a.ts"]);
    assert.deepEqual(bunPreloads(["--import", "a.ts"], undefined), ["a.ts"]);
    assert.deepEqual(bunPreloads(["--import=a.ts"], undefined), ["a.ts"]);
    assert.deepEqual(bunPreloads(["--require=a.ts"], undefined), ["a.ts"]);
    assert.deepEqual(bunPreloads(["-r=a.ts"], undefined), ["a.ts"]);
    assert.deepEqual(bunPreloads(["-ra.ts"], undefined), ["a.ts"]);
  });

  test("are also the files of those words in BUN_OPTIONS", () => {
    assert.deepEqual(bunPreloads([], "-r a.ts"), ["a.ts"]);
    assert.deepEqual(bunPreloads([], "--require a.ts"), ["a.ts"]);
    assert.deepEqual(bunPreloads([], "--import=a.ts"), ["a.ts"]);
    assert.deepEqual(bunPreloads([], '--import "/with space/a.ts" -r=b.ts'), ["/with space/a.ts", "b.ts"]);
  });

  test("keep the order of the words across the four flags, each file once", () => {
    assert.deepEqual(bunPreloads(["-r", "a.ts", "--preload", "b.ts", "--import=a.ts", "--require", "c.ts"], undefined), [
      "a.ts",
      "b.ts",
      "c.ts",
    ]);
  });

  test("leave the words of other flags alone", () => {
    assert.deepEqual(bunPreloads(["--smol", "--run", "x", "--inspect=9229", "--rebuild"], "--reload"), []);
  });
});
