// The stop signals of the worker and of `upgrade`: the first SIGTERM or SIGINT stops (or cancels) once; a later signal
// is only written.

import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { describe, test } from "node:test";

import { cancelOnSignals, type SignalSource, type StopSignalName, stopOnSignals } from "../../../horsies/src/cli/signals.ts";

/** A signal source over an event emitter, so a test can send a signal. */
function fakeSource(): SignalSource & { send(signal: StopSignalName): void; listeners(): number } {
  const emitter = new EventEmitter();

  return {
    on: (signal, listener) => {
      emitter.on(signal, listener);
    },
    send: (signal) => {
      emitter.emit(signal);
    },
    listeners: () => emitter.listenerCount("SIGTERM") + emitter.listenerCount("SIGINT"),
  };
}

function watched(): { readonly source: ReturnType<typeof fakeSource>; readonly stops: number[]; readonly lines: string[] } {
  const source = fakeSource();
  const stops: number[] = [];
  const lines: string[] = [];

  stopOnSignals(source, "worker", () => stops.push(1), (line) => lines.push(line));

  return { source, stops, lines };
}

describe("the stop signals", () => {
  test("the first SIGTERM stops once", () => {
    const { source, stops, lines } = watched();

    source.send("SIGTERM");

    assert.equal(stops.length, 1);
    assert.deepEqual(lines, ["horsies worker: SIGTERM received; stopping after the drain"]);
  });

  test("the first SIGINT stops once", () => {
    const { source, stops } = watched();

    source.send("SIGINT");

    assert.equal(stops.length, 1);
  });

  test("a later signal is written and does not stop again", () => {
    const { source, stops, lines } = watched();

    source.send("SIGINT");
    source.send("SIGTERM");
    source.send("SIGINT");

    assert.equal(stops.length, 1);
    assert.deepEqual(lines.slice(1), [
      "horsies worker: SIGTERM received; the stop asked by SIGINT goes on",
      "horsies worker: SIGINT received; the stop asked by SIGINT goes on",
    ]);
  });

  test("the handlers stay installed: one per signal, for the life of the process", () => {
    const { source, stops, lines } = watched();

    assert.equal(source.listeners(), 2);
    source.send("SIGTERM");
    assert.equal(source.listeners(), 2);
    source.send("SIGTERM");
    assert.equal(stops.length, 1);
    assert.equal(lines.length, 2);
  });
});

describe("the cancel signals of upgrade", () => {
  function watchedCancel(): { readonly source: ReturnType<typeof fakeSource>; readonly cancels: number[]; readonly lines: string[] } {
    const source = fakeSource();
    const cancels: number[] = [];
    const lines: string[] = [];

    cancelOnSignals(source, "upgrade", () => cancels.push(1), (line) => lines.push(line));

    return { source, cancels, lines };
  }

  test("the first SIGTERM cancels once and says where the run ends", () => {
    const { source, cancels, lines } = watchedCancel();

    source.send("SIGTERM");

    assert.equal(cancels.length, 1);
    assert.deepEqual(lines, ["horsies upgrade: SIGTERM received; the run ends at its next safe point"]);
  });

  test("the first SIGINT cancels once", () => {
    const { source, cancels } = watchedCancel();

    source.send("SIGINT");

    assert.equal(cancels.length, 1);
  });

  test("a later signal is written and does not cancel again", () => {
    const { source, cancels, lines } = watchedCancel();

    source.send("SIGTERM");
    source.send("SIGINT");

    assert.equal(cancels.length, 1);
    assert.deepEqual(lines.slice(1), ["horsies upgrade: SIGINT received; the cancel asked by SIGTERM goes on"]);
    assert.equal(source.listeners(), 2);
  });
});
