// The return of a task body fixes the end of its attempt: the package asks the core what came first, the return or a stop,
// before it encodes what the body returned. After a stop nothing is encoded. A stand-in takes the place of the bridge.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { runTaskBodyAttempt, taskImplementationsOf } from "../../perennial/src/engine/app.ts";
import type { NativeCoreAttempt, NativeEndPathAnswer, NativeTaskAnswer } from "../../perennial/src/engine/bridge.ts";
import { type Attempt, Definitions, defineTask, Duration, h, implement, ok, Retention, type TaskResult } from "../../perennial/src/index.ts";

const WORK = defineTask({
  name: "returns_a_value",
  input: h.none(),
  output: h.object({ number: h.int() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

type Output = { readonly number: number };

/** One run of a body, with what happened in it in order. */
interface Played {
  readonly answer: NativeTaskAnswer;
  readonly events: readonly string[];
}

/** Runs `body` with a bridge that answers `first` to its return and, when `isStopped`, holds a stop request. `events` takes
 * the question to the core; the body may add to it. */
async function played(
  first: () => ReturnType<NativeCoreAttempt["enterEndPath"]>,
  body: (attempt: Attempt, events: string[]) => Promise<TaskResult<Output>>,
  isStopped: boolean = false,
): Promise<Played> {
  const events: string[] = [];

  const attempt: NativeCoreAttempt = {
    metadata: () => ({ kind: "value", value: { taskRunId: "0192a3b4-c5d6-7e8f-9a0b-1c2d3e4f5a6b", taskName: WORK.name, attempt: 1, operationKey: "k", fencingToken: 1n, workerId: 1 } }),
    stopRequest: () => ({ kind: "value", value: isStopped ? { cause: "OPERATOR", requestedAtUs: 1_700_000_000_000_000n } : null }),
    enterEndPath: () => {
      events.push("asked the core");

      return first();
    },
    waitStopRequest: () => Promise.reject(new Error("a body of this test does not read its stop signal")),
    endStopWait: () => ({ kind: "value", value: undefined }),
    endPathStep: () => {
      events.push("counted a piece");

      return { kind: "value", value: undefined };
    },
    runWire: () => Promise.reject(new Error("a body of this test makes no call to the core")),
  };

  const definitions = Definitions({ tasks: [implement(WORK, (given) => body(given, events))] });
  const impl = taskImplementationsOf(definitions).get(WORK.name);

  assert.ok(impl !== undefined);

  const answer = await runTaskBodyAttempt({
    impl,
    definitions,
    valueCodec: undefined,
    nativeAttempt: attempt,
    input: new TextEncoder().encode("null"),
    callBody: (call) => call(),
  });

  return { answer, events };
}

const gives = (answer: NativeEndPathAnswer) => () => ({ kind: "value", value: answer }) as const;

/** A value that tells `events` when the package reads it for the encode. */
function watchedValue(events: string[]): Output {
  return {
    get number() {
      events.push("read the value");

      return 7;
    },
  };
}

describe("the return of a task body", () => {
  test("is told to the core before the value is encoded", async () => {
    const { answer, events } = await played(gives("ENTERED"), async (_attempt, seen) => ok(watchedValue(seen)));

    assert.deepEqual(events.slice(0, 2), ["asked the core", "read the value"]);
    assert.equal(answer.kind, "OK");
    assert.equal(new TextDecoder().decode(answer.output ?? undefined), '{"number":7}');
  });

  test("encodes nothing when a stop came before it", async () => {
    const { answer, events } = await played(gives("ALREADY_STOPPED"), async (_attempt, seen) => ok(watchedValue(seen)));

    assert.deepEqual(events, ["asked the core"]);
    assert.deepEqual(answer, { kind: "STOP_REQUESTED" });
  });

  test("is not told to the core when the body answers a stop request", async () => {
    const { answer, events } = await played(
      gives("ENTERED"),
      async (attempt) => {
        const request = attempt.stopRequest();

        assert.ok(request.kind === "STOP_REQUESTED");

        return request;
      },
      true,
    );

    assert.deepEqual(events, []);
    assert.deepEqual(answer, { kind: "STOP_REQUESTED" });
  });

  test("is no return when the body throws, and the stack with the causes is in the log", async (t) => {
    const written = t.mock.method(process.stderr, "write", () => true);
    const failure = new Error("planned", { cause: new RangeError("the cause of it") });
    const { answer, events } = await played(gives("ENTERED"), () => Promise.reject(failure));
    const lines = written.mock.calls.map((call) => String(call.arguments[0]));

    written.mock.restore();
    assert.deepEqual(events, []);
    assert.deepEqual(answer, { kind: "UNHANDLED", message: "Error: planned" });
    assert.equal(lines.length, 1, lines.join(""));
    assert.match(lines[0] ?? "", /^perennial: the body of the task "returns_a_value" \(task run tr_[\w-]+, attempt 1\) threw /u);
    assert.match(lines[0] ?? "", /Error: planned/u);
    assert.match(lines[0] ?? "", /return_of_a_task_body\.test\.ts/u);
    assert.match(lines[0] ?? "", /RangeError: the cause of it/u);
  });

  // Before, this end was UNHANDLED_EXCEPTION: the body had returned, and the throw was of the package.
  test("ends the attempt as a defect of the client when a question to the core fails after the return", async () => {
    const failed = () => ({ kind: "thrown", thrown: { code: "CLIENT_DEFECT", subject: "CoreAttempt.enterEndPath", rule: "planned" } }) as const;
    const { answer } = await played(failed, async () => ok({ number: 7 }));

    assert.equal(answer.kind, "CLIENT_DEFECT");
    assert.match(answer.message ?? "", /the wrapper after the body returned threw/u);
    assert.match(answer.message ?? "", /CoreAttempt\.enterEndPath: planned/u);
  });

  // Before, this end was UNHANDLED_EXCEPTION, as if the body had thrown: the body had returned.
  test("ends the attempt with RESULT_ENCODE_RAISED when the encode of the returned value throws", async () => {
    const written = { number: 0 };

    const throwing: Output = {
      get number(): number {
        written.number += 1;

        throw new Error("a getter of the app");
      },
    };

    const { answer } = await played(gives("ENTERED"), async () => ok(throwing));

    assert.equal(answer.kind, "ENCODE_RAISED");
    assert.match(answer.message ?? "", /the encode of the returned value threw Error: a getter of the app/u);
    assert.ok(written.number > 0, "the encode read the value");
  });
});
