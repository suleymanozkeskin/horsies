// A child process of `native_child.test.ts`: it runs one case of the child host entry and writes its outcome as one
// line on stdout. A process serves as a child once, so each case runs in its own process.

import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { Definitions, defineTask, Perennial, implement, Retention } from "../../perennial/src/index.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";
import { getAddon, unwrapSync } from "../../perennial/src/engine/bridge.ts";
import type { NativeCoreClient } from "../../perennial/src/engine/bridge.ts";
import { serveChildProcess } from "../../perennial/src/engine/child_host.ts";

requireDevAddon();

/** A descriptor number that no test process holds open. */
const CLOSED_DESCRIPTOR = 987;

/** A pid that is never the parent of a test process. */
const NOT_THE_PARENT = 1;

/** A database that no case reaches: no call of a case connects. */
const UNUSED_DATABASE_URL = "postgresql://perennial@127.0.0.1:1/none";

/** How long the `backstop` case blocks its JavaScript thread: past the backstop of the host thread. */
const BLOCK_PAST_BACKSTOP_MS = 6_000;

/** The client of the app of a case: its worker serves nothing, because each case ends before the init frame. */
function clientOfTheCase(definitions: ReturnType<typeof Definitions>): NativeCoreClient {
  const created = Perennial.create(definitions, { database: { url: UNUSED_DATABASE_URL } });

  if (created.kind !== "OK") {
    throw new Error(`create gave ${JSON.stringify(created.error.problems)}`);
  }

  // `Perennial.create` defines `_client`, not enumerable, on every app that it returns.
  const client: NativeCoreClient = Reflect.get(created.value, "_client");

  return client;
}

async function served(socketFd: number, workerPid: number, flushBoundMs?: number): Promise<string> {
  try {
    const definitions = Definitions({});

    const code = await serveChildProcess({
      socketFd,
      workerPid,
      client: clientOfTheCase(definitions),
      definitions,
      valueCodec: undefined,
      noticeHandlers: undefined,
      childProcessStart: undefined,
      logs: undefined,
      flushBoundMs,
    });

    return `exit ${String(code)}`;
  } catch (cause) {
    return `threw ${cause instanceof Error ? `${cause.name}: ${cause.message}` : String(cause)}`;
  }
}

function block(milliseconds: number): void {
  const until = Date.now() + milliseconds;

  while (Date.now() < until) {
    // The host thread's backstop ends the process while this loop holds the thread.
  }
}

const PANIC_TEXT = "planned forwarder panic of a task child rule case";

type ProbeAddon = {
  setPanicRule(rule: string): unknown;
  logClientWarning(logger: string, message: string): unknown;
  probeReadTaskChildCore(): { kind: "value"; value: "running" | "stopped" };
  probePanicLogForwarder(text: string): unknown;
};

/** A background panic after the first read of the core by the child host: the core stops, and the next core call ends the child with 80. */
async function panicAfterRead(): Promise<string> {
  const addon = getAddon() as unknown as ProbeAddon;

  addon.setPanicRule("ABORT_PROCESS");
  addon.logClientWarning("perennial.app", "a task child rule case starts the log forwarder");

  const first = addon.probeReadTaskChildCore().value;

  if (first !== "running") {
    return `the first read gave ${first}`;
  }

  addon.probePanicLogForwarder(PANIC_TEXT);

  for (let waited = 0; waited < 5_000; waited += 10) {
    if (addon.probeReadTaskChildCore().value === "stopped") {
      break;
    }

    await new Promise((resolve) => setTimeout(resolve, 10));
  }

  const Work = defineTask({
    name: "child_rule_work",
    input: h.int(),
    output: h.int(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(10),
    retention: Retention.days(1),
  });

  const created = Perennial.create(Definitions({ tasks: [implement(Work, async (_attempt, input) => ok(input))] }), {
    database: { url: UNUSED_DATABASE_URL },
  });

  if (created.kind !== "OK") {
    return `create gave ${created.kind}`;
  }

  const sent = await created.value.send(Work, 1);

  return `the core call returned ${sent.kind}`;
}

async function runCase(name: string | undefined): Promise<string> {
  switch (name) {
    case "socket-not-open":
      return served(CLOSED_DESCRIPTOR, process.ppid);
    case "parent-gone":
      return served(3, NOT_THE_PARENT);
    case "backstop": {
      const line = await served(CLOSED_DESCRIPTOR, process.ppid, 0);

      process.stdout.write(`${line}\n`);
      block(BLOCK_PAST_BACKSTOP_MS);

      return "the backstop did not end the process";
    }

    case "second-serve": {
      const first = await served(CLOSED_DESCRIPTOR, process.ppid);
      const second = await served(CLOSED_DESCRIPTOR, process.ppid);

      return `${first} | ${second}`;
    }

    case "marks-before-serve": {
      try {
        const envelope = getAddon().loopTurned();

        return `envelope ${JSON.stringify(envelope)}`;
      } catch (cause) {
        return `threw ${String(cause)}`;
      }
    }

    case "unwrap-marks": {
      try {
        unwrapSync("loopTurned", () => getAddon().loopTurned());

        return "no throw";
      } catch (cause) {
        return `threw ${cause instanceof Error ? cause.name : String(cause)}`;
      }
    }

    case "task-child-panic-after-read":
      return panicAfterRead();

    case undefined:
    default:
      return `unknown case ${String(name)}`;
  }
}

const outcome = await runCase(process.argv[2]);

process.stdout.write(`${outcome}\n`);

// The JavaScript exit comes before the backstop of a served child.
process.exit(0);
