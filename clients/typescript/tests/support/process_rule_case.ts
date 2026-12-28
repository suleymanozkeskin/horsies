// A child process of `native_process_rules.test.ts`: it runs one case that sets a process-wide rule (the panic rule, the
// defect rule), and writes its outcome as one line on stdout. Each such case runs in its own process.

import { envelopeValue } from "../../perennial/src/native/call/envelope.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { Definitions, defineTask, Perennial, implement, Retention } from "../../perennial/src/index.ts";
import { getAddon } from "../../perennial/src/engine/bridge.ts";
import { ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";
import { Duration } from "../../perennial/src/engine/units.ts";

requireDevAddon();

type RuleAddon = {
  setPanicRule(rule: string): { kind: string; thrown?: { code?: string; current?: string } };
  environmentCount(): number;
  logClientWarning(logger: string, message: string): unknown;
  probeReadTaskChildCore(): { kind: "value"; value: "running" | "stopped" };
  probePanicLogForwarder(text: string): unknown;
};

const addon = getAddon() as unknown as RuleAddon;

const PANIC_TEXT = "planned forwarder panic of a process rule case";

/** The longest wait for an abort that the case causes. */
const WAIT_FOR_ABORT_MS = 5_000;

function setRule(rule: "STOP_CORE" | "ABORT_PROCESS"): string {
  const answer = addon.setPanicRule(rule);

  return answer.kind === "value" ? "set" : `${answer.kind} ${answer.thrown?.code ?? ""} ${answer.thrown?.current ?? ""}`.trim();
}

/** A defect of the package, as a core answer that the package raises under the rule in force. */
function defect(): string {
  try {
    envelopeValue({ kind: "thrown", thrown: { code: "CLIENT_DEFECT", subject: "taskId", rule: "a UUID" } });

    return "no throw";
  } catch (cause) {
    return cause instanceof Error ? cause.name : String(cause);
  }
}

function startTaskChild(): void {
  setRule("ABORT_PROCESS");
  addon.logClientWarning("perennial.app", "a process rule case starts the log forwarder");
}

/** A database that no case reaches. */
const UNUSED_DATABASE_URL = "postgresql://perennial@127.0.0.1:1/none";

/** A handle that never connected closes at once, with no connection to its database. */
async function neverConnectedClose(): Promise<string> {
  const Work = defineTask({
    name: "never_connected_work",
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

  const closed = await created.value.close();

  return `closed ${JSON.stringify(closed)}`;
}

async function runCase(name: string | undefined): Promise<string> {
  switch (name) {
    case "panic-rule-fixed":
      return [setRule("STOP_CORE"), setRule("STOP_CORE"), setRule("ABORT_PROCESS")].join(" | ");
    case "defect-under-stop-core":
      return defect();
    case "defect-under-abort-process":
      setRule("ABORT_PROCESS");

      return defect();
    case "task-child-panic-before-read":
      startTaskChild();
      addon.probePanicLogForwarder(PANIC_TEXT);
      await new Promise((resolve) => setTimeout(resolve, WAIT_FOR_ABORT_MS));

      return "no abort";
    case "task-child-defect-after-read":
      startTaskChild();

      return `${addon.probeReadTaskChildCore().value} ${defect()}`;
    case "never-connected-close":
      return neverConnectedClose();
    case "environment-count":
      return JSON.stringify(addon.environmentCount());
    case undefined:
    default:
      return `unknown case ${String(name)}`;
  }
}

const outcome = await runCase(process.argv[2]);

process.stdout.write(`${outcome}\n`);

process.exit(0);
