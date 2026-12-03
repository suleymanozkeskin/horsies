// The `upgrade` command with fakes: its flags and usage errors, the exit code and the stream of each outcome of the
// core's report, the refusal of the core of this process, and the run on a handle of its own with the cancel of the
// stop signals.

import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { describe, test } from "node:test";

import type { SchemaMode } from "../../../horsies/src/_catalog/manifest.ts";
import { cancelOnSignals, type SignalSource, type StopSignalName } from "../../../horsies/src/cli/signals.ts";
import {
  CORE_CALL_REFUSED,
  parseUpgradeFlags,
  runUpgradeCommand,
  type UpgradeCommandDeps,
  type UpgradeCommandEnd,
  upgradeEnd,
  type UpgradeNative,
  upgradeOnOwnHandle,
  UPGRADE_SCHEMA_MODE,
  withdrawOnOwnHandle,
  type WithdrawNative,
} from "../../../horsies/src/cli/upgrade-command.ts";
import type { CommandOutput } from "../../../horsies/src/cli/usage.ts";
import type { WorkerLogLevel } from "../../../horsies/src/_catalog/worker_manifest.ts";
import type { AppConfigCheck } from "../../../horsies/src/native/sends/addon.ts";
import type { UpgradeEnded } from "../../../horsies/src/native/upgrade/addon.ts";
import { ClientDefect, CoreStopped, ForkedAfterCoreStart, RuntimeStartFailed, TooManyPendingCalls } from "../../../horsies/src/thrown-errors.ts";
import { ok } from "../../../horsies/src/wire/result.ts";
import { fakeSendRules } from "../app/support.ts";
import { contextOf, testApp } from "../worker/support.ts";

function recordingOutput(): CommandOutput & { readonly out: string[]; readonly errors: string[] } {
  const out: string[] = [];
  const errors: string[] = [];

  return { out, errors, writeOut: (line) => out.push(line), writeError: (line) => errors.push(line) };
}

/** Deps whose run gives `end`; the levels set and the runs are recorded. */
function fakeDeps(end: () => Promise<UpgradeCommandEnd>): UpgradeCommandDeps & {
  readonly output: ReturnType<typeof recordingOutput>;
  readonly levels: WorkerLogLevel[];
  readonly runs: number[];
  readonly withdraws: number[];
} {
  const levels: WorkerLogLevel[] = [];
  const runs: number[] = [];
  const withdraws: number[] = [];

  return {
    output: recordingOutput(),
    levels,
    runs,
    withdraws,
    setLogLevel: (level) => levels.push(level),
    upgrade: async () => {
      runs.push(1);

      return end();
    },
    withdraw: async () => {
      withdraws.push(1);

      return end();
    },
  };
}

/** The core's report text of `outcome`: `horsies upgrade: <NAME>: <text>`. */
function reportText(outcome: string): string {
  return `horsies upgrade: ${outcome}: the text of the core`;
}

/** The outcome names of a done report: the database is at this build's line. */
const DONE_OUTCOMES = ["SETTLED", "FIRST_LINE_SETTLED", "ALREADY_SETTLED"] as const;

/** The outcome names of a refused report, the connect failure of the handle included. */
const REFUSED_OUTCOMES = [
  "RELEASE_LINE_NEWER",
  "ADVANCE_IN_PROGRESS",
  "ADVANCE_CONFLICT",
  "SESSION_POOL_TOO_SMALL",
  "POOL_SETTINGS_REFUSED",
  "WORKERS_WITHOUT_RELEASE_LINE",
  "OLDER_LINE_WORKERS_LIVE",
  "LINE_TABLE_LOCK_WAIT_EXHAUSTED",
  "LOCK_WAIT_EXHAUSTED",
  "INSTALL_FAILED",
  "LINE_CHANGED",
  "CUSTOM_CODES_NAMED_AS_BUILT_IN",
  "INTERRUPTED",
  "DATABASE_UNAVAILABLE",
  "ROW_DECODE",
  "CONNECT_FAILED",
] as const;

/** The outcome names of a refused withdraw (`WithdrawError`), the connect failure of the handle included. */
const WITHDRAW_REFUSED_OUTCOMES = [
  "NOT_REQUESTED",
  "ADVANCE_IN_PROGRESS",
  "MIGRATION_STARTED",
  "LINE_CHANGED",
  "POOL_SETTINGS_REFUSED",
  "DATABASE_UNAVAILABLE",
  "ROW_DECODE",
  "CONNECT_FAILED",
] as const;

describe("the flags of upgrade", () => {
  test("no flag: advance at INFO; --log-level in any case and in both forms", () => {
    assert.deepEqual(parseUpgradeFlags([]), ok({ action: "advance", logLevel: "INFO" }));
    assert.deepEqual(parseUpgradeFlags(["--log-level", "debug"]), ok({ action: "advance", logLevel: "DEBUG" }));
    assert.deepEqual(parseUpgradeFlags(["--log-level=Warning"]), ok({ action: "advance", logLevel: "WARNING" }));
  });

  test("--withdraw is the withdraw action, with or without a level, in any order", () => {
    assert.deepEqual(parseUpgradeFlags(["--withdraw"]), ok({ action: "withdraw", logLevel: "INFO" }));
    assert.deepEqual(parseUpgradeFlags(["--withdraw", "--log-level", "error"]), ok({ action: "withdraw", logLevel: "ERROR" }));
    assert.deepEqual(parseUpgradeFlags(["--log-level=error", "--withdraw"]), ok({ action: "withdraw", logLevel: "ERROR" }));
  });

  for (const args of [["--line", "3"], ["app.ts"], ["--log-level", "loud"], ["--log-level"], ["--withdraw=yes"], ["--withdraw", "app.ts"]]) {
    test(`${JSON.stringify(args)} is a usage error: exit 2, the usage line, and no run`, async () => {
      const deps = fakeDeps(async () => ({ kind: "done", outcome: "SETTLED", text: reportText("SETTLED") }));

      assert.equal(await runUpgradeCommand(args, deps), 2);
      assert.equal(deps.output.errors[0], "usage: <entry> upgrade [--withdraw] [--log-level LEVEL]");
      assert.match(deps.output.errors[1] ?? "", /^horsies upgrade: error: /u);
      assert.deepEqual(deps.output.out, []);
      assert.deepEqual(deps.runs, []);
      assert.deepEqual(deps.withdraws, []);
      assert.deepEqual(deps.levels, []);
    });
  }
});

describe("the exit of upgrade", () => {
  for (const outcome of DONE_OUTCOMES) {
    test(`${outcome}: the core's report on stdout, exit 0`, async () => {
      const deps = fakeDeps(async () => ({ kind: "done", outcome, text: reportText(outcome) }));

      assert.equal(await runUpgradeCommand(["--log-level", "error"], deps), 0);
      assert.deepEqual(deps.output.out, [reportText(outcome)]);
      assert.deepEqual(deps.output.errors, []);
      assert.deepEqual(deps.levels, ["ERROR"]);
    });
  }

  for (const outcome of REFUSED_OUTCOMES) {
    test(`${outcome}: the core's report on stderr, exit 1`, async () => {
      const deps = fakeDeps(async () => ({ kind: "refused", outcome, text: reportText(outcome) }));

      assert.equal(await runUpgradeCommand([], deps), 1);
      assert.deepEqual(deps.output.errors, [reportText(outcome)]);
      assert.deepEqual(deps.output.out, []);
      assert.deepEqual(deps.levels, ["INFO"]);
    });
  }

  test("--withdraw WITHDRAWN: the withdraw runs, not the advance; the report on stdout, exit 0", async () => {
    const text = "horsies upgrade --withdraw: WITHDRAWN: the text of the core";
    const deps = fakeDeps(async () => ({ kind: "done", outcome: "WITHDRAWN", text }));

    assert.equal(await runUpgradeCommand(["--withdraw", "--log-level", "error"], deps), 0);
    assert.deepEqual(deps.output.out, [text]);
    assert.deepEqual(deps.output.errors, []);
    assert.deepEqual(deps.levels, ["ERROR"]);
    assert.deepEqual(deps.withdraws, [1]);
    assert.deepEqual(deps.runs, []);
  });

  for (const outcome of WITHDRAW_REFUSED_OUTCOMES) {
    test(`--withdraw ${outcome}: the core's report on stderr, exit 1`, async () => {
      const text = `horsies upgrade --withdraw: ${outcome}: the text of the core`;
      const deps = fakeDeps(async () => ({ kind: "refused", outcome, text }));

      assert.equal(await runUpgradeCommand(["--withdraw"], deps), 1);
      assert.deepEqual(deps.output.errors, [text]);
      assert.deepEqual(deps.output.out, []);
      assert.deepEqual(deps.withdraws, [1]);
      assert.deepEqual(deps.runs, []);
    });
  }

  test("--withdraw on a core of this process that refused the call: CORE_CALL_REFUSED on stderr, exit 1", async () => {
    const refused = new CoreStopped({ subject: "thread horsies-log-forwarder", cause: "planned panic", stateAfter: "outcomeUnknown" });
    const deps = fakeDeps(async () => ({ kind: "coreRefused", error: refused }));

    assert.equal(await runUpgradeCommand(["--withdraw"], deps), 1);
    assert.deepEqual(deps.output.errors, [`horsies upgrade: ${CORE_CALL_REFUSED}: CoreStopped: ${refused.message}`]);
    assert.deepEqual(deps.output.out, []);
  });

  test("a core of this process that refused the run: CORE_CALL_REFUSED with the error on stderr, exit 1", async () => {
    const refused = new CoreStopped({ subject: "thread horsies-log-forwarder", cause: "planned panic", stateAfter: "outcomeUnknown" });
    const deps = fakeDeps(async () => ({ kind: "coreRefused", error: refused }));

    assert.equal(await runUpgradeCommand([], deps), 1);
    assert.deepEqual(deps.output.errors, [`horsies upgrade: ${CORE_CALL_REFUSED}: CoreStopped: ${refused.message}`]);
    assert.deepEqual(deps.output.out, []);
  });

  test("a CoreError of the run is the core refusal; a defect passes on", async () => {
    const forked = new ForkedAfterCoreStart({ corePid: 10, thisPid: 11 });

    assert.deepEqual(
      await upgradeEnd(async () => {
        throw forked;
      }),
      { kind: "coreRefused", error: forked },
    );

    const defect = new ClientDefect({ subject: "upgrade", rule: "a planned defect" });

    await assert.rejects(
      upgradeEnd(async () => {
        throw defect;
      }),
      defect,
    );
  });
});

/** A signal source over an event emitter, so a test can send a signal. */
function fakeSource(): SignalSource & { send(signal: StopSignalName): void } {
  const emitter = new EventEmitter();

  return {
    on: (signal, listener) => {
      emitter.on(signal, listener);
    },
    send: (signal) => {
      emitter.emit(signal);
    },
  };
}

/** A run that waits until its cancel, then ends as the core ends a cancelled run in the drain. */
const INTERRUPTED: UpgradeEnded = { kind: "refused", outcome: "INTERRUPTED", text: reportText("INTERRUPTED") };

/**
 * A fake addon over the handle `own-handle`. Each `newCancel` gives a cancel of its own: `run-cancel-1`, then
 * `run-cancel-2`. The run waits until the cancel of the cancel that it was given, unless `run` answers first; the
 * cancel of any other cancel leaves it waiting.
 */
function fakeUpgradeNative(answers: {
  readonly config: AppConfigCheck["kind"];
  readonly run?: () => Promise<UpgradeEnded>;
  readonly close?: () => Promise<undefined>;
}): UpgradeNative<string, string> & { readonly calls: string[] } {
  const calls: string[] = [];
  const cancels = new Map<string, PromiseWithResolvers<UpgradeEnded>>();

  return {
    calls,
    checkAppConfig: (_json: string, schemaMode: SchemaMode): AppConfigCheck => {
      calls.push(`checkAppConfig ${schemaMode}`);

      return answers.config === "accepted"
        ? {
            kind: "accepted",
            rules: fakeSendRules(),
            manifestJson: "observe-manifest",
            installCoverage: { historyHorizonDays: 7, heartbeatHorizonHours: 24, declaredPeriodDays: [] },
          }
        : { kind: "refused", refusals: [] };
    },
    buildHandle: (manifestJson) => {
      calls.push(`buildHandle ${manifestJson}`);

      return "own-handle";
    },
    newCancel: () => {
      calls.push("newCancel");

      const cancel = `run-cancel-${cancels.size + 1}`;

      cancels.set(cancel, Promise.withResolvers<UpgradeEnded>());

      return cancel;
    },
    cancel: (cancel) => {
      calls.push(`cancel ${cancel}`);
      cancels.get(cancel)?.resolve(INTERRUPTED);
    },
    run: async (handle, cancel) => {
      calls.push(`run ${handle} ${cancel}`);

      if (answers.run !== undefined) {
        return answers.run();
      }

      const own = cancels.get(cancel);

      assert.ok(own !== undefined, `the run got the cancel ${cancel}, which newCancel did not give`);

      return own.promise;
    },
    close: async (handle) => {
      calls.push(`close ${handle}`);

      return answers.close === undefined ? undefined : answers.close();
    },
    warn: (message) => {
      calls.push(`warn ${message}`);
    },
  };
}

describe("the run of upgrade on its own handle", () => {
  test("OBSERVE_ONLY whatever the app's mode; the cancel and the signals before the run; the close after it", async () => {
    for (const schemaMode of ["MIGRATE_AND_VALIDATE", "OBSERVE_ONLY", "ASSUME_INITIALIZED"] as const) {
      const done: UpgradeEnded = { kind: "done", outcome: "ALREADY_SETTLED", text: reportText("ALREADY_SETTLED") };
      const native = fakeUpgradeNative({ config: "accepted", run: async () => done });
      const installed: string[] = [];

      assert.deepEqual(
        await upgradeOnOwnHandle(contextOf(testApp({ schemaMode })).config, native, () => {
          installed.push(native.calls.at(-1) ?? "none");
        }),
        done,
      );
      assert.equal(UPGRADE_SCHEMA_MODE, "OBSERVE_ONLY");
      assert.deepEqual(native.calls, [
        "checkAppConfig OBSERVE_ONLY",
        "buildHandle observe-manifest",
        "newCancel",
        "run own-handle run-cancel-1",
        "close own-handle",
      ]);
      // The signals are installed after the cancel exists and before the run starts.
      assert.deepEqual(installed, ["newCancel"]);
    }
  });

  test("SIGTERM during the run cancels the run's own cancel once; the run's report stands and the handle closes", async () => {
    const native = fakeUpgradeNative({ config: "accepted" });
    const source = fakeSource();
    const lines: string[] = [];

    const running = upgradeOnOwnHandle(contextOf(testApp()).config, native, (cancel) => {
      cancelOnSignals(source, "upgrade", cancel, (line) => lines.push(line));
    });

    // The run has started and waits for its cancel.
    await Promise.resolve();
    assert.equal(native.calls.at(-1), "run own-handle run-cancel-1");

    source.send("SIGTERM");
    source.send("SIGINT");

    // Checked before the run is awaited: the cancel of any cancel but the run's own leaves the run waiting.
    assert.deepEqual(native.calls.filter((call) => call.startsWith("cancel")), ["cancel run-cancel-1"]);
    assert.deepEqual(await running, INTERRUPTED);
    assert.equal(native.calls.at(-1), "close own-handle");
    assert.deepEqual(lines, [
      "horsies upgrade: SIGTERM received; the run ends at its next safe point",
      "horsies upgrade: SIGINT received; the cancel asked by SIGTERM goes on",
    ]);
  });

  test("a run that rejects still closes the handle, and the rejection passes on", async () => {
    const refusedByCore = new RuntimeStartFailed({ cause: "no threads" });

    const native = fakeUpgradeNative({
      config: "accepted",
      run: async () => {
        throw refusedByCore;
      },
    });

    await assert.rejects(upgradeOnOwnHandle(contextOf(testApp()).config, native, () => undefined), refusedByCore);
    assert.equal(native.calls.at(-1), "close own-handle");
  });

  test("a close that the core cannot run is a warning, and the report stands", async () => {
    const done: UpgradeEnded = { kind: "done", outcome: "SETTLED", text: reportText("SETTLED") };

    const native = fakeUpgradeNative({
      config: "accepted",
      run: async () => done,
      close: async () => {
        throw new TooManyPendingCalls({ subject: "close", bound: 4096 });
      },
    });

    assert.deepEqual(await upgradeOnOwnHandle(contextOf(testApp()).config, native, () => undefined), done);
    assert.match(native.calls.at(-1) ?? "", /^warn the core handle of the upgrade did not close: TooManyPendingCalls: /u);
  });

  test("a close that finds the core stopped passes on", async () => {
    const stopped = new CoreStopped({ subject: "close", cause: "planned panic", stateAfter: "noChange" });

    const native = fakeUpgradeNative({
      config: "accepted",
      run: async () => INTERRUPTED,
      close: async () => {
        throw stopped;
      },
    });

    await assert.rejects(upgradeOnOwnHandle(contextOf(testApp()).config, native, () => undefined), stopped);
  });

  test("a config that the core refuses again is a defect, and nothing is built or run", async () => {
    const native = fakeUpgradeNative({ config: "refused" });

    await assert.rejects(upgradeOnOwnHandle(contextOf(testApp()).config, native, () => undefined), ClientDefect);
    assert.deepEqual(native.calls, ["checkAppConfig OBSERVE_ONLY"]);
  });
});

/** A fake addon of the withdraw over the handle `own-handle`; the calls are recorded. */
function fakeWithdrawNative(answers: {
  readonly config: AppConfigCheck["kind"];
  readonly withdraw?: () => Promise<UpgradeEnded>;
  readonly close?: () => Promise<undefined>;
}): WithdrawNative<string> & { readonly calls: string[] } {
  const calls: string[] = [];
  const done: UpgradeEnded = { kind: "done", outcome: "WITHDRAWN", text: "horsies upgrade --withdraw: WITHDRAWN: the text of the core" };

  return {
    calls,
    checkAppConfig: (_json: string, schemaMode: SchemaMode): AppConfigCheck => {
      calls.push(`checkAppConfig ${schemaMode}`);

      return answers.config === "accepted"
        ? {
            kind: "accepted",
            rules: fakeSendRules(),
            manifestJson: "observe-manifest",
            installCoverage: { historyHorizonDays: 7, heartbeatHorizonHours: 24, declaredPeriodDays: [] },
          }
        : { kind: "refused", refusals: [] };
    },
    buildHandle: (manifestJson) => {
      calls.push(`buildHandle ${manifestJson}`);

      return "own-handle";
    },
    withdraw: async (handle) => {
      calls.push(`withdraw ${handle}`);

      return answers.withdraw === undefined ? done : answers.withdraw();
    },
    close: async (handle) => {
      calls.push(`close ${handle}`);

      return answers.close === undefined ? undefined : answers.close();
    },
    warn: (message) => {
      calls.push(`warn ${message}`);
    },
  };
}

describe("the withdraw of upgrade on its own handle", () => {
  test("OBSERVE_ONLY whatever the app's mode; the handle closes after the call; the report stands", async () => {
    for (const schemaMode of ["MIGRATE_AND_VALIDATE", "OBSERVE_ONLY", "ASSUME_INITIALIZED"] as const) {
      const native = fakeWithdrawNative({ config: "accepted" });
      const ended = await withdrawOnOwnHandle(contextOf(testApp({ schemaMode })).config, native);

      assert.equal(ended.kind, "done");
      assert.deepEqual(native.calls, ["checkAppConfig OBSERVE_ONLY", "buildHandle observe-manifest", "withdraw own-handle", "close own-handle"]);
    }
  });

  test("a withdraw that rejects still closes the handle, and the rejection passes on", async () => {
    const refusedByCore = new RuntimeStartFailed({ cause: "no threads" });

    const native = fakeWithdrawNative({
      config: "accepted",
      withdraw: async () => {
        throw refusedByCore;
      },
    });

    await assert.rejects(withdrawOnOwnHandle(contextOf(testApp()).config, native), refusedByCore);
    assert.equal(native.calls.at(-1), "close own-handle");
  });

  test("a close that the core cannot run is a warning, and the report stands", async () => {
    const native = fakeWithdrawNative({
      config: "accepted",
      close: async () => {
        throw new TooManyPendingCalls({ subject: "close", bound: 4096 });
      },
    });

    assert.equal((await withdrawOnOwnHandle(contextOf(testApp()).config, native)).kind, "done");
    assert.match(native.calls.at(-1) ?? "", /^warn the core handle of the upgrade did not close: TooManyPendingCalls: /u);
  });

  test("a config that the core refuses again is a defect, and nothing is built or called", async () => {
    const native = fakeWithdrawNative({ config: "refused" });

    await assert.rejects(withdrawOnOwnHandle(contextOf(testApp()).config, native), ClientDefect);
    assert.deepEqual(native.calls, ["checkAppConfig OBSERVE_ONLY"]);
  });
});
