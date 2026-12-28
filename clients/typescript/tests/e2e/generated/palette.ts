// The palette of one case mode: the same definitions for every case of that mode, with its logs.

import { Definitions } from "../../../perennial/src/index.ts";

import { buildWorkflows } from "./interpreter.ts";
import type { WorkflowSet } from "./interpreter.ts";
import { buildTasks } from "./tasks.ts";
import type { ModePlan, TaskSet } from "./tasks.ts";
import { planOf } from "./tasks.ts";
import { HookLog, ReadLog, SendLog, StartLog } from "./support.ts";
import { GenAsk, GenNote, GenTight, KeyedGenAsk, KeyedGenNote, KeyedGenTight } from "./signals.ts";
import type { Mode } from "./case.ts";

export interface Palette {
  readonly mode: Mode;
  readonly plan: ModePlan;
  readonly definitions: unknown;
  readonly tasks: TaskSet;
  readonly workflows: WorkflowSet;
  readonly readLog: ReadLog;
  readonly sendLog: SendLog;
  readonly startLog: StartLog;
  readonly hookLog: HookLog;
  readonly signals: { readonly GenNote: unknown; readonly GenTight: unknown; readonly GenAsk: unknown };
  /** The same signals, declared with a match key: a send or a wait of a case that has a key uses them. */
  readonly keyedSignals: { readonly GenNote: unknown; readonly GenTight: unknown; readonly GenAsk: unknown };
}

const cache = new Map<Mode, Palette>();

export function palette(mode: Mode): Palette {
  const existing = cache.get(mode);

  if (existing !== undefined) {
    return existing;
  }

  const plan = planOf(mode);
  const readLog = new ReadLog();
  const sendLog = new SendLog();
  const startLog = new StartLog();
  const hookLog = new HookLog();
  const tasks = buildTasks(plan, hookLog);
  const workflows = buildWorkflows({ tasks: tasks.byName, plan, logs: { readLog, sendLog, startLog } });

  const definitions = Definitions({
    tasks: tasks.implementations as never,
    workflows: workflows.implementations as never,
  });

  const made: Palette = {
    mode,
    plan,
    definitions,
    tasks,
    workflows,
    readLog,
    sendLog,
    startLog,
    hookLog,
    signals: { GenNote, GenTight, GenAsk },
    keyedSignals: { GenNote: KeyedGenNote, GenTight: KeyedGenTight, GenAsk: KeyedGenAsk },
  };

  cache.set(mode, made);

  return made;
}

export function clearLogs(pal: Palette): void {
  pal.readLog.clear();
  pal.sendLog.clear();
  pal.startLog.clear();
  pal.hookLog.clear();
}

export function definitionsForMode(mode: Mode): unknown {
  return palette(mode).definitions;
}
