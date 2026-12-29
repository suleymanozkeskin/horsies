// The logs and state that the interpreters, the palette and the observer share.

import type { TaskRunRef } from "../../../perennial/src/index.ts";

export interface ReadRecord {
  readonly path: string;
  readonly position: number;
  readonly kind: string;
  readonly answer: string;
}

export class ReadLog {
  readonly records: ReadRecord[] = [];

  clear(): void {
    this.records.length = 0;
  }
}

export interface SendRecord {
  readonly sender: string;
  readonly workPath: string;
  readonly taskName: string;
  readonly run: TaskRunRef<unknown, unknown, unknown>;
}

export class SendLog {
  readonly records: SendRecord[] = [];

  clear(): void {
    this.records.length = 0;
  }
}

export interface StartRecord {
  readonly sender: string;
  readonly childPath: string;
}

export class StartLog {
  readonly records: StartRecord[] = [];

  clear(): void {
    this.records.length = 0;
  }
}

export interface HookRecord {
  readonly path: string;
  readonly subject: string;
  readonly run: TaskRunRef<unknown, unknown, unknown>;
}

export class HookLog {
  readonly records: HookRecord[] = [];

  clear(): void {
    this.records.length = 0;
  }
}

export class RunState {
  readonly handles = new Map<string, any>();
  readonly entries: any[] = [];
}

export class ScriptedRaise extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ScriptedRaise";
  }
}

export class BodyRaised extends Error {
  constructor(message: string) {
    super(message);
    this.name = "BodyRaised";
  }
}
