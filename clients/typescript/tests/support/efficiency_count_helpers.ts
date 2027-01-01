// Shared spy and scripted-transport helpers for exact-count efficiency tests.
// Every spy restores its target property in `finally` and uses no module mocking.

import { EventEmitter } from "node:events";

import { WireEncoder } from "../../perennial/src/_catalog/wire_common.ts";
import type { WireJson } from "../../perennial/src/_catalog/wire_common.ts";
import type { NativeCoreClient, NativeWireReply } from "../../perennial/src/engine/bridge.ts";
import { SEAT_PROTOCOL_VERSION } from "../../perennial/src/engine/seat_marker.ts";
import type { SeatWorkerHandle } from "../../perennial/src/engine/seat_pool.ts";

export interface SpyRestore {
  readonly restore: () => void;
}

// The spies below replace `Object.defineProperty` itself; the helper installs and restores each spy with the original,
// so a count of `Object.defineProperty` calls never counts the restore of its own spy.
const ORIGINAL_DEFINE_PROPERTY = Object.defineProperty;

/**
 * Replace `target[key]` with `replacement` and return a handle that restores the original descriptor.
 */
export function spyProperty<T extends object, K extends keyof T>(
  target: T,
  key: K,
  replacement: T[K],
): SpyRestore {
  const descriptor = Object.getOwnPropertyDescriptor(target, key);
  const hadOwn = descriptor !== undefined;

  ORIGINAL_DEFINE_PROPERTY(target, key, {
    value: replacement,
    writable: true,
    configurable: true,
    enumerable: descriptor?.enumerable ?? true,
  });

  return {
    restore(): void {
      if (hadOwn && descriptor !== undefined) {
        ORIGINAL_DEFINE_PROPERTY(target, key, descriptor);
      } else {
        delete (target as Record<PropertyKey, unknown>)[key];
      }
    },
  };
}

/** Run `body` while `spies` are active, restoring all spies in reverse order. */
export async function withSpies<T>(spies: readonly SpyRestore[], body: () => T | Promise<T>): Promise<T> {
  try {
    return await body();
  } finally {
    for (let index = spies.length - 1; index >= 0; index -= 1) {
      spies[index]?.restore();
    }
  }
}

/** Build a `NativeWireReply` carrying `{ answer }` with empty values. */
export function wireAnswerReply(answer: WireJson): NativeWireReply {
  const enc = new WireEncoder();
  const encoded = enc.finish({ answer });

  return { answered: true, meta: encoded.meta, values: encoded.values };
}

/** Minimal `NativeCoreClient` whose `callWire` returns `replyFor(meta, values)`. */
export function scriptedClient(
  replyFor: (meta: Uint8Array, values: Uint8Array) => NativeWireReply,
  onCallerWire?: (meta: Uint8Array, values: Uint8Array, statementCallback: unknown) => NativeWireReply,
): NativeCoreClient {
  const unused = (name: string): never => {
    throw new Error(`unexpected NativeCoreClient.${name} call`);
  };

  return {
    runWire: (meta: Uint8Array, values: Uint8Array) => Promise.resolve({ kind: "value", value: replyFor(meta, values) }),
    runCallerWire: (meta: Uint8Array, values: Uint8Array, statementCallback: unknown) => {
      if (onCallerWire !== undefined) {
        return Promise.resolve({ kind: "value", value: onCallerWire(meta, values, statementCallback) });
      }

      return unused("runCallerWire");
    },
    close: () => Promise.resolve({ kind: "value", value: undefined }),
    closeWait: () => Promise.resolve({ kind: "value", value: undefined }),
    startWorker: () => unused("startWorker"),
    startScheduler: () => unused("startScheduler"),
    addNoticeHandler: () => unused("addNoticeHandler"),
    removeNoticeHandler: () => unused("removeNoticeHandler"),
    waitNoticeHandlerStop: () => unused("waitNoticeHandlerStop"),
  } as unknown as NativeCoreClient;
}

/** A played seat worker that records both the message and the transfer list passed to `postMessage`. */
export class TransferRecordingWorker extends EventEmitter {
  readonly posts: Array<{ readonly message: Record<string, unknown>; readonly transferList: readonly unknown[] | undefined }> = [];
  terminated = false;

  postMessage(message: Record<string, unknown>, transferList?: readonly unknown[]): void {
    this.posts.push({ message, transferList });
  }

  terminate(): Promise<number> {
    this.terminated = true;

    return Promise.resolve(0);
  }

  unref(): void {}

  asHandle(): SeatWorkerHandle {
    return this as unknown as SeatWorkerHandle;
  }

  say(message: Record<string, unknown>): void {
    this.emit("message", { protocol: SEAT_PROTOCOL_VERSION, ...message });
  }
}

/** Make a deterministic canonical UUIDv7-shaped string from an index. */
export function sampleUuid(index: number): string {
  const hex = index.toString(16).padStart(12, "0");

  return `0192f6b0-0000-7000-8000-${hex}`;
}
