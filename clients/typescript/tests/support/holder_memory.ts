// The memory in which the package marks whose code the loop runs, as a test gives it in place of the addon: the words and
// the numbers of core `HolderCell`, and a reader of them.

import type { LoopMarkNative } from "../../perennial/src/engine/loop_marks.ts";

/** The numbers of core `HolderCell`: the codes of a state, and what the state grows by for each new id. */
const NO_RUN = 0;
const RUN = 1;
const WAKE_UP = 2;
const BEING_WRITTEN = 3;
const VERSION_STEP = 4;

const WORD_COUNT = 5;

/** The digits of a UUID, in the groups of its text form. */
const UUID_DIGITS = /^(.{8})(.{4})(.{4})(.{4})(.{12})$/u;

export interface HolderMemory {
  readonly native: LoopMarkNative;
  /** How many times the package called the addon. */
  calls(): number;
  /** The state and the four words of the id, each as a number without a sign. */
  words(): readonly number[];
  /** Whose code the loop runs, as the memory says: `run <id>`, `wake-up <id>` or `nobody`. */
  holder(): string;
}

/** A memory that says `nobody`. */
export function holderMemory(): HolderMemory {
  const memory = new ArrayBuffer(WORD_COUNT * Uint32Array.BYTES_PER_ELEMENT);
  const words = (): readonly number[] => [...new Uint32Array(memory)];
  let calls = 0;

  const textOfId = (): string => {
    const digits = words().slice(1).map((word) => word.toString(16).padStart(8, "0")).join("");

    return digits.replace(UUID_DIGITS, "$1-$2-$3-$4-$5");
  };

  return {
    native: {
      loopHolder() {
        calls += 1;

        return {
          kind: "value",
          value: { memory, noRun: NO_RUN, run: RUN, wakeUp: WAKE_UP, beingWritten: BEING_WRITTEN, versionStep: VERSION_STEP },
        };
      },
    },
    calls: () => calls,
    words,
    holder() {
      const code = (words()[0] ?? BEING_WRITTEN) % VERSION_STEP;

      switch (code) {
        case NO_RUN:
          return "nobody";
        case RUN:
          return `run ${textOfId()}`;
        case WAKE_UP:
          return `wake-up ${textOfId()}`;
        default:
          throw new Error(`the memory has the state ${String(code)} between two marks`);
      }
    },
  };
}
