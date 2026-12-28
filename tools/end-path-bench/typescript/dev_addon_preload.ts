// Preloaded into every Node process of the TypeScript end-path bench through NODE_OPTIONS.
//
// Worker children run `--import child_launcher.ts` before `bench.ts`, and `child_launcher.ts`
// loads the addon before `bench.ts` starts. Preloading keeps the dev addon from
// `PERENNIAL_NATIVE_ADDON_PATH` as the first load of every process (parent, children, and sender).

import { requireDevAddon } from "../../../clients/typescript/perennial/src/native/dev-addon.ts";

requireDevAddon();
