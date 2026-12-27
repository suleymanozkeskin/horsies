// Preloaded into every Node process of the TypeScript fault image through NODE_OPTIONS.
//
// The worker children run `--import child_launcher.ts` before the entry module. That launcher
// calls `getAddon()` before `main.ts` reaches its `requireDevAddon()` call, so the dev addon must
// already be the kept first load of the process. This module makes that first load for the worker
// parent, its children, and the other Node commands of the image.

import { requireDevAddon } from "../../../../clients/typescript/perennial/src/native/dev-addon.ts";

requireDevAddon();
