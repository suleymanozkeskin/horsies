// The manifest entry that names the child start hook. The worker and each of its children write it the same way: the core
// refuses a child whose init frame and app disagree about the hook.

const CHILD_START_HOOK_NAME = "child_process_start";

/** The manifest text with the child start hook named. Pure. */
export function withChildStartHook(codeManifestJson: string): string {
  // SAFETY: `serializeDefinitions` writes the manifest as a JSON object.
  const parsed = JSON.parse(codeManifestJson) as Record<string, unknown>;

  parsed["child_start_hooks"] = [CHILD_START_HOOK_NAME];

  return JSON.stringify(parsed);
}
