// The checks of the unpacked tarballs that read files: the text of `perennial-engine` and the addon file of each platform
// package. Each check gives the list of its problems; an empty list passes.

import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";

import { DEV_ADDON_PATH_VARIABLE } from "../../perennial/src/native/dev-addon.ts";
import { toolFailedText } from "./tools.ts";
import { testOnlyNamesInBytes } from "./addon-exports.ts";
import {
  binFileProblems,
  exportTargets,
  SKILL_FOLDER,
  perennialFileProblems,
  perennialManifestProblems,
  lintFileProblems,
  lintManifestProblems,
  platformFileProblems,
  platformManifestProblems,
} from "./content.ts";
import type { PlatformExpectation, SkillFolder } from "./content.ts";
import { compareVersions, glibcFloorProblems, glibcNeedsOf, readelfVersionInfo } from "./glibc-floor.ts";
import type { JsonObject } from "./manifest.ts";
import type { PackedTarball } from "./npm-pack.ts";

/** The manifest of an unpacked package folder. Effects: reads the file. */
export function unpackedManifest(packageDir: string): JsonObject {
  // SAFETY: npm packs a package.json that is a JSON object.
  return JSON.parse(readFileSync(join(packageDir, "package.json"), "utf8")) as JsonObject;
}

/** The packed files of `perennial-engine` whose text names the variable of the dev-only entry. Effects: reads the files. */
function filesNamingDevVariable(packageDir: string, files: readonly string[]): readonly string[] {
  return files.filter((file) => readFileSync(join(packageDir, file), "latin1").includes(DEV_ADDON_PATH_VARIABLE));
}

/** What the `perennial-engine` tarball must hold and carry. */
export type PerennialExpectation = {
  readonly version: string;
  readonly optionalDependencies: Readonly<Record<string, string>>;
  readonly skills: SkillFolder;
};

/** The problems of the unpacked `perennial-engine` tarball. Effects: reads the files. */
export function perennialProblems(tarball: PackedTarball, packageDir: string, expected: PerennialExpectation): readonly string[] {
  const manifest = unpackedManifest(packageDir);

  return [
    ...perennialFileProblems(tarball.files, [...exportTargets(manifest["exports"]), ...exportTargets(manifest["imports"])], expected.skills),
    ...binFileProblems(tarball.files, manifest["bin"]),
    ...perennialManifestProblems(manifest, expected.version, expected.optionalDependencies),
    ...filesNamingDevVariable(packageDir, tarball.files).map((file) => `${file} names ${DEV_ADDON_PATH_VARIABLE}`),
  ];
}

/** The problems of an addon file against the glibc floor `floor`. Effects: runs readelf. */
function glibcProblems(binaryFile: string, floor: readonly number[]): readonly string[] {
  const output = readelfVersionInfo(binaryFile);

  if (!output.ok) {
    switch (output.error.kind) {
      case "ToolFailed":
        return [`readelf did not run: ${toolFailedText(output.error.failure)}`];
      case "ReadelfRefused":
        return [`readelf ended with ${output.error.code}: ${output.error.output}`];
    }
  }

  return glibcFloorProblems(glibcNeedsOf(output.value), floor).map((problem) => `${binaryFile}: ${problem}`);
}

/**
 * The glibc floor problems of a platform's addon file: a glibc platform is read against the floor of its build; a
 * glibc platform with no floor is a problem; another platform has none. Effects: runs readelf for a glibc platform.
 */
function floorProblems(binaryFile: string, expected: PlatformExpectation): readonly string[] {
  const glibc = expected.libc.kind === "field" && expected.libc.value === "glibc";

  switch (expected.glibcFloor.kind) {
    case "floor":
      return glibc ? glibcProblems(binaryFile, expected.glibcFloor.version) : [];
    case "noFloor":
      return glibc ? [`${expected.packageName}: a glibc platform whose build has no glibc floor`] : [];
  }
}

/** The problems of one unpacked platform tarball. Effects: reads the addon file; runs readelf for a glibc build. */
export function platformProblems(tarball: PackedTarball, packageDir: string, expected: PlatformExpectation): readonly string[] {
  const binaryFile = join(packageDir, expected.binary);
  const bytes = existsSync(binaryFile) ? readFileSync(binaryFile) : new Uint8Array();

  const testOnly = testOnlyNamesInBytes(bytes).map(
    (name) => `${expected.packageName}: the addon holds the test-only export ${name}; it was built with test-probes`,
  );

  const floor = floorProblems(binaryFile, expected);

  return [
    ...platformFileProblems(tarball.files, expected),
    ...platformManifestProblems(unpackedManifest(packageDir), expected),
    ...testOnly,
    ...floor,
  ];
}

/** The problems of the unpacked lint tarball: its files, and its manifest at the version of the release. Effects: reads the manifest. */
export function lintProblems(tarball: PackedTarball, packageDir: string, version: string): readonly string[] {
  const manifest = unpackedManifest(packageDir);

  return [...lintFileProblems(tarball.files, exportTargets(manifest["exports"])), ...lintManifestProblems(manifest, version)];
}

/** The `perennial-engine` tarball facts that the checks above verified, one log line. Pure. */
export function perennialFacts(tarball: PackedTarball): string {
  const nodeFiles = tarball.files.filter((file) => file.endsWith(".node"));
  const skillFiles = tarball.files.filter((file) => file.startsWith(`${SKILL_FOLDER}/`));
  const present = (file: string): string => `${file} ${tarball.files.includes(file) ? "present" : "ABSENT"}`;

  return `verified ${tarball.filename}: ${present("dist/index.d.ts")}; ${present("dist/tools/bin.js")}; ${String(nodeFiles.length)} .node files; ${String(skillFiles.length)} skill files`;
}

/** The highest `GLIBC_` version that `binaryFile` needs, as text, or why it is unknown. Effects: runs readelf. */
function highestGlibcText(binaryFile: string): string {
  const output = readelfVersionInfo(binaryFile);

  if (!output.ok) {
    return "unknown (readelf failed)";
  }

  const { numbered } = glibcNeedsOf(output.value);

  if (numbered.length === 0) {
    return "none";
  }

  return `GLIBC_${numbered.reduce((high, version) => (compareVersions(version, high) > 0 ? version : high)).join(".")}`;
}

/**
 * The platform tarball facts that the checks above verified, one log line: the `.node` files, the `os`, `cpu` and
 * `libc` fields, and for a glibc addon the highest `GLIBC_` version against its floor. Effects: reads the manifest;
 * runs readelf for a glibc addon.
 */
export function platformFacts(tarball: PackedTarball, packageDir: string, expected: PlatformExpectation): string {
  const manifest = unpackedManifest(packageDir);
  const nodeFiles = tarball.files.filter((file) => file.endsWith(".node"));
  const glibc = expected.libc.kind === "field" && expected.libc.value === "glibc";
  const floor = expected.glibcFloor.kind === "floor" ? expected.glibcFloor.version.join(".") : "none";
  const glibcText = glibc ? `; highest ${highestGlibcText(join(packageDir, expected.binary))}, floor ${floor}` : "";

  return (
    `verified ${tarball.filename}: .node files [${nodeFiles.join(", ")}]; os ${JSON.stringify(manifest["os"])}, ` +
    `cpu ${JSON.stringify(manifest["cpu"])}, libc ${JSON.stringify(manifest["libc"] ?? null)}${glibcText}`
  );
}
