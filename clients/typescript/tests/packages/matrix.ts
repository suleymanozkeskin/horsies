// The matrices of `typescript-packages.yml`, from the platform list. Run from `clients/typescript/`:
//
//   bun tests/packages/matrix.ts --node-version <version> --bun-version <version> [--only-release <publish|hold>] >> "$GITHUB_OUTPUT"
//
// With `--only-release`, the matrices and the selection list hold the rows of that release state only
// (`typescript-registry-check.yml` checks the published rows).
//
// It writes three output lines: `version` (the version of `perennial-engine`, the one version of the release), `build_matrix`
// (one entry per platform) and `install_matrix` (one entry per platform and installer). Exit status: 0 when the lines
// are written; 2 when the arguments, the platform list or the manifest do not read.

import { parseArgs } from "node:util";

import type { NativePlatform } from "../../perennial/src/native/addon-file.ts";
import { manifestRefusedText, readPerennialManifest } from "./manifest.ts";
import { platformListRefusedText, platformPackageOf, readPlatformList } from "./platforms.ts";
import type { NpmBuild, NpmInstall, ReleasePlatform, ReleaseState } from "./platforms.ts";

/** The exact runtime versions of the workflow (its `env` block). */
export type RuntimeVersions = { readonly node: string; readonly bun: string };

/** One entry of the build matrix: a platform, its build, and where its load check runs. */
export type BuildEntry = {
  readonly name: string;
  readonly runner: string;
  readonly rust_target: string;
  readonly platform: NativePlatform;
  readonly build: NpmBuild["kind"];
  readonly check: NpmInstall["kind"];
  readonly build_image?: string;
  readonly node_image?: string;
  readonly bun_image?: string;
};

/** The package manager of an install check, and the runtime that loads the installed package. */
export type Installer = "npm" | "bun";

/** One entry of the install matrix: a platform and an installer. */
export type InstallEntry = {
  readonly name: string;
  readonly runner: string;
  readonly platform: NativePlatform;
  readonly package: string;
  readonly release: ReleaseState;
  readonly installer: Installer;
  readonly runtime: "node" | "bun";
  readonly place: NpmInstall["kind"];
  /** `run`: the install check serves the monitoring page and its script; `skip`: it does not. */
  readonly web_page: "run" | "skip";
  /** Every platform package of the list, comma separated: the selection check offers them all to the installer. */
  readonly all_packages: string;
  readonly image?: string;
};

/** The digests of the Node and Bun images that `.github/image-copies.json` lists. `test_images.py` compares the two. */
const COPIED_IMAGE_DIGESTS: ReadonlyMap<string, string> = new Map([
  ["bun:1.4.4-debian", "sha256:93d5032fe06d163427822dc1598f420363759bb18155c9cc90eb1be05a64a19e"],
  ["bun:1.4.4-alpine", "sha256:4cf82f5686b196504fe119db3fcd9185b191f82ece82c40680e597228ec6070a"],
  ["node:26.13.1-trixie-slim", "sha256:abe7e5a82b61a8ef67b315b85497c9e65173387ccf2f4a029248184b8e020be5"],
  ["node:26.13.1-alpine3.23", "sha256:39d8c143e60e99ae98f014bebea1e72fc96d3c9bdf9504bc3a27af5c05bfa39f"],
]);

/**
 * The copy of an image that `.github/workflows/copy-images.yml` makes, such as
 * `ghcr.io/suleymanozkeskin/perennial/bun:1.4.4-alpine@sha256:...`. Pure. An image with no listed digest is a defect of the
 * lists: it throws.
 */
function copiedImage(image: string): string {
  const digest = COPIED_IMAGE_DIGESTS.get(image);

  if (digest === undefined) {
    throw new Error(`the image ${image} has no copy: add it to .github/image-copies.json and to COPIED_IMAGE_DIGESTS`);
  }

  return `ghcr.io/suleymanozkeskin/perennial/${image}@${digest}`;
}

/** The copy of the Node image of a variant, such as `alpine3.23`. Pure. */
export function nodeImage(versions: RuntimeVersions, variant: string): string {
  return copiedImage(`node:${versions.node}-${variant}`);
}

/** The copy of the Bun image of a variant, such as `alpine`. Pure. */
export function bunImage(versions: RuntimeVersions, variant: string): string {
  return copiedImage(`bun:${versions.bun}-${variant}`);
}

/** The container image of a build: the Node image of an Alpine build, the manylinux image of a manylinux build. Pure. */
function buildImageOf(build: NpmBuild, versions: RuntimeVersions): { readonly build_image?: string } {
  switch (build.kind) {
    case "alpine-container":
      return { build_image: nodeImage(versions, build.nodeVariant) };
    case "manylinux-container":
      return { build_image: build.image };
    case "glibc-2.17-toolchain":
    case "runner":
      return {};
  }
}

/** The build entry of a row. Pure. */
export function buildEntryOf(row: ReleasePlatform, versions: RuntimeVersions): BuildEntry {
  const entry = { name: row.name, runner: row.runner, rust_target: row.rustTarget, platform: row.platform };
  const buildImage = buildImageOf(row.build, versions);

  const checkImages =
    row.install.kind === "container"
      ? { node_image: nodeImage(versions, row.install.nodeVariant), bun_image: bunImage(versions, row.install.bunVariant) }
      : {};

  return { ...entry, build: row.build.kind, check: row.install.kind, ...buildImage, ...checkImages };
}

/** Whether the install check of a row serves the monitoring page: the Linux x86_64 glibc row, as the wheel check does. Pure. */
export function webPageOf(row: ReleasePlatform): InstallEntry["web_page"] {
  return row.platform === "linux-x64-gnu" ? "run" : "skip";
}

/** The two install entries of a row: npm on Node, and Bun. Pure. */
export function installEntriesOf(
  row: ReleasePlatform,
  versions: RuntimeVersions,
  allPackages: string = platformPackageOf(row),
): readonly InstallEntry[] {
  const common = {
    all_packages: allPackages,
    name: row.name,
    runner: row.runner,
    platform: row.platform,
    package: platformPackageOf(row),
    release: row.release,
    place: row.install.kind,
    web_page: webPageOf(row),
  };

  switch (row.install.kind) {
    case "runner":
      return [
        { ...common, installer: "npm", runtime: "node" },
        { ...common, installer: "bun", runtime: "bun" },
      ];
    case "container":
      return [
        { ...common, installer: "npm", runtime: "node", image: nodeImage(versions, row.install.nodeVariant) },
        { ...common, installer: "bun", runtime: "bun", image: bunImage(versions, row.install.bunVariant) },
      ];
  }
}

/** The rows of the matrices: every row, or the rows of one release state. */
export type ReleaseFilter = ReleaseState | "all";

/** The arguments that every reader of the argument list accepts. */
const ARGUMENT_OPTIONS = {
  "node-version": { type: "string" },
  "bun-version": { type: "string" },
  "only-release": { type: "string" },
} as const;

type ArgumentValues = { readonly [K in keyof typeof ARGUMENT_OPTIONS]?: string | undefined };

/** The values of the arguments, or the text of the refusal. Pure. */
function argumentValuesOf(args: readonly string[]): ArgumentValues | { readonly refused: string } {
  try {
    return parseArgs({ args: [...args], options: ARGUMENT_OPTIONS, strict: true }).values;
  } catch (cause) {
    return { refused: cause instanceof Error ? cause.message : String(cause) };
  }
}

/** The rows of a release filter. Pure. */
export function rowsOfRelease(rows: readonly ReleasePlatform[], filter: ReleaseFilter): readonly ReleasePlatform[] {
  switch (filter) {
    case "all":
      return rows;
    case "publish":
    case "hold":
      return rows.filter((row) => row.release === filter);
  }
}

/** The release filter of the arguments (`all` when `--only-release` is absent), or the text of the refusal. Pure. */
export function releaseFilterOf(args: readonly string[]): { readonly filter: ReleaseFilter } | { readonly refused: string } {
  const values = argumentValuesOf(args);

  if ("refused" in values) {
    return values;
  }

  const filter = values["only-release"];

  switch (filter) {
    case undefined:
      return { filter: "all" };
    case "publish":
    case "hold":
      return { filter };
    default:
      return { refused: "give --only-release publish|hold" };
  }
}

/** A runtime version of the exact form `<major>.<minor>.<patch>`. */
const EXACT_VERSION = /^\d+\.\d+\.\d+$/u;

/** The runtime versions of the arguments, or the text of the refusal. Pure. */
export function runtimeVersionsOf(args: readonly string[]): RuntimeVersions | { readonly refused: string } {
  const values = argumentValuesOf(args);

  if ("refused" in values) {
    return values;
  }

  const node = values["node-version"];
  const bun = values["bun-version"];

  if (node === undefined || bun === undefined || !EXACT_VERSION.test(node) || !EXACT_VERSION.test(bun)) {
    return { refused: "give --node-version and --bun-version, each as <major>.<minor>.<patch>" };
  }

  return { node, bun };
}

/** Write the output lines; the exit status. Effects: reads the platform list and the manifest; writes stdout and stderr. */
function main(args: readonly string[]): number {
  const versions = runtimeVersionsOf(args);

  if ("refused" in versions) {
    console.error(versions.refused);

    return 2;
  }

  const filter = releaseFilterOf(args);

  if ("refused" in filter) {
    console.error(filter.refused);

    return 2;
  }

  const rows = readPlatformList();

  if (!rows.ok) {
    console.error(platformListRefusedText(rows.error));

    return 2;
  }

  const manifest = readPerennialManifest();

  if (!manifest.ok) {
    console.error(manifestRefusedText(manifest.error));

    return 2;
  }

  const selected = rowsOfRelease(rows.value, filter.filter);
  const allPackages = selected.map((row) => platformPackageOf(row)).join(",");
  const build = selected.map((row) => buildEntryOf(row, versions));
  const install = selected.flatMap((row) => installEntriesOf(row, versions, allPackages));

  console.log(`version=${manifest.value.version}`);
  console.log(`build_matrix=${JSON.stringify({ include: build })}`);
  console.log(`install_matrix=${JSON.stringify({ include: install })}`);

  return 0;
}

if (import.meta.main) {
  process.exitCode = main(process.argv.slice(2));
}
