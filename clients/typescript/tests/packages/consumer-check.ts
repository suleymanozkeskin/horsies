// The install check of the packed packages: a new project installs `perennial-engine` from the local registry, as a user does,
// and the installed package loads its addon and runs a test runtime on PostgreSQL. Run by the runtime of the installer:
//
//   node tests/packages/consumer-check.ts --installer npm --registry <url> --version <version> --platform-package <name> --release <publish|hold>
//   bun tests/packages/consumer-check.ts --installer bun ...
//
// A `publish` row installs `perennial-engine` only: the package manager must choose the platform package from the optional
// dependencies. A `hold` row is not listed there, so its platform package is installed by name beside `perennial-engine`. A row
// with `--web-page run` also serves the monitoring page and its script from an app on a refused database URL
// (`--web-page skip`: no page check). The check resolves each entry point of the exports map, requires the skill files
// and the file of the `perennial-engine` bin in the installed package, and makes a test runtime on the database, which installs the schema through the
// installed addon, and reads the database time through `app.ops.databaseTime()` of the public API. Needs `PERENNIAL_TEST_DATABASE_URL`. Exit status: 0 when every check passes; 1 when a check fails; 2 when
// the arguments do not read or the install fails.

import { existsSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";

import { isPlainObject, isString } from "./json.ts";
import type { ParsedJson } from "./json.ts";
import { missingExportsIn, testOnlyExportsIn } from "./addon-exports.ts";
import { commandFailedText, runCommand } from "./command.ts";
import { databaseUrlOfCheck, DATABASE_URL_VARIABLE } from "./database-url.ts";
import { entryPointSpecifiers, SKILL_FILES, SKILL_FOLDER } from "./content.ts";
import type { Installer } from "./matrix.ts";
import { pageProblems, scriptAssetOf, scriptProblems } from "./web-page.ts";

/** The modules of the installed package that the check calls, typed by their source modules. */
type LoadModule = typeof import("../../perennial/src/native/load.ts");

type PublicEntry = typeof import("../../perennial/src/index.ts");

/** Whether the row serves the monitoring page in the check. */
type WebPage = "run" | "skip";

/** A database URL whose connect is refused at once: nothing listens on port 1. The page needs no database. */
const REFUSED_DATABASE_URL = "postgresql://check:none@127.0.0.1:1/none";

/** The inputs of the check. */
type Inputs = {
  readonly installer: Installer;
  readonly registry: string;
  readonly version: string;
  readonly platformPackage: string;
  readonly release: "publish" | "hold";
  readonly webPage: WebPage;
  readonly allPlatformPackages: readonly string[];
};

/** The inputs from the arguments, or the text of the refusal. Pure. */
function inputsOf(args: readonly string[]): Inputs | { readonly refused: string } {
  const options = {
    installer: { type: "string" },
    registry: { type: "string" },
    version: { type: "string" },
    "platform-package": { type: "string" },
    release: { type: "string" },
    "web-page": { type: "string" },
    "all-platform-packages": { type: "string" },
  } as const;

  let values: { readonly [K in keyof typeof options]?: string | undefined };

  try {
    values = parseArgs({ args: [...args], options, strict: true }).values;
  } catch (cause) {
    return { refused: cause instanceof Error ? cause.message : String(cause) };
  }

  const { installer, registry, version, release } = values;
  const platformPackage = values["platform-package"];
  const webPage = values["web-page"];

  if ((installer !== "npm" && installer !== "bun") || (release !== "publish" && release !== "hold")) {
    return { refused: "give --installer npm|bun and --release publish|hold" };
  }

  if (registry === undefined || version === undefined || platformPackage === undefined) {
    return { refused: "give --registry, --version and --platform-package" };
  }

  if (webPage !== "run" && webPage !== "skip") {
    return { refused: "give --web-page run|skip" };
  }

  const all = values["all-platform-packages"];

  if (all === undefined || all === "") {
    return { refused: "give --all-platform-packages <name,name,...>" };
  }

  return { installer, registry, version, platformPackage, release, webPage, allPlatformPackages: all.split(",") };
}

/** Write the project in `folder` and install the packages; the failure text, or `installed`. Effects: writes and installs. */
function install(inputs: Inputs, folder: string): "installed" | { readonly failed: string } {
  const packages = [`perennial-engine@${inputs.version}`, ...(inputs.release === "hold" ? [`${inputs.platformPackage}@${inputs.version}`] : [])];

  writeFileSync(join(folder, "package.json"), `${JSON.stringify({ name: "perennial-install-check", private: true, type: "module" })}\n`);

  let run: ReturnType<typeof runCommand>;

  switch (inputs.installer) {
    case "npm":
      writeFileSync(join(folder, ".npmrc"), `registry=${inputs.registry}\n`);
      run = runCommand("npm", ["install", "--no-audit", "--no-fund", "--no-update-notifier", ...packages], folder);
      break;
    case "bun":
      writeFileSync(join(folder, "bunfig.toml"), `[install]\nregistry = "${inputs.registry}"\n`);
      run = runCommand(process.execPath, ["add", ...packages], folder);
      break;
  }

  if (!run.ok || run.value.code !== 0) {
    return { failed: commandFailedText(`${inputs.installer} install ${packages.join(" ")}`, run) };
  }

  console.log(`installed ${packages.join(" ")} with ${inputs.installer} in ${folder}`);

  return "installed";
}

/**
 * The selection check: a project that lists every platform package as an optional dependency (as the `perennial-engine`
 * manifest of a release does) installs, and the installer keeps exactly the package of this host (`os`, `cpu` and
 * `libc` of each manifest). Effects: writes and installs in `folder`; prints the installed packages.
 */
function selectionProblems(inputs: Inputs, folder: string): readonly string[] {
  const optional = Object.fromEntries(inputs.allPlatformPackages.map((name) => [name, inputs.version]));

  writeFileSync(join(folder, "package.json"), `${JSON.stringify({ name: "perennial-selection-check", private: true, type: "module", optionalDependencies: optional })}\n`);

  let run: ReturnType<typeof runCommand>;

  switch (inputs.installer) {
    case "npm":
      writeFileSync(join(folder, ".npmrc"), `registry=${inputs.registry}\n`);
      run = runCommand("npm", ["install", "--no-audit", "--no-fund", "--no-update-notifier"], folder);
      break;
    case "bun":
      writeFileSync(join(folder, "bunfig.toml"), `[install]\nregistry = "${inputs.registry}"\n`);
      run = runCommand(process.execPath, ["install"], folder);
      break;
  }

  if (!run.ok || run.value.code !== 0) {
    return [commandFailedText(`${inputs.installer} install of the optional platform packages`, run)];
  }

  const installed = inputs.allPlatformPackages.filter((name) => existsSync(join(folder, "node_modules", name, "package.json")));

  console.log(`selection: ${inputs.installer} installed [${installed.join(", ")}] of [${inputs.allPlatformPackages.join(", ")}]`);

  return installed.join(" ") === inputs.platformPackage ? [] : [`the selection installed [${installed.join(", ")}], not [${inputs.platformPackage}]`];
}

/** The script that imports `perennial-engine` as a user's module does, and tries one deep import. */
const IMPORT_SCRIPT = `(async () => {
  const entry = await import("perennial-engine");
  let deep = "imported";
  try { await import("perennial-engine/dist/native/load.js"); } catch (error) { deep = String(error && (error.code || error.name)); }
  console.log(JSON.stringify({ exports: Object.keys(entry).length, deep }));
})().catch((error) => { console.log(JSON.stringify({ failed: String(error) })); });`;

/** The problems of `import "perennial-engine"` from the project: the entry has exports, a deep import is refused. Effects: runs the runtime. */
function importProblems(folder: string): readonly string[] {
  const run = runCommand(process.execPath, ["-e", IMPORT_SCRIPT], folder);

  if (!run.ok || run.value.code !== 0) {
    return [commandFailedText("import of perennial", run)];
  }

  const line = run.value.stdout.trim();

  console.log(`import of perennial from the project: ${line}`);

  // SAFETY: the script writes one JSON object.
  const answer = JSON.parse(line) as { readonly exports?: number; readonly deep?: string; readonly failed?: string };

  return [
    ...(answer.failed === undefined ? [] : [`import("perennial-engine") failed: ${answer.failed}`]),
    ...((answer.exports ?? 0) > 0 ? [] : ["import(\"perennial-engine\") gives no export"]),
    ...(answer.deep === "imported" ? ["the deep import perennial/dist/native/load.js resolved: the exports map must refuse it"] : []),
  ];
}

/** The platform packages that resolve from the installed `perennial-engine`. Effects: resolves modules. */
function installedPlatformPackages(packageDir: string, candidates: readonly string[]): readonly string[] {
  const requireFromPackage = createRequire(join(packageDir, "package.json"));

  return candidates.filter((name) => {
    try {
      requireFromPackage.resolve(`${name}/package.json`);

      return true;
    } catch {
      return false;
    }
  });
}

/** The installed `perennial-engine` folder, by its real path. Effects: resolves the module. */
function installedPackageDir(folder: string): string {
  return dirname(realpathSync(createRequire(join(folder, "package.json")).resolve("perennial-engine/package.json")));
}

/** The platform package names that the installed `perennial-engine` lists, and the row's own. Effects: reads the manifest. */
function candidatePackages(packageDir: string, platformPackage: string): readonly string[] {
  const manifest: unknown = createRequire(join(packageDir, "package.json"))("./package.json");
  const optional = isPlainObject(manifest) ? manifest["optionalDependencies"] : undefined;
  const listed = isPlainObject(optional) ? Object.keys(optional) : [];

  return [...new Set([...listed, platformPackage])].toSorted();
}

/** The `file:` URL of a module of the installed package's `dist` folder. */
function moduleUrl(packageDir: string, path: string): string {
  return pathToFileURL(join(packageDir, "dist", path)).href;
}

/** The `GET` request of a path for the web UI of an app: no header, no body. */
function getRequest(path: string): { readonly method: string; readonly path: string; readonly headers: ReadonlyMap<string, string>; readonly body: Uint8Array } {
  return { method: "GET", path, headers: new Map<string, string>(), body: new Uint8Array() };
}

/** An app that `Perennial.create` made, or the text of its refusal. */
type CreatedApp =
  | { readonly kind: "app"; readonly app: Extract<ReturnType<PublicEntry["Perennial"]["create"]>, { readonly kind: "OK" }>["value"] }
  | { readonly kind: "refused"; readonly text: string };

/** An app on an empty set of definitions and the database at `url`; the refusal of `Perennial.create` as text. Pure: connects to nothing. */
function createApp(entry: PublicEntry, url: string, purpose: string): CreatedApp {
  const created = entry.Perennial.create(entry.Definitions({}), { database: { url } });

  return created.kind === "OK"
    ? { kind: "app", app: created.value }
    : { kind: "refused", text: `Perennial.create refused the app of the ${purpose}: ${JSON.stringify(created.error)}` };
}

/** The problems of the page and the script that the web UI of an app serves. Effects: runs the web UI handler. */
async function webPageProblems(entry: PublicEntry): Promise<readonly string[]> {
  const created = createApp(entry, REFUSED_DATABASE_URL, "page check");

  if (created.kind === "refused") {
    return [created.text];
  }

  const webUi = created.app.ops.webUi({ access: entry.WebAccess.checkedBy(async () => entry.ok("VIEW_AND_COMMAND")), allowCommands: false });

  try {
    const page = await webUi.handle(getRequest("/"));
    const pageFacts = { status: page.status, text: new TextDecoder().decode(page.body) };
    const asset = scriptAssetOf(pageFacts.text);

    if (asset.kind === "notNamed") {
      return pageProblems(pageFacts);
    }

    const script = await webUi.handle(getRequest(`/${asset.path}`));

    console.log(`page: status ${page.status}, script ${asset.path}: status ${script.status}`);

    return [...pageProblems(pageFacts), ...scriptProblems(asset.path, { status: script.status, text: "" })];
  } finally {
    await created.app.close();
  }
}

/**
 * The problems of the test runtime of an app on the test database: the runtime installs its schema through the addon
 * of the package, and the app reads the database time. Effects: loads the addon; connects to the database; makes and
 * drops a test schema in it.
 */
async function pingProblems(entry: PublicEntry): Promise<readonly string[]> {
  const database = databaseUrlOfCheck();

  if (database.kind === "notSet") {
    return [`${DATABASE_URL_VARIABLE} is not set`];
  }

  const created = await entry.TestRuntime.create(entry.Definitions({}), { url: database.url });

  if (created.kind !== "OK") {
    return [`TestRuntime.create refused the database: ${JSON.stringify(created.error)}`];
  }

  try {
    const time = await created.value.app.ops.databaseTime();

    console.log(`database time: ${time.kind === "FOUND" ? time.value.toDate().toISOString() : JSON.stringify(time)}`);

    return time.kind === "FOUND" ? [] : [`the database time was not read: ${JSON.stringify(time)}`];
  } finally {
    await created.value.close();
  }
}

/**
 * The problems of the files of the installed package: each entry point of the exports map resolves, the five skill
 * files are there, and the file of the `perennial-engine` bin is there. Effects: resolves modules; reads the folder.
 */
function installedFileProblems(packageDir: string): readonly string[] {
  const requireFromProject = createRequire(join(packageDir, "package.json"));
  // SAFETY: JSON.parse gives a parsed JSON document.
  const manifest = JSON.parse(readFileSync(join(packageDir, "package.json"), "utf8")) as ParsedJson;
  // SAFETY: a member of a parsed JSON object is parsed JSON.
  const exportsMap = isPlainObject(manifest) ? (manifest["exports"] as ParsedJson | undefined) : undefined;
  const bin = isPlainObject(manifest) ? manifest["bin"] : undefined;
  const binTarget = isPlainObject(bin) ? bin["perennial"] : undefined;

  const unresolved = entryPointSpecifiers(exportsMap).filter((specifier) => {
    try {
      requireFromProject.resolve(specifier);

      return false;
    } catch {
      return true;
    }
  });

  return [
    ...unresolved.map((specifier) => `the entry point ${specifier} does not resolve`),
    ...SKILL_FILES.filter((name) => !existsSync(join(packageDir, SKILL_FOLDER, name))).map((name) => `the installed package has no skill file ${name}`),
    ...(isString(binTarget) && existsSync(join(packageDir, binTarget)) ? [] : ["the installed package has no file for the bin perennial"]),
  ];
}

/**
 * The problems of the installed package: exactly the row's platform package is installed, the package loader loads it,
 * it has every required export and no test-only export, the entry points and files are there, the test runtime installs its
 * schema and the public API reads the database time, and, for a row that runs it, the monitoring page is served. Effects: loads the addon; connects to the
 * database.
 */
async function packageProblems(packageDir: string, platformPackage: string, webPage: WebPage): Promise<readonly string[]> {
  const installed = installedPlatformPackages(packageDir, candidatePackages(packageDir, platformPackage));

  if (installed.join(" ") !== platformPackage) {
    return [`the installed platform packages are [${installed.join(", ")}], not [${platformPackage}]`];
  }

  // SAFETY: each module is the build of the source module that names its type.
  const load = (await import(moduleUrl(packageDir, "native/load.js"))) as LoadModule;
  // SAFETY: as above.
  const entry = (await import(moduleUrl(packageDir, "index.js"))) as PublicEntry;
  const loaded = load.loadAddon();

  if (loaded.kind !== "loaded") {
    return [`the package loader did not load the addon: ${JSON.stringify(loaded)}`];
  }

  if (loaded.source.kind !== "platformPackage" || loaded.source.packageName !== platformPackage) {
    return [`the package loader loaded ${JSON.stringify(loaded.source)}, not ${platformPackage}`];
  }

  const ping = await pingProblems(entry);
  const page = webPage === "run" ? await webPageProblems(entry) : [];

  console.log(`loaded ${platformPackage}; page check: ${webPage}`);

  return [
    ...testOnlyExportsIn(loaded.exports).map((name) => `the addon exports the test-only ${name}`),
    ...missingExportsIn(loaded.exports).map((name) => `the addon lacks the export ${name}`),
    ...installedFileProblems(packageDir),
    ...ping,
    ...page,
  ];
}

/**
 * Install and check; the exit status. Effects: as `install`, `importProblems` and `packageProblems`; removes the
 * project folder at the end.
 */
async function main(args: readonly string[]): Promise<number> {
  const inputs = inputsOf(args);

  if ("refused" in inputs) {
    console.error(inputs.refused);

    return 2;
  }

  const folder = mkdtempSync(join(tmpdir(), "perennial-install-check-"));

  try {
    const installed = install(inputs, folder);

    if (installed !== "installed") {
      console.error(installed.failed);

      return 2;
    }

    const problems = [...importProblems(folder), ...(await packageProblems(installedPackageDir(folder), inputs.platformPackage, inputs.webPage))];
    const selectionFolder = mkdtempSync(join(tmpdir(), "perennial-selection-check-"));

    try {
      problems.push(...selectionProblems(inputs, selectionFolder));
    } finally {
      rmSync(selectionFolder, { recursive: true, force: true });
    }

    for (const problem of problems) {
      console.error(`FAIL (${inputs.installer}): ${problem}`);
    }

    return problems.length === 0 ? 0 : 1;
  } finally {
    rmSync(folder, { recursive: true, force: true });
  }
}

// The process ends here: a core that started keeps no work that the check waits for.
process.exit(await main(process.argv.slice(2)));
