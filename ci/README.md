# Group verify

`.github/workflows/group-verify.yml` runs the verification of one
integration branch on GitHub-hosted runners. It has only a
`workflow_dispatch` trigger. No push or pull request starts it. The `scope`
input selects the jobs and the revert checks (see "Scope").

## Start a run

```sh
gh workflow run group-verify.yml --ref 0.11.0 -f ref=integration/group-N
```

- `-f ref=...` is the branch, tag or commit to verify. The `resolve` job reads
  its commit once, and every other job checks out that commit.
- `--ref` selects the version of the workflow file that runs. The scope
  script, the revert-check plan and the summary script come from this
  version. `ci/revert-checks.toml` and the scripts of the suite jobs come from
  the tested commit.
- `-f scope=changed|full` and `-f since=<commit or branch>` select what runs
  (see "Scope"). The default is `scope=changed`.
- GitHub dispatches a workflow only when the workflow file exists on the
  default branch, or after the workflow has run once. Until then,
  `gh workflow run` answers that it cannot find the workflow.

Watch the run and get the results:

```sh
gh run list --workflow group-verify.yml --limit 5
gh run watch <run-id>
gh run download <run-id> --name group-verify-summary
```

## Scope

The `scope` input selects the jobs and the revert checks of the run.

| Input | Values | Effect |
|---|---|---|
| `scope` | `changed` (default), `full` | `changed` runs the jobs that read a changed path and the revert checks of a changed file or entry. `full` runs every job and every revert check. |
| `since` | a commit id, a branch name, or empty (default) | The start of the change. Empty means the merge base of the tested commit and `origin/0.11.0`. A branch name is read as a branch of the repository. |

When to use each scope:

- Use `scope=changed` for each change and for each fix round. For a fix
  round, set `since` to the commit of the last green run of that branch.
- Use `scope=full` at a phase exit and before a release.

The `resolve` job reads the changed paths: `git diff --name-only` between the
merge base of `since` and the tested commit. It fails when `since` does not
resolve to a commit. `group_verify.py scope` maps the paths to jobs with the
first rule below that matches a path. A job in scope also starts the jobs that
it needs. The `summary` lists every job that is out of scope as
`out of scope`, and prints the scope, the base commit and the count of
changed paths. A job that is out of scope is not a failure. A job that is in
scope and is skipped fails the run.

| Changed path | Jobs in scope |
|---|---|
| `ci/revert-checks.toml`, `ci/revert-checks-merged.toml` | none (the revert-check plan reads them) |
| `core/`, `Cargo.toml`, `Cargo.lock`, `rust-toolchain`, `rust-toolchain.toml`, any other path under `.github/` or `ci/` | every job below |
| `clients/rust/` | `static-checks`, `rust-client`, `rust-e2e`, `crossclient` |
| `clients/python/bridge/`, `clients/python/codegen/` | `static-checks`, `rust-core`, `python-wheel`, `python`, `crossclient`, `fault-unit` |
| `clients/python/` (other paths) | `static-checks`, `python-wheel`, `python`, `crossclient`, `fault-unit` |
| `clients/typescript/bridge/`, `clients/typescript/codegen/` | `static-checks`, `rust-core`, `typescript-unit`, `typescript-addon`, `typescript-native`, `crossclient` |
| `clients/typescript/` (other paths) | `static-checks`, `typescript-unit`, `typescript-addon`, `typescript-native`, `crossclient` |
| `crossclient/` | `crossclient` |
| `faults/` | `fault-unit` |
| `website/src/content/docs/rust/` | `docs-website`, `static-checks`, `python` |
| `website/src/content/docs/typescript/` | `docs-website`, `typescript-unit`, `python` |
| `website/src/content/docs/` (other pages) | `docs-website`, `python` |
| `website/` (other paths) | `docs-website` |
| `tools/`, `rustfmt.toml`, `clippy.toml` | `static-checks` |
| `CHANGELOG.md`, `CONTRIBUTING.md`, `README.md`, `LICENSE`, `.gitignore` | `docs-website` |
| any other path | every job below; the `resolve` job prints the path |

"Every job below" is `static-checks`, `rust-core`, `rust-client`, `rust-e2e`,
`python-wheel`, `python`, `typescript-unit`, `typescript-addon`,
`typescript-native`, `crossclient`, `docs-website` and `fault-unit`.

The jobs that a job needs:

| Job | Also starts |
|---|---|
| `python` | `python-wheel` |
| `typescript-unit` | `typescript-addon` |
| `typescript-native` | `typescript-addon` |
| `crossclient` | `python-wheel`, `typescript-addon` |
| `fault-unit` | `python-wheel` |

Reasons for the rules that the table does not show:

- The bridge crates and the generators of the clients are members of the
  Cargo workspace. `static-checks` builds all of them, and `rust-core` tests
  `perennial-python` and both generators.
- The Python extractor reads the `python` blocks of every docs page. The Rust
  docs check reads `website/src/content/docs/rust/` and the Rust skill files.
  The TypeScript docs check reads `website/src/content/docs/typescript/` and
  the TypeScript skill files.
- A run with `fault_rows` also starts `python-wheel`, which the `fault` jobs
  install. A run with `only_faults` starts only `python-wheel` and
  `fault-unit`, and ignores the paths.
- The `revert-plan` job always runs, unless `only_faults` is set.

The revert checks follow their own rule. With `scope=changed`, every check is
in scope when a changed path is under `.github/` or `ci/` (other than
`ci/revert-checks.toml` and `ci/revert-checks-merged.toml`), because such a
change can change how a check runs. Otherwise a check is in scope when its
`file` is a changed path, or when its entry is new or differs from the entry
with the same `id` in `ci/revert-checks.toml` at the base. A check whose test
changed but whose `file` did not is out of scope; the `scope=full` run of a
milestone runs it. A
base without the file has no entry, so every check is in scope. With
`scope=full`, every check is in scope. A run of `scope=changed` plans only
the checks in scope. The `summary` gate checks only those checks.

## Jobs

| Job | What it runs |
|---|---|
| `static-checks` | `cargo fmt --all --check`, the check of the generated files of the Rust client, `cargo check --workspace --tests`, `cargo clippy --workspace --all-targets` with the core features none, `web` and `web,metrics-endpoint` and `-D warnings`, the same lint of the three shipped packages without the test features, the Rust docs code blocks (`clients/rust/tests/docs-check`), the client feature checks, both codegen drift checks, the contract check and the tests of its tool |
| `rust-core` | the core (`--features web`), its derives, `perennial-python`, both generators; PostgreSQL 16 |
| `rust-client` | `perennial-derive`, the client with default features and with both database drivers, the test crates of the client outside the workspace (standard programs, acme-billing, held-out programs); PostgreSQL 16 |
| `rust-e2e` | `perennial-test-worker`, `perennial-test-support`; PostgreSQL 16. The tests of a worker behind a transaction pooler run on the PgBouncer fixture |
| `python-wheel` | the dev wheel with `perennial._core` |
| `python` | pyright (clean paths and the docs blocks), unit, integration and extension tests; PostgreSQL 16 |
| `typescript-unit` | `clients/typescript/ci/unit.sh` on Node 26 and Bun 1.4, which includes the TypeScript docs check |
| `typescript-addon` | the dev addon and the check of its declarations |
| `typescript-native` | the native tests on Bun and on Node; PostgreSQL 18 |
| `crossclient` | the harness unit tests, the dual-run snapshot tests, and the parity runs of Python, Rust and TypeScript; PostgreSQL 16 |
| `docs-website` | the contrast gate, the link-check tests and `bun run build` (includes `metric-reference.mjs --check`) |
| `revert-plan`, `revert-1` .. `revert-4` | the revert checks in scope (below) |
| `fault-unit` | on every run of `scope=full`, and when a path in its scope row changed, against the dev wheel: the fault-harness and runner unit tests (`faults/tests_unit/`, `faults/tier1/tests_unit/`, `faults/tier2/tests_unit/` when `faults/tier2` exists, `.github/scripts/test_group_verify.py`), `pytest --collect-only` of `faults/tier1/tests` and `faults/tier2/tests` (imports every row module), and `faults/run --resolve-only` |
| `fault-plan`, `rust-fault-worker`, `fault` | the fault rows that `fault_rows` selects (below); skipped when `fault_rows` is empty |
| `summary` | one table of every job, its steps that did not pass, every revert check and every fault row; fails the run on a gate (below) |

A check step that fails does not stop the other check steps of its job.
Each job uploads its step logs as the artifact `group-verify-<job>`.

## Fault rows

Set `fault_rows` to run fault rows of `faults/tier1` and `faults/tier2`
against the tested commit:

```sh
gh workflow run group-verify.yml --ref 0.11.0 \
  -f ref=integration/group-N \
  -f fault_rows=all \
  -f fault_profile=default-bounds \
  -f only_faults=true
```

| Input | Values | Effect |
|---|---|---|
| `fault_rows` | empty (default), `all`, `tier1`, `tier2`, or tokens joined by `,` or ` or ` | Selects the test functions to run. Empty runs no fault row. |
| `fault_profile` | `fast` (default), `default-bounds`, `both` | The timing profile of the rows. `both` runs each selected file once per profile. |
| `only_faults` | `false` (default), `true` | Skips the suites and the revert checks. Needs a non-empty `fault_rows`. |

A token of `fault_rows` selects:

- `l5`, `L05`, `l39b`: every row of that number (`l1` selects `L1-lock`, not `L10`).
- `L1-lock`: that row. `L37-rust`: every row whose id starts with `L37-rust-`.
- `test_l10_poison_task`, `l10_poison_task`, `test_l10_poison_task.py`, a file
  path, or a pytest node id: that function or file.

A token that selects no test fails `fault-plan`. A value with no token (for
example `,`) fails `fault-plan`. `fault_rows` takes tokens, not a pytest `-k`
expression: `and`, `not` and parentheses are not read.

`fault-plan` makes one `fault` job for each selected file and profile, at
most 16 at the same time. A job runs the selected functions of its file with
pytest in the Compose stack of the tier, and uploads
`group-verify-fault-<profile>-<file>` (`report.json`, `report.md`, `logs/`).
`rust-fault-worker` and `typescript-addon` run only when a selected row needs
the Rust or the TypeScript worker (the `client` of its manifest entry). Each
job has 60 minutes.

### The fault judge

After pytest, each `fault` job judges its `report.json`
(`group_verify.py fault-judge`). The `summary` job judges every planned job
again from its artifact. A job passes only when all of these are true:

1. `report.json` exists and parses: each row has a known verdict, AMBER cites
   a doc limit, GREEN, AMBER and RED name a fault proof, and
   `metrics.verdict_reason` is a string or null.
2. Its `profile` is the profile of the job and its `git_sha` is the tested
   commit.
3. It holds every row of the `fault_row` markers of the selected functions,
   and no other row. A missing row is NO_RESULT.
4. Each row passes:

| Verdict | Result |
|---|---|
| `GREEN` | pass |
| `AMBER`, the row's manifest entries state `amber_allowed = true`, and the row cites their `doc_limit_ref` | pass |
| `AMBER` in any other case | fail (`AMBER_NOT_ALLOWED`, `AMBER_LIMIT_MISMATCH`) |
| `INCONCLUSIVE` on `fast`, the row's manifest entries require `profile=default-bounds`, and its `metrics.verdict_reason` is one of their `fast_inconclusive_reasons` | pass |
| `INCONCLUSIVE` on `fast` on such a row with another verdict reason or none | fail (`INCONCLUSIVE_UNDECLARED_REASON`) |
| `INCONCLUSIVE` in any other case | fail |
| `RED`, `SETUP_FAILED`, `NOT_EXERCISED` | fail |
| a passing verdict with `invariants_ok` false | fail |

The rows that require `profile=default-bounds` are those that `fast` cannot
prove. Each such harness row lists in `fast_inconclusive_reasons` the
verdict reasons of its verdict code that name the profile limit;
`faults/manifest.toml` states the limit above each `requires` line. An
operational INCONCLUSIVE on `fast` (a fault that was not proven, a harness
error, an external kill) has another reason and fails. A row whose AMBER
passes states `amber_allowed = true` and the `doc_limit_ref` that its
verdict code cites. Entries of one row id must agree on the requirement, the
reasons, the AMBER limit and the client, or `fault-plan` fails.

### Exit run

Run every row on both profiles from one dispatch, with no other run of the
workflow at the same time:

```sh
gh workflow run group-verify.yml --ref 0.11.0 \
  -f ref=<exit commit> \
  -f fault_rows=all \
  -f fault_profile=both \
  -f only_faults=true
```

The summary shows one fault table per profile. The run fails when the judge
fails a job of either profile. The account runs at most 20 jobs at the same
time. A full run with fault rows asks for about 13 suite jobs, 16 revert jobs,
16 fault jobs and `fault-unit`. Jobs above the limit wait in the queue; they
do not fail. A second run at the same time makes all of them wait longer.

## Evidence

Set `evidence` to run the proofs that `spec/model/guarantees.toml` claims, against the release build of the tested commit:

```sh
gh workflow run group-verify.yml --ref 0.11.0 -f ref=<commit> -f since=<commit> -f evidence=all
```

`since` with the tested commit itself selects no suite, so the run has only the evidence. For a trial, `evidence` takes
names joined by `,`: a fault row (`L2`), a requirement of the manifest (`pgbouncer`), or a part of the id of a test.

`evidence.yml` plans one job for each file of fault rows and for each group of tests (`.github/scripts/evidence_plan.py`).
A job is red when one of its proofs has no passed result. The job `page` joins the reports and uploads `results.json` and
`guarantees.md` as the artifact `evidence-page`. The run writes nothing to the repository. `summary` does not read the
evidence.

A release tag needs evidence of its own commit, or of an earlier one that still holds. Before the tag, ask:

```bash
git show <proven>:.github/scripts/evidence_still_holds.py | python3 -I - <proven> <commit to tag> --run <id of the evidence run>
```

Every file of the repository is an input of every proof, except the files of a part with `read_by_no_proof` in
`scripts/repository_graph.toml`. So a later commit may change the text of a docs page, and not a line of code. The program and
the graph come from the proven commit, so a later commit cannot widen the rule for itself. Exit 1 names each input that changed:
then run the evidence again on the new commit.

## The summary gate

The `summary` job fails when the run has one of these:

- a job that ended `failure` or `cancelled`;
- a skipped job that the run requires: `resolve` always; every job that the
  scope selects (`python-wheel` and `fault-unit` when `only_faults`);
  `revert-plan` unless `only_faults`, and `revert-N` for each part that the
  plan fills; `fault-plan` and
  `fault` when `fault_rows` is set, with `rust-fault-worker` and
  `typescript-addon` when a selected row needs them;
- a revert check that is not CAUGHT;
- a fault job that the judge fails.

## The crate of a command

A command of `ci/revert-checks.toml` that runs unit tests of the core names their crate with
`-p <package>`. `core/tests/fixtures/crates.toml` is the list of the crates of the core. `.github/scripts/test_core_crates.py`
fails when a command names a crate that is not in the list, a feature that the crate does not have, or a test that it does not
have. `scripts/move_core_module.py` writes the new crate into the commands when a module moves.

## Revert checks: `ci/revert-checks.toml`

The integration branch holds the file, with the entries of its group only.
After a group merges, its entries move to `ci/revert-checks-merged.toml`,
which no job reads. A GitHub Actions matrix runs at most 256 jobs. The plan
step splits the entries, in file order, into four parts of at most 256 entries
(the earlier parts full first), and refuses a file with more than 1024 entries.
Each `[[check]]` entry is one mutation and one command. Each of the jobs
`revert-1` .. `revert-4` runs `group-verify-revert.yml` for one part, with one
matrix job for each entry and at most 16 at the same time. The parts run one
after another. A part without entries is skipped:

1. The `find` text must occur in `file` exactly once. Zero or two or more
   matches make the entry fail.
2. The command runs on the unchanged tree and must pass.
3. The job writes the mutation, runs the command again, and writes the file
   back.
4. The entry passes only when the second run fails.

| Key | Type | Rule |
|---|---|---|
| `id` | string | unique; `[a-z0-9][a-z0-9_-]{0,62}` |
| `file` | string | a path inside the repository, from its root |
| `find` | string | literal text, not empty, exactly one match |
| `replace` | string | literal text, different from `find`; may be empty (a deletion) |
| `command` | string | a bash command, run from the repository root with `-euo pipefail` |
| `expect` | string | `"fail"` (the only accepted value) |
| `timeout_minutes` | integer | optional; 1 to 60, default 40; applies to each of the two runs |
| `env` | table | optional; at most 16 string variables for the command; `PERENNIAL_TEST_DATABASE_PREFIX` must match `[a-z][a-z0-9_]{0,22}_` (at most 24 bytes) |

Example entry:

```toml
[[check]]
id = "one-direct-item-ends-in-the-early-branch-of-the-end-function"
file = "core/store/baseline/0004_task_functions.sql"
find = "    IF v_n = 1"
replace = "    IF false AND v_n = 1"
command = "cargo test -p perennial-core --lib -- sql_tests::terminalization_functions::one_direct_item_ends_in_the_early_branch_as_in_a_batch --exact"
expect = "fail"
timeout_minutes = 45
```

Use TOML literal strings (`'...'` or `'''...'''`) for a `find` text that
holds backslashes or quotes. A file with no `[[check]]` entry is valid and
runs no revert check. A missing file fails `revert-plan`; the suites still run.

The job has the Rust toolchain, Python 3.13 with `PYO3_PYTHON`, uv, Node 26,
Bun 1.4, and a PostgreSQL 16 server with `max_connections = 300`.
`PERENNIAL_TEST_DATABASE_URL` points at its `perennial` database, and
`MATURIN_PEP517_ARGS=--profile dev` applies to `uv run`. The command builds
what it needs, for example `bun install --frozen-lockfile` and
`bun run --cwd clients/typescript/bridge build:dev` before a native test.

Outcomes in the summary:

| Outcome | Verdict | Meaning |
|---|---|---|
| `CAUGHT` | pass | the command failed on the mutated tree |
| `SURVIVED` | fail | the command passed on the mutated tree |
| `MUTANT_DID_NOT_COMPILE` | fail | the mutated run printed cargo's `error: could not compile`; use a mutation that compiles |
| `MUTATED_TIMED_OUT` | fail | the mutated run passed its timeout and was killed |
| `BASELINE_FAILED`, `BASELINE_TIMED_OUT` | fail | the command does not pass on the unchanged tree |
| `FIND_NOT_FOUND`, `FIND_AMBIGUOUS` | fail | the `find` text matches zero times, or more than once |
| `MUTATION_FILE_UNREADABLE` | fail | `file` is missing, too large, or not UTF-8 |
| `CHECK_FILE_INVALID` | fail | the entry cannot be read |
| `NO_RESULT` | fail | the job ended without a result (cancelled or timed out) |

The file belongs to one group. When the group merges into the program
branch, the next group replaces the file with its own entries.

The runner is `.github/scripts/group_verify.py`. Its tests, which also check
the job graph of the workflow:
`uvx --with pyyaml pytest .github/scripts/test_group_verify.py`.
