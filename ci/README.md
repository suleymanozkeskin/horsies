# Group verify

`.github/workflows/group-verify.yml` runs the full verification of one
integration branch on GitHub-hosted runners. It has only a
`workflow_dispatch` trigger. No push or pull request starts it.

## Start a run

```sh
gh workflow run group-verify.yml --ref program/durable-execution -f ref=integration/group-N
```

- `-f ref=...` is the branch, tag or commit to verify. The `resolve` job reads
  its commit once, and every other job checks out that commit.
- `--ref` selects the version of the workflow file that runs. The scripts and
  `ci/revert-checks.toml` always come from the tested commit.
- GitHub dispatches a workflow only when the workflow file exists on the
  default branch, or after the workflow has run once. Until then,
  `gh workflow run` answers that it cannot find the workflow.

Watch the run and get the results:

```sh
gh run list --workflow group-verify.yml --limit 5
gh run watch <run-id>
gh run download <run-id> --name group-verify-summary
```

## Jobs

| Job | What it runs |
|---|---|
| `static-checks` | `cargo fmt --all --check`, `cargo check --workspace --tests`, `cargo clippy --workspace --all-targets --all-features -- -D warnings`, the Rust docs code blocks (`horsies-docs-check`), the client feature checks, both codegen drift checks, the contract check and the tests of its tool |
| `rust-core` | the core (`--features web`), its derives, `horsies-python`, both generators; PostgreSQL 16 |
| `rust-client` | the examples, `horsies-macros` with its compile tests, the client with default and with every feature; PostgreSQL 16 |
| `rust-e2e` | `horsies-test-worker`, `horsies-test-support`, `horsies-queue-mismatch-tests`; PostgreSQL 16 |
| `python-wheel` | the dev wheel with `horsies._core` |
| `python` | pyright (clean paths and the docs blocks), unit, integration and extension tests; PostgreSQL 16 |
| `typescript-unit` | `clients/typescript/ci/unit.sh` on Node 26 and Bun 1.4, which includes the TypeScript docs check |
| `typescript-addon` | the dev addon and the check of its declarations |
| `typescript-native` | the native tests on Bun and on Node; PostgreSQL 18 |
| `crossclient` | the harness unit tests, the dual-run snapshot tests, and the parity runs of Python, Rust and TypeScript; PostgreSQL 16 |
| `docs-website` | the contrast gate, the link-check tests and `bun run build` (includes `metric-reference.mjs --check`) |
| `revert-plan`, `revert` | the revert checks (below) |
| `fault-unit` | fault-harness and runner unit tests (`faults/tests_unit/`, `faults/tier1/tests_unit/`, optional `faults/tier2/tests_unit/`, `.github/scripts/test_group_verify.py`) and `faults/run --resolve-only` against the built dev wheel (runs on every group run) |
| `fault-plan`, `rust-fault-worker`, `fault` | optional parallel fault-injection matrix across Tier 1 and Tier 2 (`fault_rows`, skipped with zero overhead when empty) |
| `summary` | one table of every job, its failed steps, every revert check, and every fault row |

A check step that fails does not stop the other check steps of its job.
Each job uploads its step logs as the artifact `group-verify-<job>`.

## Fault suite dispatch

Pass `fault_rows` to run Tier 1 and/or Tier 2 fault rows in parallel (`max-parallel: 16`)
against the resolved commit on `ubuntu-24.04`:

```sh
gh workflow run group-verify.yml --ref program/durable-execution \
  -f ref=program/durable-execution \
  -f fault_rows=all \
  -f fault_profile=default-bounds \
  -f fault_assert_all_green=true \
  -f only_faults=true
```

- `fault_rows`: empty by default (skips `fault-plan`, `rust-fault-worker`, and live Docker `fault` jobs with zero overhead; `fault-unit` still runs on every group run). Accepts `all`, `tier1`, `tier2`, or comma/`or`-separated row IDs / prefixes / test names (for example `l01,l05`, `l24 or l25`, `L1-lock,L18-immediate`). `fault-plan` resolves each token against `faults/tier1/tests/` and `faults/tier2/tests/`, emits one parallel matrix job per matched test file, and builds `rust-fault-worker` / `typescript-addon` only when selected rows require Rust or TypeScript containers.
- `fault_profile`: `fast` (default) or `default-bounds`.
- `fault_assert_all_green`: fail a fault job if any recorded row verdict is not `GREEN`.
- `only_faults`: skip all standard suites and revert checks (requires a non-empty `fault_rows`).
- Every fault job uploads `group-verify-fault-<id>` (`report.json`, `report.md`, `logs/`), and `summary` renders one combined fault-row table alongside the job and revert tables.

## Revert checks: `ci/revert-checks.toml`

The integration branch holds the file. Each `[[check]]` entry is one mutation
and one command. The `revert` job runs one matrix job for each entry, with at
most 8 at the same time:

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
| `env` | table | optional; at most 16 string variables for the command |

Example entry:

```toml
[[check]]
id = "retry-count-fence"
file = "core/migrations/1018_start_refusal.sql"
find = "AND (p_retry_kind <> 'RETRY' OR t.retry_count = p_expected_retry_count)"
replace = ""
command = "cargo test -p horsies-core --lib -- sql_tests::terminalization_functions::charge_refused_start::"
expect = "fail"
timeout_minutes = 45
```

Use TOML literal strings (`'...'` or `'''...'''`) for a `find` text that
holds backslashes or quotes. A file with no `[[check]]` entry is valid and
runs no revert check. A missing file fails `revert-plan`; the suites still run.

The job has the Rust toolchain, Python 3.13 with `PYO3_PYTHON`, uv, Node 26,
Bun 1.4, and a PostgreSQL 16 server with `max_connections = 300`.
`HORSIES_TEST_DATABASE_URL` points at its `horsies` database, and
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

The runner is `.github/scripts/group_verify.py`. Its tests:
`uvx pytest .github/scripts/test_group_verify.py`.
