#!/usr/bin/env bash
# Runs clients/python/tests/e2e/generated: the tests of the generator, and the generated cases of the landing set in the
# Python client.
#
# Several pytest processes run at the same time, each with one shard of all tests (--test-shard) and a database prefix of its
# own. The shards run each test once. The output of a process is printed when it has ended.
#
# Needs: PERENNIAL_TEST_DATABASE_URL, and the Python environment of clients/python with Perennial installed.
# Exit status: nonzero if a process is red or runs no test.
set -euo pipefail
: "${PERENNIAL_TEST_DATABASE_URL:?the URL of the test server}"
cd "$(dirname "${BASH_SOURCE[0]}")/../../clients/python"

# Engine tuning, for a runner with four cores. The same 186 tests took 342 s with two processes and 254 s with four, on four
# cores and a server beside them, with no more work in all. Another number changes the time and no result.
readonly processes=4
logs="$(mktemp -d)"
trap 'rm -r "$logs"' EXIT

running=()
for ((shard = 0; shard < processes; shard++)); do
  # Two digits: `_` stands for any character in the LIKE pattern of a prefix, so one prefix must not begin another one.
  PERENNIAL_TEST_DATABASE_PREFIX="$(printf 'perennial_gen%02d_' "$shard")" \
    .venv/bin/python -m pytest -v --tb=short -p no:cacheprovider tests/e2e/generated \
    --gen-set landing --test-shard "$shard/$processes" >"$logs/$shard" 2>&1 &
  running+=("$shard:$!")
done

red=0
for entry in "${running[@]}"; do
  shard="${entry%%:*}"
  status=0
  # pytest ends with 5 when it ran no test, so an empty shard is red too.
  wait "${entry##*:}" || status=$?
  echo "::group::shard $shard/$processes (exit $status)"
  cat "$logs/$shard"
  echo "::endgroup::"
  tail -1 "$logs/$shard"
  if [ "$status" -ne 0 ]; then
    echo "::error::the shard $shard/$processes of the generated tests is red (exit $status)"
    red=1
  fi
done
exit "$red"
