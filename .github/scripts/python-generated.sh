#!/usr/bin/env bash
# Runs one part of clients/python/tests/e2e/generated: the tests of the generator, and the generated cases of the landing set
# in the Python client.
#   python-generated.sh <part> <parts>       for example 1 2
#
# A part has several pytest processes at the same time, each with one shard of all tests (--test-shard) and a database
# prefix of its own. The shards of all parts run each test once. The output of a process is printed when it has ended.
#
# Needs: HORSIES_TEST_DATABASE_URL, and the Python environment of clients/python with horsies installed.
# Exit status: nonzero if a process is red or runs no test.
set -euo pipefail

[ "$#" -eq 2 ] && [ "$1" -ge 1 ] && [ "$1" -le "$2" ] || { echo "usage: python-generated.sh <part> <parts>" >&2; exit 2; }
part="$1"
parts="$2"
: "${HORSIES_TEST_DATABASE_URL:?the URL of the test server}"
cd "$(dirname "${BASH_SOURCE[0]}")/../../clients/python"

# Engine tuning, for a runner with four cores: the number of FILES_AT_ONCE in scripts/run_scenarios.py, because the live cases
# start worker processes and check times too. Another number changes the time of a part and no result.
readonly processes=2
count=$((parts * processes))
logs="$(mktemp -d)"
trap 'rm -r "$logs"' EXIT

running=()
for ((process = 0; process < processes; process++)); do
  shard=$(((part - 1) * processes + process))
  # Two digits: `_` stands for any character in the LIKE pattern of a prefix, so one prefix must not begin another one.
  HORSIES_TEST_DATABASE_PREFIX="$(printf 'horsies_gen%02d_' "$shard")" \
    .venv/bin/python -m pytest -v --tb=short -p no:cacheprovider tests/e2e/generated \
    --gen-set landing --test-shard "$shard/$count" >"$logs/$shard" 2>&1 &
  running+=("$shard:$!")
done

red=0
for entry in "${running[@]}"; do
  shard="${entry%%:*}"
  status=0
  # pytest ends with 5 when it ran no test, so an empty shard is red too.
  wait "${entry##*:}" || status=$?
  echo "::group::shard $shard/$count (exit $status)"
  cat "$logs/$shard"
  echo "::endgroup::"
  tail -1 "$logs/$shard"
  if [ "$status" -ne 0 ]; then
    echo "::error::the shard $shard/$count of the generated tests is red (exit $status)"
    red=1
  fi
done
exit "$red"
