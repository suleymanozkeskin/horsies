#!/usr/bin/env bash
# Runs the integration tests of the Python client, several files at a time, each file in a pytest process of its own.
#
# A process drops the idle databases of its prefix when it starts, so each file has a database prefix of its own.
# The output of a file is printed when the file has ended: a red one in full, a green one as its last line.
#
# Needs: PERENNIAL_TEST_DATABASE_URL, and the Python environment of clients/python with Perennial installed.
# Environment: PYTHON_INTEGRATION_PROCESSES, the number of files at a time; the number of processors without it.
# Exit status: nonzero if a file is red or runs no test, or if there is no file.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
: "${PERENNIAL_TEST_DATABASE_URL:?the URL of the test server}"

files=(clients/python/tests/integration/test_*.py)
if [ ! -f "${files[0]}" ]; then
  echo "::error::there is no integration test file" >&2
  exit 1
fi

run_file() {
  local file="$1" number="$2" output status=0
  output="$(mktemp)"
  PERENNIAL_TEST_DATABASE_PREFIX="perennial_test_i${number}_" \
    clients/python/.venv/bin/python -m pytest "$file" -v --tb=short -p no:cacheprovider >"$output" 2>&1 || status=$?
  # pytest ends with 5 when it found no test, so that file is red too.
  if [ "$status" -eq 0 ]; then
    echo "ok    $file: $(tail -1 "$output" | tr -d '=')"
  else
    # One write, so the output of two files does not mix.
    printf '%s\n' "::group::RED $file (exit $status)
$(cat "$output")
::endgroup::
::error file=$file::the file is red (exit $status)"
  fi
  rm -f "$output"
  return "$status"
}
export -f run_file

number=0
for file in "${files[@]}"; do
  number=$((number + 1))
  printf '%s\0%s\0' "$file" "$number"
done | xargs -0 -n 2 -P "${PYTHON_INTEGRATION_PROCESSES:-$(getconf _NPROCESSORS_ONLN)}" bash -c 'run_file "$1" "$2" || exit 1' _
echo "${#files[@]} files are green"
