#!/usr/bin/env bash
# Runs every end-to-end test file in its own pytest process.
#
# Discovery is derived from the filesystem: a hand-enumerated file list
# silently stops covering whatever is added next, and the workflow stays
# green when it happens. Each file gets its own process because e2e files
# cannot share one — worker fleets and module state leak across files.
# Worker cleanup runs after every file, passing or failing, so a failed
# file cannot leak live workers into the next one.
#
# Usage: scripts/run_e2e_suite.sh [pytest args...]
#   Every argument is passed through to each per-file pytest invocation
#   (coverage supplies --cov-append and friends this way).
#
# Exit status: nonzero if any file failed; failures are accumulated, not
# fail-fast, so one broken file does not hide the state of the rest.

set -u

E2E_DIR="clients/python/tests/e2e"

cleanup_workers() {
    pkill -TERM -f "horsies worker" 2>/dev/null || true
    sleep 5
}

shopt -s nullglob
discovered=("${E2E_DIR}"/test_*.py)
shopt -u nullglob

if [[ "${#discovered[@]}" -eq 0 ]]; then
    echo "error: no e2e test files discovered under ${E2E_DIR}" >&2
    exit 1
fi

failed=()
ran=0
for file in "${discovered[@]}"; do
    echo "::group::${file}"
    uv run --project clients/python pytest "${file}" "$@"
    status=$?
    cleanup_workers
    echo "::endgroup::"
    if [[ "${status}" -ne 0 ]]; then
        failed+=("${file}")
        echo "FAILED: ${file} (exit ${status})"
    fi
    ran=$((ran + 1))
done

echo "e2e suite: ${ran} files run, ${#failed[@]} failed"
if [[ "${#failed[@]}" -ne 0 ]]; then
    printf 'failed: %s\n' "${failed[@]}"
    exit 1
fi
