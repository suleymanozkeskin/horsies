#!/usr/bin/env bash
# Runs every end-to-end test file in its own pytest process.
#
# Discovery is derived from the filesystem: a hand-enumerated file list
# silently stops covering whatever is added next, and the workflow stays
# green when it happens. Each file gets its own process because e2e files
# cannot share one — module state leaks across files.
# The script stops no worker: the fixture that starts a worker also stops it,
# and fails the test when a child process of the worker is left. Each test has
# a database of its own, so a worker of a killed pytest serves no later test.
#
# Usage: scripts/run_e2e_suite.sh [--part K/N] [pytest args...]
#   --part K/N, only as the first argument, runs every N-th file from the K-th
#   on, so the N parts run each file once.
#   Every other argument is passed through to each per-file pytest invocation
#   (coverage supplies --cov-append and friends this way).
#
# Exit status: nonzero if any file failed; failures are accumulated, not
# fail-fast, so one broken file does not hide the state of the rest.

set -u

E2E_DIR="clients/python/tests/e2e"

shopt -s nullglob
discovered=("${E2E_DIR}"/test_*.py)
shopt -u nullglob

if [[ "${#discovered[@]}" -eq 0 ]]; then
    echo "error: no e2e test files discovered under ${E2E_DIR}" >&2
    exit 1
fi

part=1
parts=1
if [[ "${1:-}" == "--part" ]]; then
    if ! [[ "${2:-}" =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]] || (( BASH_REMATCH[1] > BASH_REMATCH[2] )); then
        echo "error: --part needs K/N with K from 1 to N, not '${2:-}'" >&2
        exit 2
    fi
    part="${BASH_REMATCH[1]}"
    parts="${BASH_REMATCH[2]}"
    shift 2
fi
if (( part > ${#discovered[@]} )); then
    echo "error: part ${part}/${parts} holds no file" >&2
    exit 1
fi

failed=()
ran=0
for (( index = part - 1; index < ${#discovered[@]}; index += parts )); do
    file="${discovered[index]}"
    echo "::group::${file}"
    uv run --project clients/python pytest "${file}" "$@"
    status=$?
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
