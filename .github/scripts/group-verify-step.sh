#!/usr/bin/env bash
# One step of .github/workflows/group-verify.yml, with its log kept.
#
#   group-verify-step.sh <step-id> <command> [<argument>...]
#   group-verify-step.sh <step-id> --skipped <reason>
#
# Runs the command, copies its output to the job log and to
# $RUNNER_TEMP/group-verify/$GITHUB_JOB/<step-id>.log, and appends one line
# "<step-id> TAB pass|fail TAB <exit status> TAB <seconds>" to steps.tsv in the
# same folder. Exits with the exit status of the command. The summary job of
# the workflow reads steps.tsv.
#
# With --skipped, runs nothing, appends "<step-id> TAB skipped TAB <reason>
# TAB 0" and exits 0. The reason holds no tab and no newline.
set -uo pipefail

if [ "$#" -lt 2 ]; then
  echo "::error::usage: group-verify-step.sh <step-id> <command> [<argument>...]" >&2
  exit 2
fi
step_id="$1"
shift
if ! [[ "$step_id" =~ ^[a-z0-9][a-z0-9-]{0,62}$ ]]; then
  echo "::error::group-verify-step.sh: the step id '$step_id' must match ^[a-z0-9][a-z0-9-]{0,62}\$" >&2
  exit 2
fi

log_dir="${RUNNER_TEMP:?RUNNER_TEMP is not set}/group-verify/${GITHUB_JOB:?GITHUB_JOB is not set}"
mkdir -p "$log_dir" || { echo "::error::group-verify-step.sh: cannot create $log_dir" >&2; exit 2; }

if [ "$1" = "--skipped" ]; then
  if [ "$#" -ne 2 ] || [ -z "$2" ] || [[ "$2" == *$'\t'* ]] || [[ "$2" == *$'\n'* ]]; then
    echo "::error::usage: group-verify-step.sh <step-id> --skipped <reason with no tab or newline>" >&2
    exit 2
  fi
  echo "$step_id skipped: $2"
  printf '%s\tskipped\t%s\t0\n' "$step_id" "$2" >> "$log_dir/steps.tsv"
  exit 0
fi

started="$(date +%s)"
"$@" 2>&1 | tee "$log_dir/$step_id.log"
statuses=("${PIPESTATUS[@]}")
status="${statuses[0]}"
if [ "${statuses[1]}" -ne 0 ]; then
  echo "::error::group-verify-step.sh: tee could not write $log_dir/$step_id.log (status ${statuses[1]})" >&2
  [ "$status" -ne 0 ] || status="${statuses[1]}"
fi
seconds=$(( $(date +%s) - started ))

if [ "$status" -eq 0 ]; then verdict=pass; else verdict=fail; fi
printf '%s\t%s\t%s\t%s\n' "$step_id" "$verdict" "$status" "$seconds" >> "$log_dir/steps.tsv"
exit "$status"
