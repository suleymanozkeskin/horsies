#!/usr/bin/env bash
# Runs tsc on each shape test and compares its errors with the `// expect: TSnnnn` markers of the test file.
#
# A negative test passes when tsc refuses the file (exit code not 0), every marked line has an error with the marked
# code (`ANY`: any code), and no error is on an unmarked line or in another file. `fixture` is the control: tsc must
# accept it. `n3` is the dropped-outcome test: tsc has no check for an unused value, so tsc must accept it; the lint
# rule `horsies/no-dropped-result` refuses it (see `../lint/`). The script only runs the type checker.
set -u

cd "$(dirname "$0")" || exit 2
TSC=../../../typescript/node_modules/.bin/tsc
overall=0

run_accepted() {
  local name=$1 file=$2 why=$3 output exit_code
  output=$("$TSC" -p "tsconfig.$name.json" --pretty false 2>&1)
  exit_code=$?
  if [ "$exit_code" -eq 0 ]; then
    printf '%-8s %-30s tsc exit %d  ACCEPTED (%s)\n' "$name" "$file" "$exit_code" "$why"
  else
    printf '%-8s %-30s tsc exit %d  REFUSED: must type-check (%s)\n%s\n' "$name" "$file" "$exit_code" "$why" "$output"
    overall=1
  fi
}

run_negative() {
  local name=$1 file output exit_code expected reported missing unexpected verdict
  file=$(printf '%s\n' "$name"-*.ts)
  output=$("$TSC" -p "tsconfig.$name.json" --pretty false 2>&1)
  exit_code=$?

  # "line code" pairs that the file expects (a marker can name several codes: `// expect: TS1360 TS2739`).
  expected=$(grep -n '// expect: ' "$file" | sed -E 's/^([0-9]+):.*\/\/ expect: ((TS[0-9]+|ANY)( (TS[0-9]+|ANY))*).*$/\1 \2/' |
    awk '{ for (i = 2; i <= NF; i++) print $1, $i }' | sort -u)
  # "file line code" triples that tsc reported (first line of each diagnostic).
  reported=$(printf '%s\n' "$output" | grep -E '^[^ ].*\([0-9]+,[0-9]+\): error TS[0-9]+' |
    sed -E 's/^(.*)\(([0-9]+),[0-9]+\): error (TS[0-9]+).*$/\1 \2 \3/' | sort -u)

  missing=""
  while read -r line code; do
    [ -z "$line" ] && continue
    if [ "$code" = "ANY" ]; then
      printf '%s\n' "$reported" | grep -qE "^$file $line TS[0-9]+$" || missing="$missing $line:$code"
    else
      printf '%s\n' "$reported" | grep -qx "$file $line $code" || missing="$missing $line:$code"
    fi
  done <<<"$expected"

  unexpected=""
  while read -r rfile rline rcode; do
    [ -z "$rfile" ] && continue
    if [ "$rfile" != "$file" ]; then
      unexpected="$unexpected $rfile:$rline:$rcode"
      continue
    fi
    printf '%s\n' "$expected" | grep -qE "^$rline ($rcode|ANY)$" || unexpected="$unexpected $rline:$rcode"
  done <<<"$reported"

  if [ "$exit_code" -eq 0 ]; then
    verdict="NOT REFUSED: tsc accepted the file"
    overall=1
  elif [ -z "$missing" ] && [ -z "$unexpected" ]; then
    verdict="REFUSED as expected"
  else
    verdict="REFUSED, but not as expected (missing:${missing:- none}; unexpected:${unexpected:- none})"
    overall=1
  fi
  printf '%-8s %-30s tsc exit %d  %s\n' "$name" "$file" "$exit_code" "$verdict"
  printf '%s\n' "$output" | sed 's/^/           | /'
}

run_accepted fixture fixture.ts "the control"
run_accepted n3 "$(printf '%s\n' n3-*.ts)" "tsc has no unused-value check; the lint rule refuses it"
for name in n1 n2 n4 n5 n6 n7 n8; do
  run_negative "$name"
done
exit "$overall"
