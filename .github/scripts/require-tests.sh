# The rule that a run of a Rust test program has tests, for run-core-tests.sh and cargo-test.sh. Source this file.
#
# A Rust test program passes when a name filter matches nothing, so a module with a new name would leave its job green and
# empty.

# Ends the script with an error unless every name filter matches a test that runs and the whole selection has one.
#   require_tests <list command> [arguments of the test program]
# `<list command>` is a function that runs the test program with the arguments it gets.
# A name behind an option that takes a value (`--skip <name>`) is no filter.
require_tests() {
  local list_command="$1" argument value_follows=0 runs_ignored=0
  shift
  local exact=()
  for argument in "$@"; do
    case "$argument" in
      --exact) exact=(--exact) ;;
      --ignored | --include-ignored) runs_ignored=1 ;;
    esac
  done
  for argument in "$@"; do
    if [ "$value_follows" -eq 1 ]; then
      value_follows=0
      continue
    fi
    case "$argument" in
      --skip | --test-threads | --color | --format | --logfile | --shuffle-seed | -Z) value_follows=1 ;;
      -*) ;;
      *) require_a_test "$list_command" "no test that runs has '$argument' in its name" ${exact[@]+"${exact[@]}"} "$argument" ;;
    esac
  done
  require_a_test "$list_command" "the arguments leave no test: $*" "$@"
}

# Ends the script with an error unless a test is left that the run does not ignore.
#   require_a_test <list command> <message> [arguments of the test program]
require_a_test() {
  local list_command="$1" message="$2" listed ignored=0
  shift 2
  listed="$(count_of_tests "$list_command" "$@")" || exit 1
  # `--list` names the ignored tests too, and a run without this option leaves them out.
  if [ "$runs_ignored" -eq 0 ]; then
    ignored="$(count_of_tests "$list_command" --ignored "$@")" || exit 1
  fi
  [ "$listed" -gt "$ignored" ] || { echo "::error::$message ($listed listed, $ignored ignored)" >&2; exit 1; }
}

#   count_of_tests <list command> [arguments of the test program]
count_of_tests() {
  local list_command="$1" listed
  shift
  listed="$("$list_command" --list "$@")" || { echo "::error::the test program does not list its tests" >&2; return 1; }
  grep -c ': test$' <<<"$listed" || true
}
