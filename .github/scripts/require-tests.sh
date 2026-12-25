# The rule that a run of a Rust test program has tests, for run-core-tests.sh and cargo-test.sh. Source this file.
#
# A Rust test program passes when a name filter matches nothing, so a module with a new name would leave its job green and
# empty.

# Ends the script with an error unless every name filter matches a test and the whole selection has one.
#   require_tests <list command> [arguments of the test program]
# `<list command>` is a function that runs the test program with the arguments it gets.
# A name behind an option that takes a value (`--skip <name>`) is no filter.
require_tests() {
  local list_command="$1" argument value_follows=0
  shift
  local exact=()
  for argument in "$@"; do
    [ "$argument" != "--exact" ] || exact=(--exact)
  done
  for argument in "$@"; do
    if [ "$value_follows" -eq 1 ]; then
      value_follows=0
      continue
    fi
    case "$argument" in
      --skip | --test-threads | --color | --format | --logfile | --shuffle-seed | -Z) value_follows=1 ;;
      -*) ;;
      *) require_a_test "$list_command" "no test has '$argument' in its name" ${exact[@]+"${exact[@]}"} "$argument" ;;
    esac
  done
  require_a_test "$list_command" "the arguments leave no test: $*" "$@"
}

#   require_a_test <list command> <message> [arguments of the test program]
require_a_test() {
  local list_command="$1" message="$2" listed
  shift 2
  listed="$("$list_command" --list "$@")" || { echo "::error::the test program does not list its tests" >&2; exit 1; }
  grep -q ': test$' <<<"$listed" || { echo "::error::$message" >&2; exit 1; }
}
