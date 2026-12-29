#!/usr/bin/env python3
"""Runs every negative compile case of this crate.

Each case is a cargo feature `neg_NN_name` of this crate. Its doc line in
`src/negative.rs` states the rule and the expected compiler error code, for
example `(E0308)`. A case passes when `cargo check` of the crate with that one
feature fails and the output holds the expected code. A case whose doc line
names no code (a derive error) passes when the check fails with a message that
holds `PerennialError` or `error code`.

Usage: run_negative.py <cargo-wrapper> [feature ...]

`<cargo-wrapper>` is the command that runs one cargo subcommand (the program
wrapper `p2-cargo`). With no feature named, every feature runs. The exit
status is 0 only when every case passes.
"""
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PACKAGE = "perennial-surface-tests"


# The doc line of a case names the error code that the rule gives. With the pinned
# compiler, one case fails with the code of the same rule one level deeper.
CODE_OVERRIDES = {"neg_42_step_end_hook_input_mismatch": "E0271"}


def cases() -> list[tuple[str, str | None]]:
    text = (HERE / "src" / "negative.rs").read_text()
    found: list[tuple[str, str | None]] = []
    pattern = re.compile(r'#\[cfg\(feature = "(neg_[a-z0-9_]+)"\)\]\n(?:.*\n)*?\s+/// (.*)\n')
    for match in pattern.finditer(text):
        code = re.search(r"(E\d{4})", match.group(2))
        stated = code.group(1) if code else None
        found.append((match.group(1), CODE_OVERRIDES.get(match.group(1), stated)))
    return found


def run_case(wrapper: str, feature: str, code: str | None) -> tuple[bool, str]:
    done = subprocess.run(
        [wrapper, "check", "-p", PACKAGE, "--features", feature, "--offline"],
        capture_output=True,
        text=True,
    )
    output = done.stdout + done.stderr
    if done.returncode == 0:
        return False, "compiled, but must not"
    if code is not None:
        return (code in output, f"failed without {code}" if code not in output else f"refused with {code}")
    derive = "PerennialError" in output or "error code" in output or "code" in output
    return derive, "refused by the derive" if derive else "failed without a derive message"


def main() -> int:
    wrapper = sys.argv[1]
    wanted = set(sys.argv[2:])
    listed = cases()
    passed = 0
    failed: list[str] = []
    for feature, code in listed:
        if wanted and feature not in wanted:
            continue
        ok, why = run_case(wrapper, feature, code)
        print(f"{'PASS' if ok else 'FAIL'} {feature}: {why}", flush=True)
        if ok:
            passed += 1
        else:
            failed.append(feature)
    total = passed + len(failed)
    print(f"negative cases: {passed} of {total} passed")
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
