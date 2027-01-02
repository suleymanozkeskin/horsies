"""Generate perennial/src/mirror.rs: the pairing of each client enum with its core twin (same member names), and the
public sets of built-in codes, read from the core.

Each pairing is two exhaustive matches, so a member that one side lacks does not compile. Where one side lists members
that the other side lacks, the match from that side answers an `Option`, with `None` for those members by name and no
wildcard arm. A match with no such member answers the twin itself: when its side gets a member of its own, the callers
do not compile until they judge it.

Usage: python3 -I scripts/gen_mirror.py [--check]   (run from clients/rust)
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # `python3 -I` does not put the script folder on the path
from rustfmt_text import formatted  # noqa: E402

RUST_DIR = Path(__file__).resolve().parent.parent
REPOSITORY = RUST_DIR.parent.parent
SOURCE = RUST_DIR / "perennial" / "src"
TARGET = SOURCE / "mirror.rs"
CORE_REFUSAL_CODE = REPOSITORY / "core/model/src/refusal/code.rs"
CORE_CLOSED_CODES = REPOSITORY / "core/model/src/catalog/closed_codes.rs"

# (client enum, core path)
PAIRS = (
    ("TransientCode", "perennial_core::catalog::TransientCode"),
    ("DeployCode", "perennial_core::catalog::DeployCode"),
    ("InvalidCallCode", "perennial_core::catalog::InvalidCallCode"),
    ("BuiltInCode", "perennial_core::catalog::BuiltInCode"),
    ("WorkflowFailureCause", "perennial_core::catalog::WorkflowFailureCause"),
    ("CancelCause", "perennial_core::catalog::CancelCause"),
    ("DeadlineCause", "perennial_core::catalog::DeadlineCause"),
    ("QuarantineReason", "perennial_core::catalog::QuarantineReason"),
    ("TaskRunStateCode", "perennial_core::catalog::TaskRunStateCode"),
    ("WorkflowRunStateCode", "perennial_core::catalog::WorkflowRunStateCode"),
    ("RunEndKind", "perennial_core::catalog::RunEndKind"),
    ("ChildProcessExitKind", "perennial_core::catalog::ChildProcessExitKind"),
    ("PauseReason", "perennial_core::catalog::PauseReason"),
    ("LimitPlace", "perennial_core::catalog::LimitPlace"),
    ("WorkflowCommand", "perennial_core::catalog::WorkflowCommand"),
    ("CallName", "perennial_core::operations::CallName"),
    ("CheckSeverity", "perennial_core::check::CheckSeverity"),
    ("RetryCondition", "perennial_core::catalog::RetryCondition"),
    ("CheckProblemCode", "perennial_core::check::CheckProblemCode"),
)
# (the set, its documentation in the client)
CODE_SETS = (
    ("PROCESS_LOSS_CODES", "The codes of an attempt that a process loss ended and that the attempt did not cause."),
    (
        "TIMEOUT_CODES",
        "The codes of an attempt that ran longer than its timeout: `TASK_TIMEOUT`, or `TASK_STUCK` when its body did not stop.\n"
        "/// A retry policy that names only `TASK_TIMEOUT` does not retry a stuck attempt.",
    ),
)
CHECK_PROBLEM = ("CheckProblemCode", "perennial_core::check::CheckProblemCode")
REASON_CODE = ("ReasonCode", "perennial_core::refusal::RefusalCode")


def snake(name: str) -> str:
    return name[0].lower() + re.sub(r"(?<!^)([A-Z])", lambda m: "_" + m.group(1).lower(), name[1:])


def variants_in(text: str, name: str) -> list[str]:
    match = re.search(r"pub enum %s \{(.*?)\n\}" % name, text, re.S)
    if not match:
        raise SystemExit(f"no enum {name}")
    body = re.sub(r"///.*", "", match.group(1))
    return re.findall(r"^\s*([A-Z][A-Za-z0-9]*)\s*,", body, re.M)


def core_source_files() -> list[Path]:
    """The Rust files of each crate of the core, in the order of core/tests/fixtures/crates.toml."""
    crates = tomllib.loads((REPOSITORY / "core/tests/fixtures/crates.toml").read_text(encoding="utf-8"))["crate"]
    return [path for crate in crates for path in sorted((REPOSITORY / crate["folder"] / "src").rglob("*.rs"))]


def core_variants(core_path: str) -> list[str]:
    """The members of the core enum at `core_path` (`perennial_core::catalog::TransientCode`), read from the core source."""
    module, name = core_path.split("::")[1], core_path.rsplit("::", 1)[1]
    found = {path: text for path in core_source_files() if re.search(r"pub enum %s \{" % name, text := path.read_text())}
    # Two modules can each have an enum of this name: the one below the named module is meant.
    below = [path for path in found if f"/src/{module}/" in path.as_posix() or path.as_posix().endswith(f"/src/{module}.rs")]
    match below or list(found):
        case [one]:
            return variants_in(found[one], name)
        case []:
            raise SystemExit(f"no core enum {name}")
        case several:
            raise SystemExit(f"{core_path}: more than one core enum {name}: {[path.as_posix() for path in several]}")


def core_code_set(name: str) -> list[str]:
    """The members of the set `name` of built-in codes, read from the core source."""
    match = re.search(r"pub const %s: \[BuiltInCode; (\d+)\] =\s*\[(.*?)\];" % name, CORE_CLOSED_CODES.read_text(), re.S)
    if not match:
        raise SystemExit(f"no core code set {name}")
    members = re.findall(r"BuiltInCode::([A-Za-z0-9]+)", match.group(2))
    if len(members) != int(match.group(1)):
        raise SystemExit(f"{name}: read {len(members)} of {match.group(1)} members")
    return members


def one_way(function: str, none_means: str, source: str, target: str, members: list[str], listed: list[str]) -> str:
    """The match `function` from each of `members` of the enum `source` to its twin in the enum `target`, which lists
    the names `listed`. `none_means` is the comment of a match that answers `None` for a member with no twin."""
    if set(members) <= set(listed):
        arms = "\n".join(f"        {source}::{v} => {target}::{v}," for v in members)
        return f"pub(crate) fn {function}(value: {source}) -> {target} {{\n    match value {{\n{arms}\n    }}\n}}\n"
    arms = "\n".join(f"        {source}::{v} => " + (f"Some({target}::{v})," if v in listed else "None,") for v in members)
    return (
        f"/// {none_means}\n"
        f"pub(crate) fn {function}(value: {source}) -> Option<{target}> {{\n    match value {{\n{arms}\n    }}\n}}\n"
    )


def render() -> str:
    text = "\n".join(p.read_text() for p in sorted(SOURCE.glob("*.rs")) if p.name != "mirror.rs")
    out = [
        "//! Generated by `scripts/gen_mirror.py`: each client enum paired with its core twin (same member names), and the public",
        "//! sets of built-in codes.",
        "//! Each pairing is two exhaustive matches: a member that one side lacks does not compile.",
        "",
        "use crate::*;",
        "",
    ]
    for name, documentation in CODE_SETS:
        members = ", ".join(f"BuiltInCode::{member}" for member in core_code_set(name))
        out.append(f"/// {documentation}\npub const {name}: &[BuiltInCode] = &[{members}];\n")
    for client, core in PAIRS:
        names = variants_in(text, client)
        core_names = core_variants(core)
        core_members = names if set(names) == set(core_names) else core_names  # equal sets: the order of the client
        out.append(
            one_way(f"{snake(client)}_to_core", "`None` for a member that the core does not list yet.", client, core, names, core_names)
        )
        out.append(
            one_way(
                f"{snake(client)}_of_core", "`None` for a member of the core that the client does not list.", core, client, core_members, names
            )
        )
    client, core = REASON_CODE
    client_names = variants_in(text, client)
    core_names = variants_in(CORE_REFUSAL_CODE.read_text(), "RefusalCode")
    arms_to = [f"        {client}::{v} => Some({core}::{v})," if v in core_names else f"        {client}::{v} => None," for v in client_names]
    arms_from = [f"        {core}::{v} => Some({client}::{v})," if v in client_names else f"        {core}::{v} => None," for v in core_names]
    out.append(
        "/// The core code of a reason code. `None` for a code that the core does not give (a code of the API model that\n"
        "/// no core refusal carries yet).\n"
        f"pub(crate) fn reason_code_to_core(value: {client}) -> Option<{core}> {{\n    match value {{\n" + "\n".join(arms_to) + "\n    }\n}\n"
    )
    out.append(
        "/// The reason code of a core code. `None` for a code that the API model does not list (a code that has no\n"
        "/// reason of its own).\n"
        f"pub(crate) fn reason_code_of_core(value: {core}) -> Option<{client}> {{\n    match value {{\n" + "\n".join(arms_from) + "\n    }\n}\n"
    )
    return "\n".join(out)


def main() -> int:
    parser = argparse.ArgumentParser()
    _ = parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    text = formatted(render())
    if args.check:
        if not TARGET.is_file() or TARGET.read_text() != text:
            print("mirror.rs differs from the generated text")
            return 1
        print("mirror.rs is current")
        return 0
    _ = TARGET.write_text(text)
    print(f"wrote {TARGET} ({text.count(chr(10))} lines)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
