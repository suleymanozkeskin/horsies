"""Writes the generated part of horsies.d.ts and of sets.d.ts: the exact code sets of each call, from the profiles of the
model.

It reads `../model/catalog.toml` and replaces the part of each file that starts at the line of the section header
(the line before "The exact code sets of each call") with the aliases of every profile. Run from this folder:
`python3 -I gen_code_sets.py`. Exit 0: written. Exit 1: the model has a profile cycle or an unknown class.
`python3 -I gen_code_sets.py --check` writes nothing. Exit 0: the files hold the generated part. Exit 1: one differs.
"""
import sys, tomllib
from pathlib import Path

HERE = Path(__file__).resolve().parent
CATALOG = HERE.parent / "model" / "catalog.toml"
SURFACE = HERE / "horsies.d.ts"
# The module of the caller transaction sets: the profiles of `[sets_module]` in `../model/set-names.toml`.
SETS_SURFACE = HERE / "sets.d.ts"
SETS_PROFILES = frozenset(tomllib.loads((HERE.parent / "model" / "set-names.toml").read_text())["sets_module"]["profile"])
HEADER = "// The exact code sets of each call"

# The suffix of each code-set alias: the same names as the Python projection (`python/horsies/_codes.pyi`).
CLASS_ALIAS = {
    "TransientError": ("Transient", "TransientError"),
    "DeployError": ("Deploy", "DeployError"),
    "InvalidCall": ("Invalid", "InvalidCall"),
    "CallerTransactionFailed": ("CallerCause", None),
    "BuiltInFailure": ("Failure", "BuiltInFailure"),
    "Cancelled": ("Cancel", "Cancelled"),
    "DeadlinePassed": ("Deadline", "DeadlinePassed"),
}
FAULT_CLASSES = ["TransientError", "DeployError", "InvalidCall"]
END_CLASSES = ["BuiltInFailure", "Cancelled", "DeadlinePassed"]

def pascal(name: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in name.split("_"))

LINE = 120

def wrap_union(head, members):
    one = head + " " + " | ".join(members) + ";"
    if len(one) <= LINE:
        return [one]
    lines = [head]
    current = "  |"
    for m in members:
        piece = " " + m
        if len(current) + len(piece) + 2 > LINE and current != "  |":
            lines.append(current)
            current = "  |"
        elif current != "  |":
            piece = " | " + m
        current += piece
    lines.append(current + ";")
    return lines

def expand(profiles, families, name, seen=()):
    if name in seen:
        raise SystemExit(f"profile cycle at {name}")
    p = profiles[name]
    sets = {}
    if "from" in p:
        sets = {k: list(v) for k, v in expand(profiles, families, p["from"], seen + (name,)).items()}
    # A class that the profile drops from the copied one can come back with its own list.
    for cls in p.get("drop", []):
        sets.pop(cls, None)
    for k, v in p.items():
        if k in ("from", "drop"):
            continue
        if k.startswith("add_"):
            cls = k[4:]
            sets.setdefault(cls, [])
            for fam in v:
                sets[cls].extend(families[fam]["codes"])
        else:
            sets[k] = []
            for fam in v:
                sets[k].extend(families[fam]["codes"])
    # keep order, drop repeats
    return {k: list(dict.fromkeys(v)) for k, v in sets.items()}

def profiles_with_a_returned_outcome(model: Path) -> set[str]:
    """The profiles of the calls and the found values that list the reason `FailedOutcomeReturned`. The reason has no
    code, so a profile does not name it."""
    names: set[str] = set()
    for path in sorted(model.glob("calls-*.toml")):
        data = tomllib.loads(path.read_text(encoding="utf-8"))
        for entry in [*data.get("call", []), *data.get("found_value", {}).values()]:
            given = [entry, *(outcome for outcome in entry.get("outcomes", []) if isinstance(outcome, dict))]
            if any("FailedOutcomeReturned" in part.get("reasons", []) for part in given):
                names.update(entry["codes"])
    return names

def generate(path, in_sets_module: bool):
    data = tomllib.load(open(path, "rb"))
    families = data["family"]
    profiles = data["profile"]
    returned = profiles_with_a_returned_outcome(path.parent)
    out = []
    out.append("// =====================================================================================================================")
    out.append("// The exact code sets of each call (`gen_code_sets.py` writes them from the profiles of `model/catalog.toml`).")
    out.append("// The alias names are those of the Python projection: `<Profile>Transient`, `Deploy`, `Invalid`, `CallerCause`, `Failure`,")
    out.append("// `Cancel`, `Deadline`. `<Profile>Faults` joins the coded classes of a call.")
    out.append("// A coded reason class with no code is not in the reason set of a call that uses the profile.")
    out.append("// =====================================================================================================================")
    for name in profiles:
        if (name in SETS_PROFILES) != in_sets_module:
            continue
        sets = expand(profiles, families, name)
        P = pascal(name)
        out.append("")
        out.append(f"// profile {name}")
        for cls, codes in sets.items():
            if cls not in CLASS_ALIAS:
                raise SystemExit(f"unknown class {cls} in profile {name}")
            alias = P + CLASS_ALIAS[cls][0]
            if codes:
                out.extend(wrap_union(f"export type {alias} =", [f'"{c}"' for c in codes]))
            else:
                out.append(f"export type {alias} = never;")
        faults = [c for c in FAULT_CLASSES if sets.get(c)]
        if faults:
            members = [f"{CLASS_ALIAS[c][1]}<{P}{CLASS_ALIAS[c][0]}>" for c in faults]
            out.extend(wrap_union(f"export type {P}Faults =", members))
        elif any(c in sets for c in FAULT_CLASSES) or not any(c in sets for c in END_CLASSES):
            out.append(f"export type {P}Faults = never;")
        ends = [c for c in END_CLASSES if sets.get(c)]
        if ends:
            members = [f"{CLASS_ALIAS[c][1]}<{P}{CLASS_ALIAS[c][0]}>" for c in ends]
            if name in returned:
                members.insert(1, "FailedOutcomeReturned")
            end_alias = f"{P}Reason" if name.endswith("_end") else f"{P}EndReason"
            out.extend(wrap_union(f"export type {end_alias} =", members))
        if sets.get("CallerTransactionFailed"):
            out.append(f"export type {P}TransactionFailure = CallerTransactionFailed<{P}CallerCause>;")
    return "\n".join(out)

def write_surface(surface: Path, in_sets_module: bool, check_only: bool) -> int:
    """Writes the generated part of `surface`, or compares it. 0: written, or equal. 1: no single part, or it differs."""
    text = surface.read_text()
    lines = text.split("\n")
    starts = [i for i, line in enumerate(lines) if line.startswith(HEADER)]
    if len(starts) != 1:
        print(f"expected one generated section in {surface.name}, found {len(starts)}")
        return 1
    head = "\n".join(lines[: starts[0] - 1])
    wanted = head + "\n" + generate(CATALOG, in_sets_module) + "\n\nexport {};\n"
    if check_only:
        if wanted == text:
            print(f"{surface.name} holds the code sets of {CATALOG.name}")
            return 0
        print(f"{surface.name} differs from the code sets of {CATALOG.name}: run gen_code_sets.py")
        return 1
    surface.write_text(wanted)
    print(f"wrote the code sets of {CATALOG.name} into {surface.name}")
    return 0


def main():
    check_only = sys.argv[1:] == ["--check"]
    if sys.argv[1:] not in ([], ["--check"]):
        print("usage: gen_code_sets.py [--check]")
        return 2
    results = [write_surface(SURFACE, False, check_only), write_surface(SETS_SURFACE, True, check_only)]
    return max(results)


if __name__ == "__main__":
    sys.exit(main())
