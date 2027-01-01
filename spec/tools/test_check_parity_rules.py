"""Tests of the rules by which the parity checker reads a real Python package (tools/check_parity.py), and of the shape
rule of the Rust projection (tools/parity_facts.py).

1. An `@overload` group's implementation is no public signature (as pyright reads it).
2. A public name is the binding that Python's import order gives it: the last binding wins.
3. A read-only property and a field are the same public attribute.
4. A call with a Maybe outcome in the model gives a flat outcome enum in Rust, never a `Result` (a `Result` puts the
   Maybe on `Err`, where `?` passes it on, or on `Ok`, where `is_ok()` calls it a success).
5. The name of an exact set has the word order of `model/set-names.toml`: a name in another order and a name with a
   refused word give the ruled name, and a name with other words is not judged.
6. A public attribute `run` that is a raw run id is a difference, as a field and as a property; a run ref is none.
7. A call with a `plain_answer` in the model returns that type.

Usage: python3 -I tools/test_check_parity_rules.py. Exit 0: every rule holds.
"""

from __future__ import annotations

import ast
import sys
import tempfile
from pathlib import Path

TOOLS = Path(__file__).resolve().parent
sys.path.insert(0, str(TOOLS))
import check_parity  # noqa: E402
import model as model_module  # noqa: E402
import parity_facts  # noqa: E402
import set_names  # noqa: E402


def package(files: dict[str, str]) -> check_parity.PyPackage:
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder) / "pkg"
        root.mkdir()
        for name, text in files.items():
            _ = (root / name).write_text(text)
        return check_parity.load_python(root)


def rule_overload_implementation_is_not_public() -> list[str]:
    loaded = package({"__init__.py": """
from typing import overload
class A:
    @overload
    def read(self, x: int) -> int: ...
    @overload
    def read(self, x: str) -> str: ...
    def read(self, x: object) -> object:
        return x
"""})
    shapes = [ast.unparse(f.args.args[1].annotation) for f in loaded.method("A", "read") if f.args.args[1].annotation]
    return [] if shapes == ["int", "str"] else [f"overload group gave {shapes}, want ['int', 'str']"]


def rule_set_names_have_one_word_order() -> list[str]:
    table = set_names.load()
    ruled = {
        "KeyedSendOutcome": None,
        "TxKeyedBatchSendOutcome": None,
        "SendBatchOutcome": "BatchSendOutcome",
        "TransactionRerunTaskKeyedReason": "TxKeyedTaskRerunReason",
        "RepeatedSignalOutcome": "RepeatSignalOutcome",
        "DeferredSendKeyedAnswer": "HeldKeyedSendAnswer",
        "TxSendKeyedDeploy": "TxKeyedSendDeploy",
        "SendBatchTransactionFailure": "BatchSendTransactionFailure",
        "QueueCommandReason": None,  # listed outside the rule
        "ServeDeploy": None,  # a code set whose first words are listed
        "SendReasoning": None,  # no set name
    }
    not_listed = "no place, target, verb and kind of the table make this set name, and [[outside]] does not list it"
    problems: list[str] = []
    for name, want in ruled.items():
        have = set_names.problem_of(table, name)
        if have != (None if want is None else f"the name of this set is {want}"):
            problems.append(f"set name {name}: {have!r}, want {want!r}")
    # `Or` alone is no word of the table; `Teleport` is no verb; a set name needs a verb.
    for name in ("StartOrSignalOutcome", "TaskTeleportReason", "TeleportDeploy", "TaskOutcome"):
        have = set_names.problem_of(table, name)
        if have != not_listed:
            problems.append(f"set name {name}: {have!r}, want {not_listed!r}")
    return problems


def rule_an_exact_set_stands_in_the_module_of_the_sets() -> list[str]:
    in_sets = frozenset({"KeyedSendOutcome", "Sent"})
    have = [name for name, _ in set_names.misplaced(set_names.load(), ("KeyedSendOutcome", "TaskSendReason", "Sent", "NotSent"), in_sets)]
    return [] if have == ["TaskSendReason", "Sent"] else [f"misplaced: {have}"]


def rule_last_binding_wins() -> list[str]:
    loaded = package({
        "__init__.py": "from .first import *\nfrom .second import *\n",
        "first.py": "class A:\n    def go(self) -> int: ...\nclass B:\n    def a(self) -> int: ...\n    def a(self) -> str: ...\n",
        "second.py": "class A:\n    def stop(self) -> int: ...\n",
    })
    problems: list[str] = []
    if loaded.classes["A"].module != "second.py":
        problems.append(f"class A bound by {loaded.classes['A'].module}, want second.py")
    returns = [ast.unparse(f.returns) for f in loaded.method("B", "a") if f.returns]
    if returns != ["str"]:
        problems.append(f"method a gave {returns}, want ['str']")
    return problems


def rule_property_and_field_are_one_attribute() -> list[str]:
    loaded = package({"__init__.py": """
class A:
    value: int
    @property
    def other(self) -> int: ...
    def call(self) -> int: ...
"""})
    methods = loaded.public_methods("A")
    return [] if methods == {"call"} else [f"public methods {sorted(methods)}, want ['call']"]


def rule_imports_run_before_the_importing_module() -> list[str]:
    loaded = package({
        "__init__.py": "from . import public\n",
        "public.py": "from . import generated\nclass Code:\n    def public(self) -> int: ...\n",
        "generated.py": "class Code:\n    def generated(self) -> int: ...\n",
    })
    bound = loaded.classes["Code"].module
    return [] if bound == "public.py" else [f"class Code bound by {bound}, want public.py (the importer runs last)"]


def rule_public_name_is_the_binding_of_the_package_init() -> list[str]:
    loaded = package({
        "__init__.py": "from .public import Code as Code\nfrom . import later\n",
        "public.py": "class Code:\n    def public(self) -> int: ...\n",
        "later.py": "class Code:\n    def other(self) -> int: ...\n",
    })
    bound = loaded.classes["Code"].module
    return [] if bound == "public.py" else [f"class Code bound by {bound}, want public.py (the name the __init__ binds)"]


def rule_reason_field_is_a_reason() -> list[str]:
    loaded = package({"__init__.py": """
class Failed:
    reason: Boom
class Other:
    @property
    def reason(self) -> Boom: ...
class Empty:
    pass
"""})
    resolver = check_parity.Resolver(loaded)
    names = {n: [u.name for u in resolver.reasons_of(check_parity.Use(n, ()))] for n in ("Failed", "Other", "Empty")}
    want = {"Failed": ["Boom"], "Other": ["Boom"], "Empty": []}
    return [] if names == want else [f"reasons {names}, want {want}"]


class _Collector:
    def __init__(self) -> None:
        self.differences: list[str] = []

    def add(self, kind: str, subject: str, text: str) -> None:
        self.differences.append(f"[{kind}] {subject}: {text}")

    def count(self, kind: str) -> None:
        pass


def rule_write_with_maybe_is_not_a_result() -> list[str]:
    model = model_module.load()
    send = next(call for call in model.calls if call.id == "app.send")
    read = next(call for call in model.calls if call.id == "app.wait.task")
    problems: list[str] = []
    for call, result, want in ((send, True, 1), (send, False, 0), (read, True, 0)):
        collected = _Collector()
        parity_facts.compare_shape(model, call, {"result": result}, call.id, collected)
        if len(collected.differences) != want:
            problems.append(f"{call.id} result={result}: {len(collected.differences)} differences, want {want}")
    return problems


def rule_run_is_never_a_raw_id() -> list[str]:
    loaded = package({"__init__.py": """
class TaskRunId: ...
class WorkflowRunId: ...
class AField:
    run: TaskRunId | WorkflowRunId
class AProperty:
    @property
    def run(self) -> TaskRunId: ...
class ARef[R]:
    run: R
class AnId:
    run_id: TaskRunId
"""})
    report = check_parity.Report()
    check_parity.check_run_fields(loaded, report)
    found = [name for name in ("AField", "AProperty", "ARef", "AnId") if any(name in text for text in report.differences)]
    return [] if found == ["AField", "AProperty"] else [f"differences for {found}, want AField and AProperty"]


def rule_a_plain_answer_of_the_model_is_what_the_call_returns() -> list[str]:
    loaded = package({"__init__.py": """
class Wrong:
    def close(self) -> None: ...
class Right:
    def close(self) -> CloseOutcome: ...
"""})
    model = model_module.load()
    close = next(call for call in model.calls if call.id == "app.close")
    report = check_parity.Report()
    for owner in ("Wrong", "Right"):
        check_parity.check_call_surface(close, owner, loaded.method(owner, "close"), model, check_parity.Resolver(loaded), report)
    have = [owner for owner in ("Wrong", "Right") if any(f"{owner}.close" in text for text in report.differences)]
    return [] if have == ["Wrong"] else [f"differences for {have}, want Wrong only: {report.differences}"]


def main() -> int:
    rules = (rule_overload_implementation_is_not_public, rule_last_binding_wins, rule_set_names_have_one_word_order,
             rule_an_exact_set_stands_in_the_module_of_the_sets,
             rule_property_and_field_are_one_attribute,
             rule_imports_run_before_the_importing_module, rule_public_name_is_the_binding_of_the_package_init,
             rule_reason_field_is_a_reason, rule_write_with_maybe_is_not_a_result, rule_run_is_never_a_raw_id,
             rule_a_plain_answer_of_the_model_is_what_the_call_returns)
    failed = 0
    for rule in rules:
        problems = rule()
        print(f"{'ok  ' if not problems else 'FAIL'} {rule.__name__}{': ' + '; '.join(problems) if problems else ''}")
        failed += bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
