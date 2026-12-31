"""Each `ctx` call of a durable body runs inside a `try` that keeps a refusal of the call as the end of the wake-up
(`perennial.core.durable.refused_call`). What a part outside it raises could be caught and hidden by the body."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Final

import pytest

SOURCE: Final = Path(__file__).resolve().parents[2] / 'perennial' / '_context_calls.py'
NO_CALL: Final = frozenset({'__init__', 'origin', 'root_origin', '_wait_all'})
"""`origin` and `root_origin` read a fact. `_wait_all` is a part of `wait_all` and `wait_all_list`, which have the guard."""


def is_overload(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return any(isinstance(decorator, ast.Name) and decorator.id == 'overload' for decorator in function.decorator_list)


def is_guarded(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    """Whether the body is the check of the wake-up and then one `try`, whose last statement names this call."""
    statements = function.body[1:] if ast.get_docstring(function) is not None else function.body
    match statements:
        case [ast.Expr(value=check), *between, ast.Try(handlers=[ast.ExceptHandler(type=ast.Name(id='Exception'), body=[*_, last])])]:
            return (
                ast.unparse(check) == 'self._eng.require_open_wake_up()'
                and all(isinstance(statement, ast.AnnAssign) for statement in between)
                and ast.unparse(last) == f"raise refused_call(self._eng, 'ctx.{function.name}', raised)"
            )
        case _:
            return False


@pytest.mark.parametrize('class_name', ['AsyncWorkflowContext', 'WorkflowContext'])
def test_each_call_of_a_workflow_context_runs_in_its_guard(class_name: str) -> None:
    classes = [node for node in ast.parse(SOURCE.read_text()).body if isinstance(node, ast.ClassDef) and node.name == class_name]
    assert len(classes) == 1
    calls = [
        member
        for member in classes[0].body
        if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)) and not is_overload(member) and member.name not in NO_CALL
    ]
    assert len(calls) > 30
    assert [call.name for call in calls if not is_guarded(call)] == []
