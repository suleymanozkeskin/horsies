"""The function reader of the chain (``tests/baseline_sql.py``) follows a rename.

Migration 1031 renames functions with ``ALTER FUNCTION <old> RENAME TO
<new>;`` and then creates each again under its new name. The reader keeps
one function per name and overload: the old name is not installed, and the
new name reads the text of the newest ``CREATE``.
"""

from __future__ import annotations

import pytest

from tests.baseline_sql import installed_function, installed_function_statements


@pytest.mark.unit
def test_a_renamed_function_is_installed_under_its_new_name_only() -> None:
    names = [name for name, _ in installed_function_statements()]
    assert names.count('horsies_run_pause') == 1
    assert 'horsies_workflow_pause' not in names
    assert installed_function('horsies_run_pause').startswith(
        'CREATE OR REPLACE FUNCTION horsies_run_pause('
    )
