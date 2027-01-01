"""Type-check the python examples of the docs and the skill files with pyright.

Reads every page (``extract.py``), writes one folder per page, runs pyright in
strict mode over all folders, and prints each finding at its page line.

Run from ``clients/python`` with the interpreter of its virtual environment:
``.venv/bin/python -m tests.docs_examples.check [--repository ROOT] [OUTPUT_DIR]``.
(``uv run`` without ``--no-sync`` builds the Rust extension: do not use it here.)
``--repository`` reads the pages and the client of another checkout of the repository.
Exit status: 0 when every block passes; 1 when a docs root is missing, no page
or checkable block is found, a page does not read, or a block has a finding of
severity error; 2 when pyright does not run or its output does not read.
The output folder defaults to a new temporary folder that is removed at the end.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from tests.docs_examples.extract import (
    REPOSITORY_ROOT,
    BlockMode,
    MissingDocRoot,
    NoBlocksFound,
    NoPagesFound,
    count_modes,
    describe_error,
    extract_all,
)

CLIENT_DIR: Final = Path('clients') / 'python'
PYRIGHT_TIMEOUT_SECONDS: Final = 900
# Docs show names of an earlier block again and bare expressions on purpose.
RELAXED_RULES: Final = ('reportUnusedExpression', 'reportRedeclaration')
_SOURCE_LINE: Final = re.compile(r'^\s*# source: (?P<page>.+):(?P<fence>\d+)$')


@dataclass(frozen=True, slots=True)
class Finding:
    page: str
    line: int
    severity: str
    rule: str
    message: str

    def text(self) -> str:
        return f'{self.page}:{self.line}: {self.severity}: {self.message} [{self.rule}]'


@dataclass(frozen=True, slots=True)
class PyrightNotRun:
    cause: str


def pyright_config(repo_root: Path) -> dict[str, object]:  # SAFETY: a pyright config is a JSON object of settings of different types
    return {
        'include': ['.'],
        'extraPaths': [str(repo_root / CLIENT_DIR)],
        'typeCheckingMode': 'strict',
        'pythonVersion': '3.13',
        **{rule: 'none' for rule in RELAXED_RULES},
    }


def page_line_of(file_lines: list[str], file_line: int) -> tuple[str, int] | None:
    """The page and page line of a 1-based file line, from the nearest ``# source:`` line above it."""
    for index in range(min(file_line, len(file_lines)) - 1, -1, -1):
        found = _SOURCE_LINE.match(file_lines[index])
        if found is not None:
            return found.group('page'), int(found.group('fence')) + (file_line - (index + 1))
    return None


def _start_line(diagnostic: dict[str, Any]) -> int:  # SAFETY: a diagnostic of pyright is a JSON object: text keys, values of any JSON type that the function reads by key
    """The 1-based file line of a pyright diagnostic; line 1 when pyright gives no range."""
    range_: dict[str, Any] = diagnostic.get('range', {})  # SAFETY: a diagnostic of pyright is a JSON object: text keys, values of any JSON type that the function reads by key
    start: dict[str, Any] = range_.get('start', {})  # SAFETY: a diagnostic of pyright is a JSON object: text keys, values of any JSON type that the function reads by key
    return int(start.get('line', 0)) + 1


def findings_of(output_dir: Path, diagnostics: list[dict[str, Any]]) -> tuple[Finding, ...]:  # SAFETY: a diagnostic of pyright is a JSON object: text keys, values of any JSON type that the function reads by key
    found: list[Finding] = []
    for diagnostic in diagnostics:
        file = Path(str(diagnostic['file']))
        file_line = _start_line(diagnostic)
        mapped = page_line_of(file.read_text().split('\n'), file_line)
        page, line = mapped if mapped is not None else (str(file.relative_to(output_dir)), file_line)
        found.append(
            Finding(
                page=page,
                line=line,
                severity=str(diagnostic['severity']),
                rule=str(diagnostic.get('rule', 'syntax')),
                message=str(diagnostic['message']).replace('\n', ' '),
            )
        )
    return tuple(found)


def run_pyright(repo_root: Path, output_dir: Path) -> tuple[Finding, ...] | PyrightNotRun:
    config = output_dir / 'pyrightconfig.json'
    config.write_text(json.dumps(pyright_config(repo_root)))
    interpreter = Path(sys.executable)
    command = [
        str(interpreter.parent / 'pyright'),
        '--outputjson',
        '--project',
        str(config),
        '--pythonpath',
        str(interpreter),
    ]
    try:
        done = subprocess.run(
            command, capture_output=True, text=True, timeout=PYRIGHT_TIMEOUT_SECONDS, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return PyrightNotRun(cause=str(exc))
    try:
        report = json.loads(done.stdout)
        diagnostics = report['generalDiagnostics']
    except (json.JSONDecodeError, KeyError) as exc:
        return PyrightNotRun(cause=f'output not read ({exc}); stderr: {done.stderr[:500]}')
    return findings_of(output_dir, diagnostics)


def _parse_arguments(argv: list[str]) -> tuple[Path, Path | None]:
    """Return the repository root and the output folder (None: a temporary folder)."""
    arguments = argv[1:]
    repo_root = REPOSITORY_ROOT
    if arguments[:1] == ['--repository'] and len(arguments) >= 2:
        repo_root = Path(arguments[1]).resolve()
        arguments = arguments[2:]
    return repo_root, Path(arguments[0]) if arguments else None


def main(argv: list[str]) -> int:
    repo_root, requested_output = _parse_arguments(argv)
    with tempfile.TemporaryDirectory(prefix='docs-examples-') as scratch:
        output_dir = requested_output if requested_output is not None else Path(scratch)
        errors = extract_all(repo_root, output_dir)
        for error in errors:
            print(describe_error(error), file=sys.stderr)
        if any(isinstance(error, (MissingDocRoot, NoPagesFound, NoBlocksFound)) for error in errors):
            # Nothing to check: pyright would pass an empty folder. A page that does not read stops only itself.
            return 1
        counts = count_modes(repo_root)
        print(', '.join(f'{mode.value}: {count}' for mode, count in counts.items()))
        for mode in (BlockMode.SKIP_DEFECT,):
            print(f'{mode.value} blocks are not checked: {counts[mode]}')
        result = run_pyright(repo_root, output_dir)
        match result:
            case PyrightNotRun(cause=cause):
                print(f'pyright did not run: {cause}', file=sys.stderr)
                return 2
            case findings:
                pass
    failing = [finding for finding in findings if finding.severity == 'error']
    for finding in findings:
        print(finding.text(), file=sys.stderr)
    pages = sorted({finding.page for finding in failing})
    print(f'{len(failing)} errors on {len(pages)} pages; {len(findings) - len(failing)} other findings')
    for page in pages:
        print(f'FAIL {page}')
    return 1 if errors or failing else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
