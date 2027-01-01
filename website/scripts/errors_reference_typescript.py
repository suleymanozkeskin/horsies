"""Writes, or checks, the code lists and the meanings of the reasons of
website/src/content/docs/typescript/tasks/errors.md, from the TypeScript client and from the API model.

The program owns:

- each code list of the page and the number of codes that the page names: the three coded reasons, the family of
  `CallerTransactionFailed`, the codes of a configuration problem (from the unions of
  clients/typescript/perennial/src/api/types.ts) and `PROCESS_LOSS_CODES` (from its catalog);
- the retry condition of each reason, from spec/model/reasons.toml;
- the meaning of each reason: the text of spec/model/reasons.toml, or the TypeScript words of `TYPESCRIPT_MEANING`.

The meanings in the other tables are written by hand; `--check` compares the codes of each table with its union, so a
table cannot lack a code or name one too many.

    python3 -I website/scripts/errors_reference_typescript.py --check
    python3 -I website/scripts/errors_reference_typescript.py --write

`--types`, `--catalog`, `--reasons` and `--page` name other files. Exit codes: 0 the page matches, 1 the page differs or
the model changed a meaning that has TypeScript words, 2 the script cannot read a union, the model or a section.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path
from typing import Final

sys.path.insert(0, str(Path(__file__).resolve().parent))
from process_loss_codes import LABEL as PROCESS_LOSS_LABEL  # noqa: E402
from process_loss_codes import listed, process_loss_text  # noqa: E402

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
TYPES: Final[Path] = REPOSITORY / 'clients' / 'typescript' / 'perennial' / 'src' / 'api' / 'types.ts'
CATALOG: Final[Path] = REPOSITORY / 'clients' / 'typescript' / 'perennial' / 'src' / '_catalog' / 'catalog.ts'
MODEL: Final[Path] = REPOSITORY / 'spec' / 'model' / 'reasons.toml'
PAGE: Final[Path] = REPOSITORY / 'website' / 'src' / 'content' / 'docs' / 'typescript' / 'tasks' / 'errors.md'

EXIT_MATCHES: Final[int] = 0
EXIT_DIFFERS: Final[int] = 1
EXIT_CANNOT_RUN: Final[int] = 2

# Each coded reason: its list item, the union of its codes, and the retry condition that the line names.
REASONS: Final[tuple[tuple[str, str, str], ...]] = (
    ('TransientError', 'TransientCode', 'LATER'),
    ('DeployError', 'DeployCode', 'AFTER_DEPLOYMENT_CHANGE'),
    ('InvalidCall', 'InvalidCallCode', 'AFTER_CALL_CHANGE'),
)
CALLER_TRANSACTION_LABEL: Final[str] = 'CallerTransactionFailed'
CALLER_TRANSACTION_UNION: Final[str] = 'CallerTransactionCode'
CONFIG_HEADING: Final[str] = '## Configuration Problems'
CONFIG_UNION: Final[str] = 'CheckProblemCode'

# A table whose first column is the code, and the table of the reasons, whose second column is the code of the reason
# (a row whose code comes from another list has words there).
CODE_COLUMN: Final[str] = r'^\| `([A-Z0-9_]+)` \|'
REASON_CODE_COLUMN: Final[str] = r'^\| `[A-Za-z]+` \| `([A-Z0-9_]+)` \|'

# The heading of each table of codes, with the union that it lists and the column of the codes.
TABLES: Final[tuple[tuple[str, str, str], ...]] = (
    ('### Failure Codes (`BuiltInCode`)', 'BuiltInCode', CODE_COLUMN),
    ('### Workflow Failure Causes (`WorkflowFailureCause`)', 'WorkflowFailureCause', CODE_COLUMN),
    ('### Cancel Causes (`CancelCause`)', 'CancelCause', CODE_COLUMN),
    ('### Deadline Causes (`DeadlineCause`)', 'DeadlineCause', CODE_COLUMN),
    ('### Quarantine Reasons (`QuarantineReason`)', 'QuarantineReason', CODE_COLUMN),
    ('## Reasons of Calls', 'ReasonCode', REASON_CODE_COLUMN),
)

# A line of the page that holds the code list of the configuration problems and nothing else.
CODE_LIST_LINE: Final[re.Pattern[str]] = re.compile(r'^`[A-Z0-9_]+`(?:, `[A-Z0-9_]+`)*\.?$')
CONFIG_COUNT: Final[re.Pattern[str]] = re.compile(r'The codes of `CheckProblemCode` \(\d+ codes\):')

RETRY_PAGE: Final[str] = '/perennial/typescript/tasks/retry-policy/'
REASONS_HEADING: Final[str] = '## Reasons of Calls'

# A reason of the model whose retry condition depends on the call, and the conditions that the page names for it.
RETRY_BY_CALL: Final[str] = 'BY_CALL'
RETRIES_BY_CALL: Final[str] = '`SAME_CALL_AGAIN`, `ONLY_AS_REPEAT` or `SAME_CALL_READS_THE_STATE`'

# A meaning of the model can end with a design note after a marker word; the page shows the meaning only.
DESIGN_NOTE: Final[re.Pattern[str]] = re.compile(r'\s+v\d+ decision:.*', re.DOTALL)

# The reasons of the model that have no row on the page, and why.
WITHOUT_A_ROW: Final[dict[str, str]] = {
    'FailedOutcomeReturned': 'the text of "Run End Codes" describes it: it is no `ReasonCode` of the client',
}

# A reason whose meaning has other words for TypeScript: the text of the model that they were written for, and the words of
# the page. When the model changes such a text, the program stops until somebody reads both again.
TYPESCRIPT_MEANING: Final[dict[str, tuple[str, str]]] = {
    'TransientError': (
        'The database could not serve the call within give_up_after, and no try can have written.',
        'The database could not serve the call within giveUpAfter, and no try can have written.',
    ),
    'LostReply': (
        'The outcome of a write is unknown after every repeat inside give_up_after: its reply was lost, or Perennial ended its work on the call before it had the answer. The write may have happened. SAME_CALL_AGAIN when the call had a key (a key, a dedup key, a feed reader name); ONLY_AS_REPEAT for a send, a start, a signal, a signal_or_start or a rerun with none; SAME_CALL_READS_THE_STATE for a command, a schedule create and a schedule fire.',
        'The outcome of a write is unknown after every repeat inside giveUpAfter: its reply was lost, or Perennial ended its work on the call before it had the answer. The write may have happened. SAME_CALL_AGAIN when the call had a key (a key, a dedup key, a feed reader name); ONLY_AS_REPEAT for a send, a start, a signal, a signalOrStart or a rerun with none; SAME_CALL_READS_THE_STATE for a command, a schedule write and a schedule fire.',
    ),
    'OutcomeUnknowable': (
        'Retention removed the record of the first call, so no call can tell whether it committed. From app.repeat, app.held_answer and a repeated command. run_ids is empty for a command that names no run: read the state of its target.',
        'No call can tell whether the call committed. From `app.repeat`, `app.heldAnswer` and a repeated command: retention removed the record of the first call. From `app.inTransaction` (`MAYBE_COMMITTED`): no answer to the `COMMIT` came. Reconcile by `runIds`. They are empty for a command that names no run: read the state of its target.',
    ),
    'RunLimitFull': (
        'The limit key of the run has no free place, and the limit uses WhenFull.REFUSE. Nothing was written.',
        'The limit key of the run has no free place, and the limit uses whenFull REFUSE. Nothing was written.',
    ),
    'CancelRefusedTaskRunning': (
        'The task body runs and the scope is ONLY_IF_NOT_RUNNING. Nothing changed.',
        'The task body runs and the scope is `"ONLY_IF_NOT_RUNNING"`. Nothing changed.',
    ),
    'BatchItemKeyConflict': (
        'The key of one item names a run of another request, so the batch wrote nothing. A sibling of BatchItemRefused; KeyConflict is an outcome, not a reason inside BatchItemRefused.cause.',
        'The key of one item names a run of another request, so the batch wrote nothing.',
    ),
    'KeyRunEnding': (
        'signal_or_start: the run of the key is ending.',
        'signalOrStart: the run of the key is ending.',
    ),
    'KeyRunEndedInsideWindow': (
        'signal_or_start: the key names an ended run; a new run can start after the window.',
        'signalOrStart: the key names an ended run; a new run can start after the window.',
    ),
    'KeyRunEndedKeyKeptForever': (
        'signal_or_start: Once.forever keeps the key, and the key names an ended run. Only another key can start a run.',
        'signalOrStart: Once.forever keeps the key, and the key names an ended run. Only another key can start a run.',
    ),
    'NewSegmentWithOpenSteps': (
        'new_segment: steps or children are still open.',
        'newSegment: steps or children are still open.',
    ),
    'FireTimeTakenByAnotherRun': (
        'schedules.fire: another run holds this fire time.',
        'ops.schedules.fire: another run holds this fire time.',
    ),
    'FeedGap': (
        'feed.acknowledge_and_read: retention dropped unread events; resume from lowest_position.',
        'feed.acknowledgeAndRead: retention dropped unread events; resume from lowestPosition.',
    ),
    'FeedPositionAheadOfReader': (
        'feed.acknowledge_and_read: acknowledge_to is a position that the feed does not have: past its last event, or past the last event of its group (a position of another database, or one saved before a restore).',
        'feed.acknowledgeAndRead: acknowledgeTo is a position that the feed does not have: past its last event, or past the last event of its group (a position of another database, or one saved before a restore).',
    ),
    'BuiltInFailure': (
        'The run failed with a Perennial cause. Its code is never FAILED_OUTCOME_RETURNED: that code is the separate reason FailedOutcomeReturned.',
        'The run failed with a Perennial cause.',
    ),
    'ItemLimitReached': (
        'Test runtime: run_until_idle ran max_items items and work is still due.',
        'Test runtime: runUntilIdle ran maxItems items and work is still due.',
    ),
    'NodeSkipped': (
        'Graph node: the node never ran because its waits_for join could no longer hold.',
        'Graph node: the node never ran because its waitsFor join could no longer hold.',
    ),
    'EndJoinNotMet': (
        'Graph run: every node ended and completes_when did not hold.',
        'Graph run: every node ended and completesWhen did not hold.',
    ),
    'ChildStepKeptRunning': (
        'Child workflow step: the parent run ended and left the child run (ChildAtParentEnd.KEEP_RUNNING), which keeps running.',
        'Child workflow step: the parent run ended and left the child run (`"KEEP_RUNNING"`), which keeps running.',
    ),
}


class CannotRun(Exception):
    """A union, a text of the model or a section that the script needs is not there."""


def union_codes(types: str, name: str) -> list[str]:
    """The text members of the exported union `name`, in their order. A doc comment inside a union can hold `;` and
    quoted words, so comments are left out first. A member that is no quoted text (a type name, for example) stops the
    script: its codes would be missing from the page with no sign."""
    types = re.sub(r'/\*.*?\*/', '', types, flags=re.DOTALL)
    types = re.sub(r'//[^\n]*', '', types)
    found = re.search(rf'^export type {name} =([^;]*);', types, re.MULTILINE)
    if found is None:
        raise CannotRun(f'the types have no union of codes `{name}`')
    members = [member.strip() for member in found.group(1).split('|') if member.strip()]
    codes = [literal.group(1) for member in members if (literal := re.fullmatch(r'"([A-Z0-9_]+)"', member))]
    if not members or len(codes) != len(members):
        other = [member for member in members if not re.fullmatch(r'"[A-Z0-9_]+"', member)]
        raise CannotRun(f'the union `{name}` has members that are no quoted code: {other}')
    return codes


def section(page: str, heading: str) -> tuple[int, int]:
    """Where the section of `heading` starts and ends: its lines up to the next heading."""
    start = page.find(f'{heading}\n')
    if start < 0:
        raise CannotRun(f'the page has no heading "{heading}"')
    body = start + len(heading) + 1
    following = re.search(r'^#', page[body:], re.MULTILINE)
    return body, len(page) if following is None else body + following.start()


def with_line(page: str, label: str, text: str) -> str:
    """The page with the list item of `label` replaced by `text`."""
    replaced, count = re.subn(rf'^- `{label}`.*$', lambda _: text, page, flags=re.MULTILINE)
    if count != 1:
        raise CannotRun(f'the page has {count} list items for `{label}`, not 1')
    return replaced


def with_configuration_codes(page: str, codes: list[str]) -> str:
    """The page with the count and the code list of the configuration problems."""
    start, end = section(page, CONFIG_HEADING)
    lines = page[start:end].split('\n')
    lists = [index for index, line in enumerate(lines) if CODE_LIST_LINE.match(line)]
    if len(lists) != 1:
        raise CannotRun(f'the section "{CONFIG_HEADING}" has {len(lists)} code lists, not 1')
    lines[lists[0]] = f'{listed(codes)}.'
    text = '\n'.join(lines)
    count = f'The codes of `{CONFIG_UNION}` ({len(codes)} codes):'
    text = CONFIG_COUNT.sub(count, text) if CONFIG_COUNT.search(text) else text.replace(f'{listed(codes)}.', f'{count}\n\n{listed(codes)}.')
    return page[:start] + text + page[end:]


def process_loss_codes(catalog: str) -> list[str]:
    """The members of the constant `PROCESS_LOSS_CODES` of the catalog, in their order."""
    found = re.search(rf'^export const {PROCESS_LOSS_LABEL}\b[^=]*= Object\.freeze\(\[([^\]]*)\]\);', catalog, re.MULTILINE)
    if found is None:
        raise CannotRun(f'the catalog has no list `{PROCESS_LOSS_LABEL}`')
    members = [member.strip() for member in found.group(1).split(',') if member.strip()]
    codes = [name.group(1) for member in members if (name := re.fullmatch(r'BuiltInCode\.([A-Z0-9_]+)', member))]
    if not members or len(codes) != len(members):
        raise CannotRun(f'the list `{PROCESS_LOSS_LABEL}` has members that are no code: {members}')
    return codes


def with_process_loss_codes(page: str, types: str, catalog: str) -> str:
    """The page with the sentence about `PROCESS_LOSS_CODES`."""
    text = process_loss_text(process_loss_codes(catalog), union_codes(types, 'BuiltInCode'), RETRY_PAGE)
    replaced, count = re.subn(rf'^`{PROCESS_LOSS_LABEL}` .*$', lambda _: text, page, flags=re.MULTILINE)
    if count != 1:
        raise CannotRun(f'the page has {count} lines that begin with `{PROCESS_LOSS_LABEL}`, not 1')
    return replaced


def meanings_of(model: str) -> dict[str, str]:
    """The meaning of each reason of the model, without a design note."""
    reasons = tomllib.loads(model).get('reason')
    if not isinstance(reasons, dict) or not reasons:
        raise CannotRun('the model has no reasons')
    return {name: DESIGN_NOTE.sub('', str(body['meaning'])) for name, body in reasons.items()}


def retries_of(model: str) -> dict[str, str]:
    """The cell with the retry condition of each reason of the model."""
    retries: dict[str, str] = {}
    for name, body in tomllib.loads(model)['reason'].items():
        retry = body.get('retry')
        if not isinstance(retry, str):
            raise CannotRun(f'the reason `{name}` of the model has no retry condition')
        retries[name] = RETRIES_BY_CALL if retry == RETRY_BY_CALL else f'`{retry}`'
    return retries


def changed_meanings(meanings: dict[str, str]) -> list[str]:
    """One line for each meaning of the model that is another one than the TypeScript words were written for."""
    differences: list[str] = []
    for name, (written_for, _) in TYPESCRIPT_MEANING.items():
        now = meanings.get(name)
        if now is not None and now != written_for:
            differences.append(f'{name}: the model has another meaning now; read it and correct both texts of TYPESCRIPT_MEANING: {now}')
    return differences


def with_reasons(page: str, meanings: dict[str, str], retries: dict[str, str]) -> str:
    """The page with the retry condition and the meaning of each reason in its table. The table has a row for each reason of the model but those of
    `WITHOUT_A_ROW`, and no other row."""
    start, end = section(page, REASONS_HEADING)
    lines = page[start:end].split('\n')
    seen: list[str] = []
    for index, line in enumerate(lines):
        row = re.match(r'^\| `([A-Za-z]+)` \|', line)
        if row is None:
            continue
        name = row.group(1)
        cells = line.split('|')
        if name not in meanings or len(cells) != 6:
            raise CannotRun(f'the row of `{name}` is no row of a reason of the model with four cells')
        seen.append(name)
        meaning = TYPESCRIPT_MEANING[name][1] if name in TYPESCRIPT_MEANING else meanings[name]
        lines[index] = '|'.join([*cells[:3], f' {retries[name]} ', f' {meaning} ', ''])
    expected = {name for name in meanings if name not in WITHOUT_A_ROW}
    if set(seen) != expected or len(seen) != len(expected):
        raise CannotRun(f'the rows of the reasons are not those of the model: {sorted(expected.symmetric_difference(seen))}')
    return page[:start] + '\n'.join(lines) + page[end:]


def generate(page: str, types: str, catalog: str, meanings: dict[str, str], retries: dict[str, str]) -> str:
    """The page with every text that the program owns."""
    for label, union, retry in REASONS:
        codes = union_codes(types, union)
        page = with_line(page, label, f'- `{label}` ({len(codes)} codes, retry `{retry}`): {listed(codes)}.')
    family = union_codes(types, CALLER_TRANSACTION_UNION)
    page = with_line(page, CALLER_TRANSACTION_LABEL, f'- `{CALLER_TRANSACTION_LABEL}` carries one more family: {listed(family)}.')
    page = with_process_loss_codes(page, types, catalog)
    page = with_reasons(page, meanings, retries)
    return with_configuration_codes(page, union_codes(types, CONFIG_UNION))


def table_differences(page: str, types: str) -> list[str]:
    """One line for each table whose codes differ from its union, or that has a code twice."""
    differences: list[str] = []
    for heading, union, column in TABLES:
        start, end = section(page, heading)
        rows = re.findall(column, page[start:end], re.MULTILINE)
        in_table = set(rows)
        codes = set(union_codes(types, union))
        if in_table != codes:
            differences.append(f'{union}: the table lacks {sorted(codes - in_table)} and has too many {sorted(in_table - codes)}')
        repeated = sorted({code for code in rows if rows.count(code) > 1})
        if repeated:
            differences.append(f'{union}: the table repeats {repeated}')
    return differences


def main() -> int:
    parser = argparse.ArgumentParser(description='Write or check the code lists and the meanings of the TypeScript errors page.')
    mode = parser.add_mutually_exclusive_group(required=True)
    _ = mode.add_argument('--check', action='store_true', help='compare the page with the client and the model')
    _ = mode.add_argument('--write', action='store_true', help='write the code lists and the meanings of the page')
    _ = parser.add_argument('--types', type=Path, default=TYPES)
    _ = parser.add_argument('--catalog', type=Path, default=CATALOG)
    _ = parser.add_argument('--reasons', type=Path, default=MODEL)
    _ = parser.add_argument('--page', type=Path, default=PAGE)
    arguments = parser.parse_args()
    try:
        types = arguments.types.read_text()
        page = arguments.page.read_text()
        model = arguments.reasons.read_text()
        meanings = meanings_of(model)
        written = generate(page, types, arguments.catalog.read_text(), meanings, retries_of(model))
        differences = table_differences(page, types) + changed_meanings(meanings)
    except (CannotRun, OSError, tomllib.TOMLDecodeError) as problem:
        print(f'errors_reference_typescript: {problem}', file=sys.stderr)
        return EXIT_CANNOT_RUN
    if arguments.write:
        _ = arguments.page.write_text(written)
    elif written != page:
        differences.append('the page differs from the client or from the model: run --write')
    for line in differences:
        print(f'errors_reference_typescript: {line}', file=sys.stderr)
    return EXIT_DIFFERS if differences else EXIT_MATCHES


if __name__ == '__main__':
    sys.exit(main())
