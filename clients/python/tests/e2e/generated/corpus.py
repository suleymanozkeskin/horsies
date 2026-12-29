"""The corpus: saved cases, each with its text, the reason it is kept and the date (design 5, "from a shrunk case").

One JSON file per case in `corpus/`. A file has the fields of `CorpusEntry`; the case text is stored as JSON, not as a string,
so a diff shows what changed. An `open` entry is a case that fails on this build with a known finding: it runs as a strict
expected failure. A `fixed` entry is a case that must pass.
"""

from __future__ import annotations

import json
import pathlib
from dataclasses import dataclass
from datetime import date
from typing import Final, Literal, cast

from tests.e2e.generated.case import Case, JsonValue, canonical_json, encode_value, parse_case
from tests.e2e.generated.signature import Signature
from tests.e2e.generated.checks import InvariantName

CORPUS_FOLDER: Final = pathlib.Path(__file__).parent / 'corpus'
CorpusStatus = Literal['open', 'fixed']


@dataclass(frozen=True, slots=True)
class CorpusEntry:
    """`target` is the finding that the case is kept for. `known` is every signature that the case showed when it was saved
    (the target and the findings that come with it): a failure with a signature outside the union of `known` of the open
    entries is a new finding. `reason` says why the case is kept (the finding, or why a fixed case stays). `status` `open`:
    the finding is in the engine of this build."""

    name: str
    case: Case
    target: Signature
    known: tuple[Signature, ...]
    reason: str
    saved_on: date
    status: CorpusStatus


class CorpusFileError(Exception):
    """A corpus file that cannot be read as an entry: names the file and the cause."""

    def __init__(self, path: pathlib.Path, cause: str) -> None:
        super().__init__(f'corpus file {path.name}: {cause}')
        self.path = path
        self.cause = cause


def signature_json(signature: Signature) -> JsonValue:
    return {
        'invariant': signature.invariant,
        'subject_kind': signature.subject_kind,
        'engine_code': signature.engine_code,
        'difference': signature.difference,
    }


def signature_from(data: object, where: str) -> Signature:  # SAFETY: the value is read from a corpus file (JSON data of any type); the function checks its type before it reads it
    if not isinstance(data, dict):
        raise ValueError(f'{where}: a signature is an object')
    fields = cast('dict[str, object]', data)  # SAFETY: the value is read from a corpus file (JSON data of any type); the function checks its type before it reads it
    invariant, kind = fields['invariant'], fields['subject_kind']
    code, difference = fields['engine_code'], fields['difference']
    if not isinstance(invariant, str) or not isinstance(kind, str):
        raise ValueError(f'{where}: a signature has an invariant and a subject kind as text')
    if not (code is None or isinstance(code, str)) or not (difference is None or isinstance(difference, str)):
        raise ValueError(f'{where}: the engine code and the difference are text or null')
    return Signature(cast('InvariantName', invariant), kind, code, difference)  # SAFETY: the corpus file stores the invariant by its name; the cast gives the name its closed type


def entry_text(entry: CorpusEntry) -> str:
    """The file text of an entry: indented JSON, sorted keys, a final newline."""
    data: dict[str, JsonValue] = {
        'name': entry.name,
        'status': entry.status,
        'saved_on': entry.saved_on.isoformat(),
        'reason': entry.reason,
        'target': signature_json(entry.target),
        'known': [signature_json(s) for s in entry.known],
        'case': encode_value(entry.case),
    }
    return json.dumps(data, indent=2, sort_keys=True, ensure_ascii=True) + '\n'


def parse_entry(path: pathlib.Path) -> CorpusEntry:
    """Reads one corpus file. Raises `CorpusFileError` when the file is not a valid entry."""
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as failure:
        raise CorpusFileError(path, f'cannot be read: {failure}') from failure
    if not isinstance(data, dict):
        raise CorpusFileError(path, 'is not a JSON object')
    fields = cast('dict[str, object]', data)  # SAFETY: the value is read from a corpus file (JSON data of any type); the function checks its type before it reads it
    try:
        name, status, saved_on, reason = fields['name'], fields['status'], fields['saved_on'], fields['reason']
        known = fields['known']
        if not (isinstance(name, str) and isinstance(reason, str) and isinstance(saved_on, str) and isinstance(known, list)):
            raise ValueError('name, reason, saved_on are text and known is a list')
        if status not in ('open', 'fixed'):
            raise ValueError(f'status {status!r} is not open or fixed')
        if name != path.stem:
            raise ValueError(f'name {name!r} is not the file name {path.stem!r}')
        case = parse_case(json.dumps(fields['case']))
        return CorpusEntry(
            name=name,
            case=case,
            target=signature_from(fields['target'], 'target'),
            known=tuple(signature_from(k, 'known') for k in cast('list[object]', known)),  # SAFETY: the value is read from a corpus file (JSON data of any type); the function checks its type before it reads it
            reason=reason,
            saved_on=date.fromisoformat(saved_on),
            status=status,
        )
    except (KeyError, ValueError) as failure:
        raise CorpusFileError(path, f'is not a valid entry: {failure!r}') from failure


def load_corpus(folder: pathlib.Path = CORPUS_FOLDER) -> tuple[CorpusEntry, ...]:
    """Every entry of the folder, by file name. Raises `CorpusFileError` on the first bad file. An absent folder is an empty corpus."""
    if not folder.is_dir():
        return ()
    return tuple(parse_entry(path) for path in sorted(folder.glob('*.json')))


def save_entry(entry: CorpusEntry, folder: pathlib.Path = CORPUS_FOLDER) -> pathlib.Path:
    """Writes the entry as `<name>.json`; replaces the file of that name. Returns the path."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f'{entry.name}.json'
    path.write_text(entry_text(entry), encoding='utf-8')
    assert canonical_json(parse_entry(path).case) == canonical_json(entry.case), f'{path}: the case did not survive the file'
    return path


def known_open_signatures(entries: tuple[CorpusEntry, ...]) -> frozenset[Signature]:
    """The union of `known` of the open entries: findings that the engine of this build is known to have."""
    return frozenset(s for e in entries if e.status == 'open' for s in e.known)
