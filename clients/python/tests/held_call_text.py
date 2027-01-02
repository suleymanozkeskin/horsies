"""The text form of a held call (`dc_...`), made from the members that stand beside it in an answer of the core.

The clients read the members and pass the text on as it is, so none of them can make the text. The core test
`recorded_answers.rs` reads each text and compares it with its members: a text with other facts fails there. The layout is
the one of `DeferredCallRecord::to_text` (`core/store/src/broker/outbox.rs`) in the envelope of `encode_text_form`
(`core/store/src/broker/repeat.rs`).
"""

from __future__ import annotations

import base64
import hashlib
import uuid
from collections.abc import Mapping
from typing import Final

from tests.json_values import Json, JsonObject, object_of, objects_of, text_of, whole_number_of

_CHECKSUM_DOMAIN: Final[bytes] = b'perennial.text_form.v1\0'
_ENVELOPE: Final[bytes] = bytes([1, 8])
"""The version of the text forms and the number of the kind `HeldCall`."""

_RECORD_VERSION: Final[int] = 5

_STORAGES: Final[tuple[str, ...]] = ('same_database_inline', 'same_database_held', 'separate_app_outbox')
_VERBS: Final[tuple[str, ...]] = (
    'task_send',
    'task_send_keyed',
    'task_send_batch',
    'task_send_batch_keyed',
    'task_rerun',
    'task_rerun_keyed',
    'workflow_start',
    'workflow_start_keyed',
    'workflow_start_batch',
    'workflow_start_batch_keyed',
    'workflow_rerun',
    'workflow_rerun_keyed',
    'signal',
    'signal_or_start',
)
"""The storages and the verbs in the order of their numbers, which start at 1."""

_FORMS: Final[Mapping[str, int]] = {'graph': 1, 'durable_function': 2}


def _number_in(names: tuple[str, ...], tagged: Json) -> int:
    return names.index(text_of(object_of(tagged)['kind'])) + 1


def _name(text: Json) -> bytes:
    encoded = text_of(text).encode('utf-8')
    return len(encoded).to_bytes(4, 'big') + encoded


def _uuid(text: Json) -> bytes:
    return uuid.UUID(text_of(text)).bytes


def _run(entry: JsonObject) -> bytes:
    match text_of(entry['kind']):
        case 'in_class':
            return b'\x01' + _uuid(entry['run']) + whole_number_of(entry['retention_class_id']).to_bytes(2, 'big')
        case 'not_yet_found':
            return b'\x02' + _uuid(entry['call'])
        case other:
            raise AssertionError(f'a held call names a run of the unknown kind {other!r}')


def _form(tagged: Json) -> bytes:
    return bytes([_FORMS[text_of(object_of(tagged)['kind'])]])


def _definition(definition: JsonObject) -> bytes:
    match text_of(definition['kind']):
        case 'task':
            return b'\x01' + _name(definition['task_name'])
        case 'workflow':
            version = whole_number_of(definition['version']).to_bytes(2, 'big')
            return b'\x02' + _name(definition['workflow_name']) + version + _form(definition['form'])
        case 'signal_target':
            return b'\x03'
        case 'task_by_id':
            return b'\x04'
        case 'workflow_by_id':
            return b'\x05' + _form(definition['form'])
        case other:
            raise AssertionError(f'a held call has a definition of the unknown kind {other!r}')


def held_call_text(call: JsonObject, caller_transaction: int | None) -> str:
    """The text of the held call `call`. `caller_transaction`: the id of the transaction that holds it on the Perennial
    database; `None` for a call that no such transaction holds."""
    runs = objects_of(call['runs'])
    record = b''.join((
        bytes([_RECORD_VERSION, _number_in(_STORAGES, call['storage']), _number_in(_VERBS, call['verb'])]),
        _name(call['app_database']),
        _uuid(call['command_id']),
        b'\x00' if caller_transaction is None else b'\x01' + caller_transaction.to_bytes(8, 'big'),
        len(runs).to_bytes(2, 'big'),
        *map(_run, runs),
        _definition(object_of(call['definition'])),
    ))
    raw = _ENVELOPE + record
    checksum = hashlib.sha256(_CHECKSUM_DOMAIN + raw).digest()[:4]
    return 'dc_' + base64.urlsafe_b64encode(raw + checksum).decode('ascii').rstrip('=')
