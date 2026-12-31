"""The native encoder holds each value that it still has to write, a type plan takes only a class as the class of a dataclass, and the module tells the interpreter that it needs the GIL."""

from __future__ import annotations

import ctypes
import os
import pathlib
import subprocess
import sys
from dataclasses import dataclass
from typing import Final

import pytest

import perennial._core as _core
from perennial.core import codec_plan

_PY_CLIENT_DIR: Final = pathlib.Path(__file__).resolve().parents[2]

_PROGRAM: Final = """
import sys
from dataclasses import dataclass
from datetime import datetime, time, timedelta, tzinfo

from perennial.core.codec_plan import encode_typed_bytes

FIRST_FIELD, CHANGE = sys.argv[1:]

class ZoneThatChangesTheRecord(tzinfo):
    calls = 0

    def utcoffset(self, _moment):
        type(self).calls += 1
        if CHANGE == 'replaces':
            record.note = 'a later note'
        else:
            vars(record).pop('note', None)
        return timedelta(hours=1)

    def dst(self, _moment):
        return timedelta(0)

@dataclass
class WithDatetime:
    at: datetime
    note: str

@dataclass
class WithTime:
    at: time
    note: str

zone = ZoneThatChangesTheRecord()
# The record has the only reference to the text: it is made at run time, and no constant holds it.
if FIRST_FIELD == 'datetime':
    record = WithDatetime(datetime(2026, 5, 4, 9, 30, tzinfo=zone), '-'.join(['the first note'] * 3))
else:
    record = WithTime(time(9, 30, tzinfo=zone), '-'.join(['the first note'] * 3))
# The look makes the `__dict__` of the record, from which the encoder then reads.
assert list(vars(record)) == ['at', 'note']
encoded = encode_typed_bytes(record, type(record))
assert ZoneThatChangesTheRecord.calls > 0, 'the encode ran no code of the zone'
print(encoded.value.decode())
"""


@pytest.mark.parametrize('change', ['replaces', 'removes'])
@pytest.mark.parametrize(
    ('first_field', 'written'),
    [('datetime', '"2026-05-04T08:30:00+00:00"'), ('time', '"09:30:00+01:00"')],
)
def test_a_zone_that_changes_the_record_during_its_encode_frees_no_value_that_the_encoder_still_writes(
    first_field: str, written: str, change: str
) -> None:
    # The allocator of the debug mode fills freed memory, so a read of a freed value ends the process.
    environment = os.environ | {
        'PYTHONMALLOC': 'debug',
        'PYTHONPATH': str(_PY_CLIENT_DIR),
    }
    ended = subprocess.run(
        [sys.executable, '-c', _PROGRAM, first_field, change],
        env=environment,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert ended.returncode == 0, ended.stderr
    note = '-'.join(['the first note'] * 3)
    assert ended.stdout.strip() == f'{{"at":{written},"note":"{note}"}}'


@dataclass
class _Point:
    x: int


def test_a_type_plan_refuses_a_dataclass_whose_class_is_not_a_class() -> None:
    # The descriptors that the package gives the native plan, with an instance in the place of the class.
    # `dataclasses.is_dataclass` is true for both, and the native plan reads the type slots of that object.
    builder = codec_plan._PlanBuilder()  # pyright: ignore[reportPrivateUsage]  # SAFETY: the package has no public name for the descriptors of a plan
    root = builder.compile(_Point)
    builder.finish()
    descriptor = builder.nodes[root]
    assert descriptor['kind'] == 'dataclass'
    # The native plan reads the type slots only for a plain class.
    assert descriptor['plain_dict_access'] is True
    descriptor['cls'] = _Point(1)
    helpers = codec_plan._codec_helpers()  # pyright: ignore[reportPrivateUsage]  # SAFETY: the package has no public name for the helpers of a plan
    with pytest.raises(TypeError):
        _core.TypePlan(builder.nodes, root, helpers, False, False)


class _ModuleSlot(ctypes.Structure):
    _fields_ = [('slot', ctypes.c_int), ('value', ctypes.c_void_p)]


class _ModuleDefinition(ctypes.Structure):
    """`PyModuleDef` of CPython 3.13 and 3.14, up to its slots."""

    _fields_ = [
        ('object_head', ctypes.c_byte * object.__basicsize__),
        ('m_init', ctypes.c_void_p),
        ('m_index', ctypes.c_ssize_t),
        ('m_copy', ctypes.c_void_p),
        ('m_name', ctypes.c_char_p),
        ('m_doc', ctypes.c_char_p),
        ('m_size', ctypes.c_ssize_t),
        ('m_methods', ctypes.c_void_p),
        ('m_slots', ctypes.POINTER(_ModuleSlot)),
    ]


_SLOT_OF_THE_GIL: Final = 4
"""`Py_mod_gil`. Its value is `Py_MOD_GIL_USED`, a null pointer, or `Py_MOD_GIL_NOT_USED`, 1."""


def test_the_module_tells_the_interpreter_that_it_needs_the_gil() -> None:
    definition_of = ctypes.pythonapi.PyModule_GetDef
    definition_of.argtypes = [ctypes.py_object]
    definition_of.restype = ctypes.POINTER(_ModuleDefinition)
    definition = definition_of(_core).contents
    assert definition.m_name == b'_core'
    values: list[int | None] = []
    for place in range(32):
        entry = definition.m_slots[place]
        if entry.slot == 0:
            break
        if entry.slot == _SLOT_OF_THE_GIL:
            values.append(entry.value)
    assert values == [None], 'the slot stands there once, with Py_MOD_GIL_USED'
