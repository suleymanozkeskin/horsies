"""The count of the code that stands in more than one crate, on small ELF files that the test makes."""

from __future__ import annotations

import struct
import sys
import zipfile
from pathlib import Path

import pytest
import repeated_code

A, B = 'h0123456789abcdef', 'hfedcba9876543210'
GNU = """
 .text.unlikely.x
                0x0000000000001000      0x100 /t/m.perennial_core-1a.perennial_core.2b-cgu.0.rcgu.o.rcgu.o
 .text          0x0000000000002000      0x100 /t/m.perennial_core_worker-1a.perennial_core_worker.2b-cgu.0.rcgu.o.rcgu.o
 .text          0x0000000000003000      0x100 /t/m.tokio-1a.tokio.2b-cgu.0.rcgu.o.rcgu.o
 .text          0x0000000000004000      0x100 /usr/lib/crti.o
"""
LLD = """
            1000             1000      100    16 /t/m.perennial_core-1a.perennial_core.2b-cgu.0.rcgu.o.rcgu.o:(.text.x)
            2000             2000      100    16 /t/m.perennial_core_worker-1a.perennial_core_worker.2b-cgu.0.rcgu.o.rcgu.o:(.text.x)
            3000             3000      100    16 /t/m.tokio-1a.tokio.2b-cgu.0.rcgu.o.rcgu.o:(.text.x)
"""


def module(*symbols: tuple[str, int, int]) -> bytes:
    """An ELF file with these function symbols: a name, an address and a size."""
    names, table = b'\0', b''
    for name, address, size in symbols:
        table += struct.pack('<IBBHQQ', len(names), 2, 0, 1, address, size)
        names += name.encode() + b'\0'
    start = 64
    heads = struct.pack('<IIQQQQIIQQ', 0, 2, 0, 0, start, len(table), 1, 0, 8, 24)
    heads += struct.pack('<IIQQQQIIQQ', 0, 3, 0, 0, start + len(table), len(names), 0, 0, 1, 0)
    head = b'\x7fELF\x02\x01\x01' + bytes(9) + struct.pack('<HHIQQQIHHHHHH', 3, 62, 1, 0, 0, start + len(table) + len(names), 0, 64, 0, 0, 64, 2, 0)
    return head + table + names + heads


def symbol(path: str, hash_: str) -> str:
    return f'_ZN{len(path)}{path}17{hash_}E'


def run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, data: bytes, table: str, *options: str, wheel: bool = False) -> int:
    file = tmp_path / ('m.whl' if wheel else 'm.so')
    if wheel:
        with zipfile.ZipFile(file, 'w') as archive:
            archive.writestr('perennial/_core.abi3.so', data)
    else:
        file.write_bytes(data)
    (tmp_path / 'm.map').write_text(table, encoding='utf-8')
    monkeypatch.setattr(sys, 'argv', ['repeated_code.py', str(file), str(tmp_path / 'm.map'), *options])
    return repeated_code.main()


@pytest.mark.parametrize('table', [GNU, LLD], ids=['GNU ld', 'lld'])
@pytest.mark.parametrize('wheel', [False, True], ids=['module', 'wheel'])
def test_a_body_in_two_crates_counts_all_but_the_largest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], table: str, wheel: bool
) -> None:
    data = module((symbol('run', A), 0x1000, 60), (symbol('run', B), 0x2000, 80), (symbol('alone', A), 0x1040, 16))
    assert run(tmp_path, monkeypatch, data, table, '--limit', '60', wheel=wheel) == 0
    assert '60 bytes of code stand in more than one crate, in 1 paths' in capsys.readouterr().out
    assert run(tmp_path, monkeypatch, data, table, '--limit', '59', wheel=wheel) == 1
    assert 'the limit is 59' in capsys.readouterr().out


def test_two_types_in_one_crate_a_library_and_a_folded_copy_do_not_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    data = module(
        (symbol('of_two_types', A), 0x1000, 16),
        (symbol('of_two_types', B), 0x1010, 16),
        (symbol('poll', A), 0x1020, 16),
        (symbol('poll', B), 0x3000, 16),
        (symbol('folded', A), 0x1030, 16),
        (symbol('folded', B), 0x1030, 16),
    )
    assert run(tmp_path, monkeypatch, data, GNU, '--limit', '0') == 0
    assert '0 bytes of code stand in more than one crate' in capsys.readouterr().out


@pytest.mark.parametrize(
    ('data', 'table', 'cause'),
    [
        (b'no module', GNU, 'no 64-bit little-endian ELF file'),
        (module()[:0x3C] + b'\0\0' + module()[0x3E:], GNU, 'no symbol table'),
        (module((symbol('run', A), 0x1000, 1)), 'nothing', 'names no part of the code'),
        (module((symbol('run', A), 0x1000, 1)), ' .text 0x1000 0x10 /usr/lib/crti.o', 'names no crate of ours'),
        (module((symbol('run', A), 0x1000, 1)), ' .text 0x1000 0x10 /t/m._core-1a._core.2b-cgu.0.rcgu.o', 'all code of ours stands in one object, _core'),
    ],
    ids=['no ELF file', 'stripped', 'no map', 'no crate of ours', 'fat LTO'],
)
def test_a_file_that_cannot_be_read_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], data: bytes, table: str, cause: str
) -> None:
    assert run(tmp_path, monkeypatch, data, table) == 1
    assert cause in capsys.readouterr().out
