"""The code of our crates that stands in more than one crate of the native module.

    python3 -I .github/scripts/repeated_code.py <wheel or module> <linker map> [--limit <bytes>] [--show <rows>]

The core is divided into crates. rustc compiles the body of an async function again in each crate that awaits it, and thin LTO keeps
each copy. The linker map (`-Wl,-Map`) says which crate gave each part of the code. For each path of a function, all bytes but those
of the crate with the most count. An async function with the mark `#[compiled_once]` hides the type of its future and is compiled once.

It reads a 64-bit little-endian ELF file with its symbol table, and the map of GNU ld or of lld. The build must use thin LTO: fat LTO
puts all crates into one object, and the program refuses that map.
Exit status 1: the count is above the limit, or a file cannot be read.
"""

from __future__ import annotations

import argparse
import bisect
import collections
import re
import struct
import sys
import zipfile
from dataclasses import dataclass
from pathlib import Path

SECTION_HEADER_OFFSET = 0x28
SECTION_HEADER_SIZES = 0x3A
SYMBOL_TABLE = 2
SYMBOL_BYTES = 24
FUNCTION = 2
# The end of a legacy symbol name: the hash is another one in each crate. LLVM can add a number of its own.
HASH = re.compile(r'17h[0-9a-f]{16}E(?:\.llvm\.\d+)?$')
OWN_CRATE = re.compile(r'perennial|_core$')
# GNU ld: ` .text.<name>  0x<address>  0x<size>  <file>`, with a line break after a long name. lld: `<address> <load address> <size> <align> <file>:(.text...)`.
GNU_PART = re.compile(r'\s*\.text\S*\s+0x([0-9a-f]+)\s+0x([0-9a-f]+)\s+(\S+)')
GNU_NAME_ALONE = re.compile(r'\s*\.text\S+\s*$')
GNU_REST = re.compile(r'\s+0x([0-9a-f]+)\s+0x([0-9a-f]+)\s+(\S+)')
LLD_PART = re.compile(r'\s*([0-9a-f]+)\s+[0-9a-f]+\s+([0-9a-f]+)\s+\d+\s+(\S+):\(\.text')
# rustc with LTO: `<module>.<crate>-<hash>.<crate>.<hash>-cgu.0.rcgu.o.rcgu.o`; the module itself: `<module>.<module>.<hash>-cgu.0.rcgu.o`.
OBJECT_OF_CRATE = re.compile(r'[A-Za-z_]\w*\.([A-Za-z_]\w*)[-.].*\.rcgu\.o')


@dataclass(frozen=True, slots=True)
class Refused:
    """The file is not one that this program can read."""

    cause: str


@dataclass(frozen=True, slots=True)
class Part:
    """A part of the code and the crate that gave it."""

    start: int
    end: int
    crate: str


@dataclass(frozen=True, slots=True)
class Repeated:
    """A path whose code stands in more than one of our crates, and the bytes of all but the crate with the most."""

    path: str
    crates: tuple[str, ...]
    extra_bytes: int


def module_bytes(path: Path) -> bytes | Refused:
    """The native module: the file itself, or the one `.so` file of a wheel."""
    if path.suffix != '.whl':
        return path.read_bytes()
    with zipfile.ZipFile(path) as wheel:
        modules = [name for name in wheel.namelist() if name.endswith('.so')]
        if len(modules) != 1:
            return Refused(f'{path.name} holds {len(modules)} native modules, not one')
        return wheel.read(modules[0])


def functions(data: bytes) -> list[tuple[str, int, int]] | Refused:
    """The path, the address and the size of each function symbol."""
    if data[:6] != b'\x7fELF\x02\x01':
        return Refused('it is no 64-bit little-endian ELF file')
    (table,) = struct.unpack_from('<Q', data, SECTION_HEADER_OFFSET)
    entry_size, count, _names = struct.unpack_from('<HHH', data, SECTION_HEADER_SIZES)
    sections: list[tuple[int, int, int, int]] = []
    for index in range(count):
        at = table + index * entry_size
        (kind,) = struct.unpack_from('<I', data, at + 4)
        offset, size, link = struct.unpack_from('<QQI', data, at + 24)
        sections.append((kind, offset, size, link))
    symbols = next((section for section in sections if section[0] == SYMBOL_TABLE), None)
    if symbols is None:
        return Refused('it has no symbol table: a stripped module shows no copies')
    _kind, start, length, link = symbols
    texts = sections[link][1]
    found: list[tuple[str, int, int]] = []
    for at in range(start, start + length, SYMBOL_BYTES):
        name, info, _other, _section, address, size = struct.unpack_from('<IBBHQQ', data, at)
        if info & 0xF == FUNCTION and size:
            text = data[texts + name : data.index(b'\0', texts + name)].decode('utf-8', 'replace')
            found.append((HASH.sub('', text), address, size))
    return found


def crate_of(file: str) -> str:
    """The crate of an object file, or the name of the file when rustc did not make it for a crate."""
    name = file.rsplit('(', 1)[-1] if '(' in file else file.rsplit('/', 1)[-1]
    own = OBJECT_OF_CRATE.match(name)
    return own[1] if own else name


def parts(table: str) -> tuple[Part, ...] | Refused:
    """The parts of the code in a linker map, by address."""
    found: list[Part] = []
    name_alone = False
    for line in table.splitlines():
        part = LLD_PART.match(line) or GNU_PART.match(line) or (GNU_REST.match(line) if name_alone else None)
        name_alone = GNU_NAME_ALONE.match(line) is not None
        if part is None:
            continue
        start, size = int(part[1], 16), int(part[2], 16)
        if start and size:
            found.append(Part(start, start + size, crate_of(part[3])))
    if not found:
        return Refused('it names no part of the code: its form is not the one of GNU ld or lld')
    own = {part.crate for part in found if OWN_CRATE.match(part.crate)}
    if not own:
        return Refused('it names no crate of ours: the names of the object files have another form')
    if len(own) == 1:
        return Refused(f'all code of ours stands in one object, {own.pop()}: with fat LTO the map does not show the crates')
    return tuple(sorted(found, key=lambda part: part.start))


def repeated(symbols: list[tuple[str, int, int]], table: tuple[Part, ...]) -> tuple[Repeated, ...]:
    """Each path in more than one of our crates, the largest number of extra bytes first. Two symbols at one address are one function."""
    starts = [part.start for part in table]
    sizes: dict[str, dict[str, int]] = collections.defaultdict(lambda: collections.defaultdict(int))
    seen: set[int] = set()
    for path, address, size in symbols:
        at = bisect.bisect_right(starts, address) - 1
        if address in seen or at < 0 or address >= table[at].end or OWN_CRATE.match(table[at].crate) is None:
            continue
        seen.add(address)
        sizes[path][table[at].crate] += size
    rows = [
        Repeated(path, tuple(sorted(of_path)), sum(of_path.values()) - max(of_path.values()))
        for path, of_path in sizes.items()
        if len(of_path) > 1
    ]
    return tuple(sorted(rows, key=lambda row: (-row.extra_bytes, row.path)))


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or '').split('\n', 1)[0])
    parser.add_argument('file', type=Path)
    parser.add_argument('map', type=Path)
    parser.add_argument('--limit', type=int, help='the most bytes that may stand in more than one crate')
    parser.add_argument('--show', type=int, default=15, help='how many paths it prints')
    arguments = parser.parse_args()
    data = module_bytes(arguments.file)
    symbols = data if isinstance(data, Refused) else functions(data)
    if isinstance(symbols, Refused):
        print(f'::error::{arguments.file}: {symbols.cause}')
        return 1
    table = parts(arguments.map.read_text(encoding='utf-8', errors='replace'))
    if isinstance(table, Refused):
        print(f'::error::{arguments.map}: {table.cause}')
        return 1
    rows = repeated(symbols, table)
    total = sum(row.extra_bytes for row in rows)
    print(f'{total:,} bytes of code stand in more than one crate, in {len(rows):,} paths')
    for row in rows[: arguments.show]:
        print(f'  {row.extra_bytes:>9,}  {row.path}  in {", ".join(row.crates)}')
    if arguments.limit is not None and total > arguments.limit:
        print(f'::error::{total:,} bytes of code stand in more than one crate; the limit is {arguments.limit:,}. An async function above the first paths needs the mark #[compiled_once]')
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
