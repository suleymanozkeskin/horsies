"""The names of the unit tests of a Rust crate, read from its source with no build.

A name is the path of its module and the name of its function, as the test program lists it: `signals::tests::a_test`.
The reader follows `mod name;` from the root file of the crate, with `#[path]`, and `mod name { ... }`. It does not read
`#[cfg]`: a test behind a feature counts as a test. A test that a macro of the crate makes has no function in the source.
The reader keeps the module of the macro call and the words in it, because a macro takes the name of its test as a word.
A module that the reader cannot read, because its file is not there or a macro makes it, leaves every name undecided.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Final

# No module path of a crate is this deep. A file that names itself with `#[path]` would never end.
DEEPEST_MODULE: Final[int] = 64

TOKEN: Final[re.Pattern[str]] = re.compile(
    r'(?P<line_comment>//[^\n]*)'
    r'|(?P<block_comment>/\*)'
    r'|(?P<raw_text>\bb?r(?P<hashes>#*)")'
    r'|(?P<text>b?"(?:\\.|[^"\\])*")'
    r"|(?P<character>b?'(?:\\(?:u\{[^}]*\}|x..|.)|[^\\'])')"
    r'|(?P<attribute>#!?\[)'
    r'|(?P<macro_rules>\bmacro_rules!\s*(?P<rules_name>\w+)\s*(?=[({\[]))'
    r'|(?P<macro_call>\b(?P<call_name>\w+)!\s*(?=[({\[]))'
    r'|(?P<module>\bmod\s+(?P<module_name>\w+)\s*(?P<module_end>[;{]))'
    r'|(?P<function>\bfn\s+(?P<function_name>\w+))'
    r'|(?P<open>[({\[])'
    r'|(?P<close>[)}\]])',
    re.DOTALL,
)
BLOCK_COMMENT_EDGE: Final[re.Pattern[str]] = re.compile(r'/\*|\*/')
TEST_ATTRIBUTE: Final[re.Pattern[str]] = re.compile(r'(?:\w+::)*test\b')
MACRO_WITH_TESTS: Final[re.Pattern[str]] = re.compile(r'#\[(?:\w+::)*test\b')
MODULE_OF_A_MACRO: Final[re.Pattern[str]] = re.compile(r'\bmod\s+[$\w]')
PATH_ATTRIBUTE: Final[re.Pattern[str]] = re.compile(r'path\s*=\s*"([^"]+)"')


class Match(Enum):
    """What the source says about a name filter. A filter matches a part of a name, as in the test program."""

    RUNS = 'a test that runs has the filter in its name'
    ONLY_IGNORED = 'only ignored tests have this filter in their names'
    UNDECIDED = 'a macro, or a module that is not in the source, can make a test with this filter in its name'
    NO_TEST = 'no test has this filter in its name'


@dataclass(frozen=True, slots=True)
class MacroCall:
    macro: str
    module: tuple[str, ...]
    words: frozenset[str]

    def can_make(self, name_filter: str) -> bool:
        """Whether a word of the call, as the name of a test in the module of the call, has the filter in its name."""
        return any(name_filter in '::'.join((*self.module, word)) for word in self.words)


@dataclass(frozen=True, slots=True)
class CrateTests:
    run: frozenset[str]
    ignored: frozenset[str]
    calls_that_make_tests: tuple[MacroCall, ...]
    unread_modules: tuple[str, ...]

    def match(self, name_filter: str) -> Match:
        if any(name_filter in name for name in self.run):
            return Match.RUNS
        if any(name_filter in name for name in self.ignored):
            return Match.ONLY_IGNORED
        if self.unread_modules or any(call.can_make(name_filter) for call in self.calls_that_make_tests):
            return Match.UNDECIDED
        return Match.NO_TEST


@dataclass(frozen=True, slots=True)
class SourceFile:
    path: Path
    module: tuple[str, ...]
    # The folder of the files of its modules: its own folder for a root file and for mod.rs, else the folder of its name.
    modules_in: Path


@dataclass(slots=True)
class Found:
    """What the walk over the files of one crate collects."""

    run: set[str]
    ignored: set[str]
    calls: list[MacroCall]
    macros_with_tests: set[str]
    macros_with_modules: set[str]
    unread_modules: list[str]


def next_token(text: str, position: int) -> re.Match[str] | None:
    """The next token at or behind `position`, without comments and without the inside of texts. None at the end."""
    while (token := TOKEN.search(text, position)) is not None:
        match token.lastgroup:
            case 'line_comment' | 'text' | 'character':
                position = token.end()
            case 'block_comment':
                position = end_of_block_comment(text, token.end())
            case 'raw_text':
                closing = text.find('"' + token['hashes'], token.end())
                position = len(text) if closing < 0 else closing + 1 + len(token['hashes'])
            case _:
                return token
    return None


def end_of_block_comment(text: str, start: int) -> int:
    """The end of a block comment whose inside begins at `start`. Rust allows a comment in a comment."""
    depth = 1
    for edge in BLOCK_COMMENT_EDGE.finditer(text, start):
        depth += 1 if edge[0] == '/*' else -1
        if depth == 0:
            return edge.end()
    return len(text)


def end_of_group(text: str, opening: int) -> int:
    """The position behind the bracket that closes the one at `opening`."""
    depth = 0
    position = opening
    while (token := next_token(text, position)) is not None:
        position = token.end()
        # A module and an attribute bring a bracket of their own.
        if token.lastgroup in ('open', 'attribute') or token['module_end'] == '{':
            depth += 1
        elif token.lastgroup == 'close':
            depth -= 1
            if depth == 0:
                return position
    return len(text)


def file_of_module(file: SourceFile, inside: tuple[str, ...], name: str, attributes: list[str]) -> SourceFile | None:
    """The file of `mod name;` that stands in the blocks `inside` of `file`. None when there is no such file."""
    module = (*file.module, *inside, name)
    folder = file.modules_in.joinpath(*inside)
    named = next((found[1] for attribute in attributes if (found := PATH_ATTRIBUTE.match(attribute))), None)
    if named is not None:
        path = (folder if inside else file.path.parent) / named
        return SourceFile(path, module, path.parent) if path.is_file() else None
    beside, of_folder = folder / f'{name}.rs', folder / name / 'mod.rs'
    if beside.is_file():
        return SourceFile(beside, module, folder / name)
    return SourceFile(of_folder, module, folder / name) if of_folder.is_file() else None


def read_file(file: SourceFile, found: Found) -> list[SourceFile]:
    """Puts the tests of one file into `found`, and gives the files of its modules."""
    text = file.path.read_text(encoding='utf-8')
    files: list[SourceFile] = []
    attributes: list[str] = []
    # One entry for each open bracket: the name of a module block, or None for any other bracket.
    blocks: list[str | None] = []
    position = 0
    while (token := next_token(text, position)) is not None:
        position = token.end()
        inside = tuple(block for block in blocks if block is not None)
        match token.lastgroup:
            case 'attribute':
                end = end_of_group(text, position - 1)
                attributes.append(text[position:end - 1].strip())
                position = end
            case 'macro_rules':
                end = end_of_group(text, position)
                if MACRO_WITH_TESTS.search(text, position, end):
                    makes_modules = MODULE_OF_A_MACRO.search(text, position, end) is not None
                    (found.macros_with_modules if makes_modules else found.macros_with_tests).add(token['rules_name'])
                position = end
            case 'macro_call' if None not in blocks:
                end = end_of_group(text, position)
                words = frozenset(re.findall(r'\w+', text[position:end]))
                found.calls.append(MacroCall(token['call_name'], (*file.module, *inside), words))
                position = end
            case 'module':
                name = token['module_name']
                if token['module_end'] == '{':
                    blocks.append(name)
                elif (child := file_of_module(file, inside, name, attributes)) is not None:
                    files.append(child)
                else:
                    found.unread_modules.append('::'.join((*file.module, *inside, name)))
                attributes.clear()
            case 'function':
                if any(TEST_ATTRIBUTE.match(attribute) for attribute in attributes):
                    ignored = any(re.match(r'ignore\b', attribute) for attribute in attributes)
                    name = '::'.join((*file.module, *inside, token['function_name']))
                    (found.ignored if ignored else found.run).add(name)
                attributes.clear()
            case 'open':
                blocks.append(None)
            case 'close' if blocks:
                blocks.pop()
            case _:
                pass
    return files


def read_crate(root: Path) -> CrateTests:
    """The unit tests of the crate whose root file is `root`. Raises ValueError for a module that holds itself."""
    found = Found(set(), set(), [], set(), set(), [])
    waiting = [SourceFile(root, (), root.parent)]
    while waiting:
        file = waiting.pop()
        if len(file.module) > DEEPEST_MODULE:
            raise ValueError(f'{file.path}: the module {"::".join(file.module)} holds itself')
        waiting.extend(read_file(file, found))
    found.unread_modules.extend('::'.join(call.module) for call in found.calls if call.macro in found.macros_with_modules)
    return CrateTests(
        frozenset(found.run),
        frozenset(found.ignored),
        tuple(call for call in found.calls if call.macro in found.macros_with_tests),
        tuple(found.unread_modules),
    )
