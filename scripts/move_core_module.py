"""Moves modules of the core to another module path or to another crate of the core, and writes their new paths everywhere.

    python3 -I scripts/move_core_module.py [--write] <old>=<new> [<old>=<new> ...]

`<old>` and `<new>` are module paths with an optional crate before them; without one, the crate is perennial-core:
- another place in the same crate:   core::history=history
- another crate:                     broker=perennial-core-store:broker

All moves of one call are one change. The crate and the parent module of `<new>` must exist. Without `--write` the program only
prints what it would do.

It writes:
- the files of the module with everything in its folder, the `mod` line in the new parent, and a `pub use` at the old place of a
  module that other crates can name;
- each `crate::`, `self::`, `super::` and crate path in the sources of all crates below core/, in code and in comments; a `use`
  item whose leaves go to different places becomes one item for each place;
- the path of each `include_str!`, `include_bytes!` and `include!` with one literal;
- each `core/.../src/...` path in the tracked files of the repository;
- the package, its features and the test names of a `-p <crate>` command in ci/, .github/, scripts/ and faults/; a feature
  that the new crate does not have leaves the command, with a note;
- the package and the test name of each unit test of the core in faults/manifest.toml;
- the two files of the layer rule (core/tests/fixtures/layers/).

It prints a note for each place that it cannot decide. It opens no item (the compiler names those), makes no crate, and does not
format: run `cargo fmt --all` after it.
Exit codes: 0 the change is printed or written, 2 a move is refused; nothing is written then.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import tomllib
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[1]
EXIT_REFUSED: Final[int] = 2
CORE: Final[str] = 'perennial-core'
CRATE_LIST: Final[str] = 'core/tests/fixtures/crates.toml'
LAYER_FILE: Final[str] = 'core/tests/fixtures/layers/modules.toml'
KNOWN_USES_FILE: Final[str] = 'core/tests/fixtures/layers/known_upward_uses.txt'
REVERT_CHECKS: Final[str] = 'ci/revert-checks.toml'
FAULT_MANIFEST: Final[str] = 'faults/manifest.toml'
FOLDERS_WITH_COMMANDS: Final[tuple[str, ...]] = ('ci/', '.github/', 'scripts/', 'faults/')
# The keywords that can stand directly before a path.
KEYWORDS: Final[frozenset[str]] = frozenset(
    {'as', 'dyn', 'else', 'for', 'if', 'impl', 'in', 'match', 'mut', 'move', 'ref', 'return', 'where', 'while'},
)
INCLUDE_MACROS: Final[frozenset[str]] = frozenset({'include_str', 'include_bytes', 'include'})


class Cause(Enum):
    """Why a move is refused."""

    NOT_A_MOVE = 'is not of the form <old>=<new>'
    NO_SUCH_CRATE = 'names no crate below core/'
    NO_SUCH_MODULE = 'names no module'
    NO_FILE_OF_ITS_OWN = 'has no file of its own: it stands inside the file of its parent'
    HAS_A_PATH_ATTRIBUTE = 'has a #[path] attribute, so its file does not follow from its name'
    NO_PARENT = 'has no parent module at its new place'
    PLACE_TAKEN = 'would take the place of a module that exists'


@dataclass(frozen=True, slots=True)
class Refused:
    subject: str
    cause: Cause


@dataclass(frozen=True, slots=True)
class ModuleId:
    crate: str
    path: tuple[str, ...]

    def __str__(self) -> str:
        return f'{self.crate}:{"::".join(self.path)}'

    def child(self, name: str) -> ModuleId:
        return ModuleId(self.crate, (*self.path, name))


@dataclass(frozen=True, slots=True)
class Crate:
    name: str
    # The source folder, from the root of the repository, without a `/` at its end.
    source: str

    @property
    def library(self) -> str:
        return self.name.replace('-', '_')


class Kind(Enum):
    WORD = 'word'
    TEXT = 'text'
    MARK = 'mark'


@dataclass(frozen=True, slots=True)
class Token:
    kind: Kind
    text: str
    start: int
    end: int


@dataclass(frozen=True, slots=True)
class Lexed:
    tokens: list[Token]
    # The places of the comments: start and end.
    comments: list[tuple[int, int]]


_LEXEME: Final[re.Pattern[str]] = re.compile(
    r"""(?P<space>\s+)
      | (?P<comment>//[^\n]*)
      | (?P<raw>b?c?r(?P<hashes>\#*)".*?"(?P=hashes))
      | (?P<text>[bc]?"(?:[^"\\]|\\.)*"|b?'(?:[^'\\\n]|\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.))')
      | (?P<lifetime>'[A-Za-z_]\w*)
      | (?P<word>(?:r\#)?[A-Za-z_]\w*)
      | (?P<number>\d\w*(?:\.\d\w*)?)
      | (?P<mark>::|\.\.=?|.)""",
    re.VERBOSE | re.DOTALL,
)
_BLOCK_COMMENT_MARK: Final[re.Pattern[str]] = re.compile(r'/\*|\*/')


def _end_of_block_comment(source: str, start: int) -> int:
    depth = 0
    for mark in _BLOCK_COMMENT_MARK.finditer(source, start):
        depth += 1 if mark.group() == '/*' else -1
        if depth == 0:
            return mark.end()
    return len(source)


def lex(source: str) -> Lexed:
    tokens: list[Token] = []
    comments: list[tuple[int, int]] = []
    at = 0
    while at < len(source):
        if source.startswith('/*', at):
            end = _end_of_block_comment(source, at)
            comments.append((at, end))
            at = end
            continue
        found = _LEXEME.match(source, at)
        assert found is not None, 'the last form takes every character'
        match found.lastgroup:
            case 'space':
                pass
            case 'comment':
                comments.append(found.span())
            case 'word':
                tokens.append(Token(Kind.WORD, found.group(), *found.span()))
            case 'mark':
                tokens.append(Token(Kind.MARK, found.group(), *found.span()))
            case _:
                tokens.append(Token(Kind.TEXT, found.group(), *found.span()))
        at = found.end()
    return Lexed(tokens, comments)


def _group_end(tokens: Sequence[Token], at: int) -> int:
    """The index after the group that opens at `at`."""
    depth = 0
    for index in range(at, len(tokens)):
        if tokens[index].kind is Kind.MARK:
            if tokens[index].text in '([{':
                depth += 1
            elif tokens[index].text in ')]}':
                depth -= 1
                if depth == 0:
                    return index + 1
    return len(tokens)


def _group_start(tokens: Sequence[Token], at: int) -> int:
    """The index of the token that opens the group whose last token is at `at`."""
    depth = 0
    for index in range(at, -1, -1):
        if tokens[index].kind is Kind.MARK:
            if tokens[index].text in ')]}':
                depth += 1
            elif tokens[index].text in '([{':
                depth -= 1
                if depth == 0:
                    return index
    return 0


@dataclass(frozen=True, slots=True)
class ItemHead:
    """What stands before the keyword of an item: indexes of tokens."""

    first: int
    visibility: int


def _head_of(tokens: Sequence[Token], keyword: int) -> ItemHead:
    at = keyword
    if at >= 1 and tokens[at - 1].text == ')':
        opening = _group_start(tokens, at - 1)
        if opening >= 1 and tokens[opening - 1].text == 'pub':
            at = opening - 1
    elif at >= 1 and tokens[at - 1].text == 'pub':
        at -= 1
    visibility = at
    while at >= 2 and tokens[at - 1].text == ']':
        opening = _group_start(tokens, at - 1)
        if opening < 1 or tokens[opening - 1].text != '#':
            break
        at = opening - 1
    return ItemHead(at, visibility)


@dataclass(frozen=True, slots=True)
class Declaration:
    """A `mod` item: its place in the file of its parent, as indexes of tokens. `end` is after its last token."""

    head: ItemHead
    keyword: int
    end: int


@dataclass(slots=True)
class Module:
    file: str
    # The folder of the files of its children.
    folder: str
    # The tokens of the module in its file: first, and after the last one.
    span: tuple[int, int]
    inline: bool
    # Whether other crates can name it.
    public: bool
    children: dict[str, Declaration] = field(default_factory=dict[str, Declaration])


@dataclass(slots=True)
class World:
    """The crates below core/ with their modules, and the text of each of their source files."""

    crates: dict[str, Crate] = field(default_factory=dict[str, Crate])
    modules: dict[ModuleId, Module] = field(default_factory=dict[ModuleId, Module])
    sources: dict[str, str] = field(default_factory=dict[str, str])
    lexed: dict[str, Lexed] = field(default_factory=dict[str, Lexed])
    # The modules of each file; the module of the file comes first.
    of_file: dict[str, list[ModuleId]] = field(default_factory=dict[str, list[ModuleId]])
    # Modules with a `#[path]` attribute.
    placed: set[ModuleId] = field(default_factory=set[ModuleId])
    # `#[macro_export]` macros: the module that has the macro, by crate and name.
    macros: dict[tuple[str, str], ModuleId] = field(default_factory=dict[tuple[str, str], ModuleId])
    # The names that the root of a crate imports: the path as the root writes it.
    root_names: dict[tuple[str, str], tuple[str, ...]] = field(default_factory=dict[tuple[str, str], tuple[str, ...]])
    # The packages of core/tests/fixtures/crates.toml. The scans of core/tests/ read these crates only.
    scanned: set[str] = field(default_factory=set[str])
    # The features that the Cargo.toml of each crate names.
    features: dict[str, frozenset[str]] = field(default_factory=dict[str, frozenset[str]])


def read_world(root: Path) -> World:
    world = World()
    for entry in tomllib.loads((root / CRATE_LIST).read_text(encoding='utf-8'))['crate']:
        world.scanned.add(entry['package'])
    for manifest in sorted([root / 'core/Cargo.toml', *root.glob('core/*/Cargo.toml')]):
        library = manifest.parent / 'src/lib.rs'
        if not library.is_file():
            continue
        document = tomllib.loads(manifest.read_text(encoding='utf-8'))
        name = document['package']['name']
        world.features[name] = frozenset(document.get('features', {}))
        source = library.parent.relative_to(root).as_posix()
        world.crates[name] = Crate(name, source)
        _read_crate(root, world, name, source)
    return world


def _read_crate(root: Path, world: World, name: str, source: str) -> None:
    waiting = [(ModuleId(name, ()), f'{source}/lib.rs', source, True)]
    while waiting:
        module, file, folder, public = waiting.pop()
        text = (root / file).read_text(encoding='utf-8')
        world.sources[file] = text
        world.lexed[file] = lex(text)
        world.of_file[file] = []
        waiting.extend(_read_modules(root, world, module, Module(file, folder, (0, len(world.lexed[file].tokens)), False, public)))
    for leaf in _root_leaves(world, ModuleId(name, ())):
        world.root_names.setdefault((name, leaf.name), leaf.path)


def _root_leaves(world: World, root: ModuleId) -> Iterator[Leaf]:
    module = world.modules[root]
    tokens = world.lexed[module.file].tokens
    for index, token in enumerate(tokens):
        if _is_use_item(tokens, index) and token.text == 'use':
            leaves, _end = use_leaves(tokens, index + 1)
            yield from (leaf for leaf in leaves if not leaf.is_glob)


type _Waiting = tuple[ModuleId, str, str, bool]


def _read_modules(root: Path, world: World, first: ModuleId, module: Module) -> list[_Waiting]:
    """Adds the module of one file and its inline modules; gives the modules that have a file of their own."""
    files: list[_Waiting] = []
    inline = [(first, module)]
    tokens = world.lexed[module.file].tokens
    while inline:
        here, current = inline.pop()
        world.modules[here] = current
        world.of_file[module.file].append(here)
        at, end = current.span
        while at < end:
            token = tokens[at]
            if token.kind is Kind.MARK and token.text in '([{':
                at = _group_end(tokens, at)
                continue
            if token.text == 'macro_rules' and at + 2 < end and _is_exported(tokens, at):
                world.macros[here.crate, tokens[at + 2].text] = here
            if token.text != 'mod' or token.kind is not Kind.WORD or at + 2 >= end:
                at += 1
                continue
            name = tokens[at + 1].text
            child = here.child(name)
            head = _head_of(tokens, at)
            public = current.public and tokens[head.visibility].text == 'pub' and head.visibility == at - 1
            folder = f'{current.folder}/{name}'
            if tokens[at + 2].text == '{':
                stop = _group_end(tokens, at + 2)
                inline.append((child, Module(module.file, folder, (at + 3, stop - 1), True, public)))
            else:
                stop = at + 3
                files.append((child, _file_of(root, world, child, current, tokens[head.first:head.visibility]), folder, public))
            current.children[name] = Declaration(head, at, stop)
            at = stop
    return files


def _is_exported(tokens: Sequence[Token], macro: int) -> bool:
    head = _head_of(tokens, macro)
    return any(token.text == 'macro_export' for token in tokens[head.first:macro])


def _file_of(root: Path, world: World, child: ModuleId, parent: Module, attributes: Sequence[Token]) -> str:
    for index, token in enumerate(attributes[:-2]):
        if token.text == 'path' and attributes[index + 1].text == '=':
            world.placed.add(child)
            return os.path.normpath(f'{os.path.dirname(parent.file)}/{attributes[index + 2].text[1:-1]}')
    flat = f'{parent.folder}/{child.path[-1]}.rs'
    return flat if (root / flat).is_file() else f'{parent.folder}/{child.path[-1]}/mod.rs'


# --- The moves ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class FolderMove:
    """A module that moves: its file and the folder of its children, before and after."""

    old_file: str
    new_file: str
    old_folder: str
    new_folder: str


@dataclass(frozen=True, slots=True)
class Moves:
    modules: dict[ModuleId, ModuleId]
    # The longest folder first, so that the first one that fits is the nearest.
    folders: list[FolderMove]
    # Every module after the moves.
    after: frozenset[ModuleId]

    def module(self, old: ModuleId) -> ModuleId:
        """The place of `old` after the moves; `old` can also be the path of an item."""
        for length in range(len(old.path), 0, -1):
            new = self.modules.get(ModuleId(old.crate, old.path[:length]))
            if new is not None:
                return ModuleId(new.crate, (*new.path, *old.path[length:]))
        return old

    def file(self, old: str) -> str:
        """The place of the file or folder `old` after the moves."""
        for move in self.folders:
            if old == move.old_file:
                return move.new_file
            if old == move.old_folder:
                return move.new_folder
            if old.startswith(f'{move.old_folder}/'):
                return f'{move.new_folder}{old.removeprefix(move.old_folder)}'
        return old


def _module_of_text(text: str, world: World) -> ModuleId | Refused:
    written = text.strip()
    named = re.fullmatch(r'(?P<crate>[\w-]+):(?P<path>[^:].*)', written)
    crate, path = (named['crate'], named['path']) if named else (CORE, written)
    if crate not in world.crates:
        return Refused(text, Cause.NO_SUCH_CRATE)
    if not re.fullmatch(r'\w+(::\w+)*', path):
        return Refused(text, Cause.NOT_A_MOVE)
    return ModuleId(crate, tuple(path.split('::')))


def read_moves(texts: Sequence[str], world: World) -> Moves | Refused:
    modules: dict[ModuleId, ModuleId] = {}
    for text in texts:
        old_text, equals, new_text = text.partition('=')
        if not equals:
            return Refused(text, Cause.NOT_A_MOVE)
        old, new = _module_of_text(old_text, world), _module_of_text(new_text, world)
        for side in (old, new):
            if isinstance(side, Refused):
                return side
        assert isinstance(old, ModuleId) and isinstance(new, ModuleId)
        refusal = _refusal_of(old, world)
        if refusal is not None:
            return Refused(old_text, refusal)
        modules[old] = new
    folders = [_folder_move(world, old, new) for old, new in modules.items()]
    folders.sort(key=lambda move: len(move.old_folder), reverse=True)
    before = Moves(modules, folders, frozenset())
    moves = Moves(modules, folders, frozenset(before.module(module) for module in world.modules))
    for old, new in modules.items():
        if ModuleId(new.crate, new.path[:-1]) not in moves.after:
            return Refused(str(new), Cause.NO_PARENT)
        if new in world.modules and moves.module(new) == new and new != old:
            return Refused(str(new), Cause.PLACE_TAKEN)
    if len(set(modules.values())) < len(modules):
        return Refused(', '.join(texts), Cause.PLACE_TAKEN)
    return moves


def _refusal_of(old: ModuleId, world: World) -> Cause | None:
    module = world.modules.get(old)
    if module is None:
        return Cause.NO_SUCH_MODULE
    if module.inline:
        return Cause.NO_FILE_OF_ITS_OWN
    return Cause.HAS_A_PATH_ATTRIBUTE if old in world.placed else None


def _folder_move(world: World, old: ModuleId, new: ModuleId) -> FolderMove:
    module = world.modules[old]
    new_folder = '/'.join((world.crates[new.crate].source, *new.path))
    in_folder = module.file == f'{module.folder}/mod.rs'
    return FolderMove(module.file, f'{new_folder}/mod.rs' if in_folder else f'{new_folder}.rs', module.folder, new_folder)


# --- Paths in the sources ------------------------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Edit:
    start: int
    end: int
    text: str


@dataclass(frozen=True, slots=True)
class Note:
    """A place that the program cannot decide."""

    file: str
    line: int
    text: str

    def __str__(self) -> str:
        return f'{self.file}:{self.line}: {self.text}'


def apply_edits(source: str, edits: Sequence[Edit]) -> str:
    parts: list[str] = []
    at = 0
    for edit in sorted(edits, key=lambda one: (one.start, one.end)):
        assert edit.start >= at, f'two edits meet at {edit.start}: {edit.text!r}'
        parts += (source[at : edit.start], edit.text)
        at = edit.end
    parts.append(source[at:])
    return ''.join(parts)


@dataclass(frozen=True, slots=True)
class Leaf:
    """One leaf of a `use` item: its path, and the name that it gets. A glob has the name `*`."""

    path: tuple[str, ...]
    name: str

    @property
    def is_glob(self) -> bool:
        return self.name == '*'


def _is_use_item(tokens: Sequence[Token], at: int) -> bool:
    if tokens[at].text != 'use' or tokens[at].kind is not Kind.WORD or at + 1 >= len(tokens):
        return False
    following = tokens[at + 1]
    return following.kind is Kind.WORD or following.text in ('::', '{')


def _named_leaf(path: tuple[str, ...], name: str) -> Leaf:
    """The leaf `path` under `name`; `a::{self}` is the leaf `a`."""
    if len(path) > 1 and path[-1] == 'self':
        return Leaf(path[:-1], path[-2] if name == 'self' else name)
    return Leaf(path, name)


def use_leaves(tokens: Sequence[Token], at: int) -> tuple[list[Leaf], int]:
    """The leaves of the `use` tree at `at`, and the index of its `;`."""
    leaves: list[Leaf] = []
    prefixes: list[tuple[str, ...]] = []
    path = tuple[str, ...]()
    name = ''
    while at < len(tokens):
        text = tokens[at].text
        if text in (',', '}', ';') and name:
            leaves.append(_named_leaf(path, name))
            name = ''
        match text:
            case ';':
                break
            case '{':
                prefixes.append(path)
                name = ''
            case '}':
                path = prefixes.pop()
            case ',':
                path = prefixes[-1]
            case '*':
                leaves.append(Leaf(path, '*'))
                name = ''  # the word before the glob is a part of its path, and no leaf
            case '::':
                # A path that starts with `::` names a crate; the empty segment keeps the mark.
                path = path or ('',)
            case 'as':
                name = tokens[at + 1].text
                at += 1
            case _:
                path = (*path, text)
                name = text
        at += 1
    return leaves, at


@dataclass(frozen=True, slots=True)
class PathWriter:
    """Gives the text of a path after the moves."""

    world: World
    moves: Moves

    def absolute(self, scope: ModuleId, path: Sequence[str], is_module: Callable[[ModuleId], bool]) -> ModuleId | None:
        """What `path` names in `scope`; none for a path that starts with a name that is no module of the core."""
        first, rest = path[0], tuple(path[1:])
        if first == '' and rest:
            first, rest = rest[0], rest[1:]
            if first not in self._libraries():
                return None
        match first:
            case 'crate' | '$crate':
                return ModuleId(scope.crate, rest)
            case 'self':
                return ModuleId(scope.crate, (*scope.path, *rest))
            case 'super':
                ups = 1 + next((index for index, word in enumerate(rest) if word != 'super'), len(rest))
                if ups > len(scope.path):
                    return None
                return ModuleId(scope.crate, (*scope.path[: len(scope.path) - ups], *rest[ups - 1 :]))
            case _:
                library = self._libraries().get(first)
                if library is not None:
                    return ModuleId(library, rest)
                return ModuleId(scope.crate, (*scope.path, first, *rest)) if is_module(scope.child(first)) else None

    def _libraries(self) -> dict[str, str]:
        return {crate.library: name for name, crate in self.world.crates.items()}

    def _defined(self, old: ModuleId, crosses: bool) -> ModuleId:
        """`old`, or the place that a name of the crate root stands for, when the root of another crate would not have it."""
        if not old.path or old.path[0] in self.world.modules[ModuleId(old.crate, ())].children:
            return old
        macro = self.world.macros.get((old.crate, old.path[0]))
        if macro is not None:
            return ModuleId(self.moves.module(macro).crate, old.path)
        imported = self.world.root_names.get((old.crate, old.path[0]))
        if imported is None or not crosses:
            return old
        source = self.absolute(ModuleId(old.crate, ()), imported, self.world.modules.__contains__)
        return old if source is None else ModuleId(source.crate, (*source.path, *old.path[1:]))

    def rewritten(self, scope: ModuleId, path: tuple[str, ...]) -> tuple[str, ...] | None:
        """The path to write in place of `path`; none when `path` stays right."""
        old = self.absolute(scope, path, self.world.modules.__contains__)
        if old is None or (path[0] in ('self', 'super') and len(path) == 1):
            return None
        new_scope = self.moves.module(scope)
        new = self.moves.module(self._defined(old, new_scope.crate != scope.crate))
        leaves_its_crate = new_scope.crate != scope.crate and path[0] == self.world.crates[scope.crate].library
        if path[0] not in ('crate', '$crate') and not leaves_its_crate:
            if self.absolute(new_scope, path, self.moves.after.__contains__) == new:
                return None
        if new.crate != new_scope.crate:
            head: tuple[str, ...] = (self.world.crates[new.crate].library,)
            head = ('', *head) if path[0] == '' else head
        else:
            head = ('$crate',) if path[0] == '$crate' else ('crate',)
        written = (*head, *new.path)
        return None if written == path else written


@dataclass(slots=True)
class Change:
    """The whole change: the new text of each file that changes, by its new path, and the files that move."""

    texts: dict[str, str] = field(default_factory=dict[str, str])
    moved: dict[str, str] = field(default_factory=dict[str, str])
    notes: list[Note] = field(default_factory=list[Note])


def _line(source: str, at: int) -> int:
    return source.count('\n', 0, at) + 1


class SourceEditor:
    """Collects the edits of one source file."""

    def __init__(self, world: World, moves: Moves, file: str) -> None:
        self.world = world
        self.moves = moves
        self.file = file
        self.source = world.sources[file]
        self.lexed = world.lexed[file]
        self.writer = PathWriter(world, moves)
        self.edits: list[Edit] = []
        self.notes: list[Note] = []
        spans = [(world.modules[module].span, module) for module in world.of_file[file]]
        # The smallest span first, so that the first one that fits is the innermost module.
        self.scopes = sorted(spans, key=lambda one: one[0][1] - one[0][0])

    def scope_at(self, token: int) -> ModuleId:
        return next((module for (start, end), module in self.scopes if start <= token < end), self.scopes[-1][1])

    def note(self, at: int, text: str) -> None:
        self.notes.append(Note(self.moves.file(self.file), _line(self.source, at), text))

    def collect(self) -> None:
        tokens = self.lexed.tokens
        at = 0
        while at < len(tokens):
            if _is_use_item(tokens, at):
                at = self._use_item(at)
            elif tokens[at].kind is Kind.WORD or tokens[at].text in ('::', '$'):
                at = self._path(at)
            else:
                at += 1
        self._comments()
        self._includes()

    def _path(self, at: int) -> int:
        """Rewrites the path at `at`; gives the index after it."""
        if self.lexed.tokens[at].text in KEYWORDS:
            return at + 1
        tokens = self.lexed.tokens
        before = tokens[at - 1].text if at else ''
        end = at
        path: list[str] = []
        if tokens[at].text == '$':
            if at + 1 >= len(tokens) or tokens[at + 1].text != 'crate':
                return at + 1
            path.append('$crate')
            end = at + 2
        elif tokens[at].text == '::':
            path.append('')
        else:
            path.append(tokens[at].text)
            end = at + 1
        while end + 1 < len(tokens) and tokens[end].text == '::' and tokens[end + 1].kind is Kind.WORD:
            path.append(tokens[end + 1].text)
            end += 2
        # A name after a dot, or after `<T>::`, is a member. A path of one segment names nothing that moves.
        if len(path) < 2 or before in ('.', '::') or (path[0] == '' and before == '>'):
            return max(end, at + 1)
        new = self.writer.rewritten(self.scope_at(at), tuple(path))
        if new is not None:
            self._note_old_crate(tokens[at].start, new)
            if path[0] == '$crate' and new[0] != '$crate':
                self.note(tokens[at].start, f'a macro names {"::".join(new)}: each crate that uses the macro must know that crate')
            self.edits.append(Edit(tokens[at].start, tokens[end - 1].end, '::'.join(new)))
        return end

    def _use_item(self, at: int) -> int:
        tokens = self.lexed.tokens
        leaves, end = use_leaves(tokens, at + 1)
        scope = self.scope_at(at)
        new = [self.writer.rewritten(scope, leaf.path) for leaf in leaves]
        if end >= len(tokens) or all(path is None for path in new):
            return end + 1
        for path in new:
            if path is not None:
                self._note_old_crate(tokens[at].start, path)
        head = _head_of(tokens, at)
        # The attributes and the visibility stand before each of the new items.
        prefix = self.source[tokens[head.first].start : tokens[at].start]
        items = [f'{prefix}use {tree};' for tree in _use_trees([(path or leaf.path, leaf) for path, leaf in zip(new, leaves, strict=True)])]
        inside = [self.source[start:stop] for start, stop in self.lexed.comments if tokens[at].start < start < tokens[end].start]
        self.edits.append(Edit(tokens[head.first].start, tokens[end].end, '\n'.join([*inside, *items])))
        return end + 1

    def _note_old_crate(self, at: int, path: tuple[str, ...]) -> None:
        """A file that leaves its crate and names it still points up."""
        if self.crosses() and self.world.crates[self.scopes[-1][1].crate].library in path[:2]:
            self.note(at, f'names {"::".join(path)}, which stays in the crate that this file leaves')

    def _comments(self) -> None:
        """Paths of the core in comments: links and texts."""
        for start, end in self.lexed.comments:
            for found in _PATH_IN_COMMENT.finditer(self.source, start, end):
                scope = self.scope_at(next((i for i, token in enumerate(self.lexed.tokens) if token.start >= end), 0))
                new = self.writer.rewritten(scope, tuple(found.group().split('::')))
                inside_an_edit = any(edit.start <= found.start() < edit.end for edit in self.edits)
                if new is not None and not inside_an_edit:
                    self.edits.append(Edit(*found.span(), '::'.join(new)))

    def _includes(self) -> None:
        tokens = self.lexed.tokens
        for at, token in enumerate(tokens[:-4]):
            if token.text not in INCLUDE_MACROS or tokens[at + 1].text != '!':
                continue
            literal = tokens[at + 3]
            if literal.kind is not Kind.TEXT or tokens[at + 4].text not in (')', ','):
                self.note(token.start, 'an include with a path of parts: check it')
                continue
            old = os.path.normpath(f'{os.path.dirname(self.file)}/{literal.text[1:-1]}')
            folder = os.path.dirname(self.moves.file(self.file))
            new = self.moves.file(old)
            if os.path.normpath(f'{folder}/{literal.text[1:-1]}') != new:
                self.edits.append(Edit(literal.start, literal.end, f'"{os.path.relpath(new, folder)}"'))
                if not new.startswith(_package_folder(self.world, self.moves.module(self.scopes[-1][1]).crate)):
                    self.note(literal.start, f'{new} is outside the package of this file, so a published crate does not have it')

    def crosses(self) -> bool:
        module = self.scopes[-1][1]
        return self.moves.module(module).crate != module.crate


def _package_folder(world: World, crate: str) -> str:
    return world.crates[crate].source.removesuffix('src')


_PATH_IN_COMMENT: Final[re.Pattern[str]] = re.compile(r'(?<![\w:$])(?:crate|self|super|perennial_core\w*)(?:::\w+)+')


def _use_trees(leaves: Sequence[tuple[tuple[str, ...], Leaf]]) -> list[str]:
    """One tree for each module that the leaves come from, in the order of the first leaf of each."""
    of_module: dict[tuple[str, ...], list[str]] = {}
    for path, leaf in leaves:
        parent = path if leaf.is_glob else path[:-1]
        name = '*' if leaf.is_glob else path[-1] if path[-1] == leaf.name else f'{path[-1]} as {leaf.name}'
        of_module.setdefault(parent, []).append(name)
    trees: list[str] = []
    for parent, names in of_module.items():
        inside = names[0] if len(names) == 1 else f'{{{", ".join(names)}}}'
        trees.append('::'.join((*parent, inside)))
    return trees


# --- The `mod` lines -----------------------------------------------------------------------------------------------------------


def _move_declarations(world: World, moves: Moves, editors: dict[str, SourceEditor]) -> None:
    for old, new in moves.modules.items():
        parent = world.modules[ModuleId(old.crate, old.path[:-1])]
        editor = editors[parent.file]
        tokens = editor.lexed.tokens
        declaration = parent.children[old.path[-1]]
        start = _start_with_docs(editor, tokens[declaration.head.first].start)
        visibility = editor.source[tokens[declaration.head.visibility].start : tokens[declaration.keyword].start]
        before = editor.source[start : tokens[declaration.head.visibility].start]
        editor.edits.append(Edit(start, tokens[declaration.end - 1].end, _left_behind(world, old, new)))
        crosses = old.crate != new.crate
        if world.modules[old].public or crosses:
            visibility = 'pub '
        elif visibility.strip() == 'pub' or old.path[:-1] != new.path[:-1]:
            visibility = 'pub(crate) '
        _declare(world, moves, editors, new, f'{before}{visibility}mod {new.path[-1]};')


def _start_with_docs(editor: SourceEditor, start: int) -> int:
    """The start of the doc comments that stand directly before `start`."""
    for first, end in reversed(editor.lexed.comments):
        if end <= start and editor.source[end:start].strip() == '' and editor.source.startswith('///', first):
            start = first
    return start


def _left_behind(world: World, old: ModuleId, new: ModuleId) -> str:
    """What stands at the old place of a module: nothing, or the re-export of a module that other crates can name."""
    if not world.modules[old].public:
        return ''
    head = 'crate' if old.crate == new.crate else world.crates[new.crate].library
    renamed = '' if old.path[-1] == new.path[-1] else f' as {old.path[-1]}'
    return f'pub use {"::".join((head, *new.path))}{renamed};'


def _declare(world: World, moves: Moves, editors: dict[str, SourceEditor], new: ModuleId, line: str) -> None:
    """Writes the `mod` line into the parent of `new`, after its last `mod` line."""
    parent = next(module for module in world.modules if moves.module(module) == ModuleId(new.crate, new.path[:-1]))
    module = world.modules[parent]
    editor = editors[module.file]
    tokens = editor.lexed.tokens
    files = [one for one in module.children.values() if tokens[one.end - 1].text == ';']
    if files:
        at = tokens[max(one.end for one in files) - 1].end
    elif module.span[1]:
        at = tokens[module.span[1] - 1].end
    else:
        at = len(editor.source)
    earlier = next((edit for edit in editor.edits if edit.start == edit.end == at), None)
    if earlier is not None:
        editor.edits.remove(earlier)
    editor.edits.append(Edit(at, at, f'{earlier.text if earlier else ""}\n{line}'))


# --- Paths in the other files --------------------------------------------------------------------------------------------------


def _rewrite_file_paths(world: World, moves: Moves, file: str, text: str) -> tuple[str, list[Note]]:
    """Writes the new place of each source path in `text`."""
    notes: list[Note] = []
    leaving = [move.old_folder for move in moves.folders]

    def new_path(found: re.Match[str]) -> str:
        whole = found.group()
        path = whole.rstrip('./')
        end = whole[len(path) :]
        star = path.find('*')
        fixed = path if star < 0 else path[: path.rfind('/', 0, star)]
        new = moves.file(fixed)
        parts_leave = [folder for folder in leaving if folder.startswith(f'{fixed}/')]
        if parts_leave and new == fixed and not fixed.endswith('.rs') and '/src/' in f'{fixed}/' and not fixed.endswith('/src'):
            notes.append(Note(file, _line(text, found.start()), f'{whole} has lost {", ".join(parts_leave)}: check it'))
        return f'{new}{path[len(fixed) :]}{end}'

    sources = sorted((re.escape(crate.source) for crate in world.crates.values()), key=len, reverse=True)
    pattern = re.compile(rf'(?<![\w-])(?:{"|".join(sources)})/[\w./*-]+')
    return pattern.sub(new_path, text), notes


def _rewrite_scan_paths(world: World, moves: Moves, file: str, text: str) -> tuple[str, list[Note]]:
    """The paths from the source folder in the scans of core/tests, for example "broker/claims.rs"."""
    notes: list[Note] = []
    source = world.crates[CORE].source

    def new_path(found: re.Match[str]) -> str:
        prefix, path = found.group('prefix'), found.group('path')
        old = f'{source}/{path}'
        new = moves.file(old)
        if new == old or old not in world.sources:
            return found.group()
        home = next(crate for crate in world.crates.values() if new.startswith(f'{crate.source}/'))
        if home.name not in world.scanned:
            cause = f'"{prefix}{path}" is now {new}, and {CRATE_LIST} does not name {home.name}: no scan reads it'
            notes.append(Note(file, _line(text, found.start()), cause))
        return f'"{prefix}{new.removeprefix(f"{home.source}/")}"'

    return re.sub(r'"(?P<prefix>(?:src/)?)(?P<path>\w+(?:/\w+)*\.rs)"', new_path, text), notes


_COMMAND: Final[re.Pattern[str]] = re.compile(r'-p (?P<crate>[\w-]+)(?=[\s"\'])(?P<rest>[^\n]*)')
_TEST_NAME: Final[re.Pattern[str]] = re.compile(r'(?<![\w:/.-])\w+(?:::\w+)*(?:::)?(?![\w/.-])')


def _features_of(world: World, crate: str, rest: str) -> tuple[str, list[str]]:
    """The arguments `rest` with those of its features that `crate` has, and the features that it does not have."""
    gone: list[str] = []

    def kept(found: re.Match[str]) -> str:
        names = found.group('names').split(',')
        gone.extend(name for name in names if name not in world.features[crate])
        left = [name for name in names if name in world.features[crate]]
        return f' --features {",".join(left)}' if left else ''

    return re.sub(r' --features[ =](?P<names>[\w,-]+)', kept, rest), gone


def _rewrite_commands(world: World, moves: Moves, file: str, text: str) -> tuple[str, list[Note]]:
    """The package and the test names of the commands that run tests of the core."""
    notes: list[Note] = []

    def new_command(found: re.Match[str]) -> str:
        crate = found.group('crate')
        if crate not in world.crates:
            return found.group()
        targets: set[str] = set()

        def new_name(name: re.Match[str]) -> str:
            path = name.group()
            end = '::' if path.endswith('::') else ''
            old = ModuleId(crate, tuple(path.removesuffix('::').split('::')))
            if '::' not in path or ModuleId(crate, old.path[:1]) not in world.modules:
                return path
            new = moves.module(old)
            targets.add(new.crate)
            return f'{"::".join(new.path)}{end}'

        rest = _TEST_NAME.sub(new_name, found.group('rest'))
        match sorted(targets):
            case []:
                return found.group()
            case [target]:
                if target != crate:
                    rest, gone = _features_of(world, target, rest)
                    if gone:
                        cause = f'{target} has no feature {", ".join(gone)}, so this command runs without it'
                        notes.append(Note(file, _line(text, found.start()), cause))
                return f'-p {target}{rest}'
            case several:
                cause = f'the tests of this command are now in {", ".join(several)}: divide it'
                notes.append(Note(file, _line(text, found.start()), cause))
                return found.group()

    return _COMMAND.sub(new_command, text), notes


_FAULT_ID: Final[re.Pattern[str]] = re.compile(r'(?m)^id = "(?P<crate>[\w-]+) --exact (?P<test>\w+(?:::\w+)+)"$')


def _rewrite_fault_ids(world: World, moves: Moves, text: str) -> str:
    """The ids `<crate> --exact <test>` of the fault manifest. Only an entry with `cargo_target = "lib"` names a unit test; the first
    part of another test name is a module of a file in tests/."""

    def new_id(found: re.Match[str]) -> str:
        crate, path = found.group('crate'), tuple(found.group('test').split('::'))
        if ModuleId(crate, path[:1]) not in world.modules:
            return found.group()
        new = moves.module(ModuleId(crate, path))
        return f'id = "{new.crate} --exact {"::".join(new.path)}"'

    entries = re.split(r'(?m)^(?=\[\[entry\]\]$)', text)
    return ''.join(_FAULT_ID.sub(new_id, entry) if '\ncargo_target = "lib"\n' in entry else entry for entry in entries)


def _rewrite_layers(moves: Moves, text: str) -> str:
    """The module paths of modules.toml. A module of another crate leaves the file: the compiler keeps its layer."""
    lines: list[str] = []
    for line in text.splitlines():
        found = re.fullmatch(r'"([\w:]+)" = "(\w+)"', line)
        if found is None:
            lines.append(line)
            continue
        new = moves.module(ModuleId(CORE, tuple(found.group(1).split('::'))))
        if new.crate == CORE:
            lines.append(f'"{"::".join(new.path)}" = "{found.group(2)}"')
    return ''.join(f'{line}\n' for line in lines)


def _rewrite_known_uses(moves: Moves, text: str) -> str:
    lines: list[str] = []
    for line in text.splitlines():
        layer, user, arrow, item_layer, item = line.split(' ')
        new_user, new_item = (moves.module(ModuleId(CORE, tuple(path.split('::')))) for path in (user, item))
        if new_user.crate == new_item.crate == CORE:
            lines.append(' '.join((layer, '::'.join(new_user.path), arrow, item_layer, '::'.join(new_item.path))))
    return ''.join(f'{line}\n' for line in sorted(lines))


def _other_text(world: World, moves: Moves, file: str, text: str) -> tuple[str, list[Note]]:
    """The new text of a file, for everything that is no path of the Rust code."""
    match file:
        case _ if file == LAYER_FILE:
            return _rewrite_layers(moves, text), []
        case _ if file == KNOWN_USES_FILE:
            return _rewrite_known_uses(moves, text), []
        case _:
            text, notes = _rewrite_file_paths(world, moves, file, text)
    if file.startswith('core/tests/') and file.endswith('.rs'):
        text, more = _rewrite_scan_paths(world, moves, file, text)
        notes += more
    if file == FAULT_MANIFEST:
        text = _rewrite_fault_ids(world, moves, text)
    if file.startswith(FOLDERS_WITH_COMMANDS):
        text, more = _rewrite_commands(world, moves, file, text)
        notes += more
    return text, notes


# --- The change ----------------------------------------------------------------------------------------------------------------


def tracked_files(root: Path) -> list[str]:
    listed = subprocess.run(['git', 'ls-files', '-z'], cwd=root, capture_output=True, check=True).stdout
    return [name for name in listed.decode('utf-8').split('\0') if name and (root / name).is_file() and not (root / name).is_symlink()]


def change_of(root: Path, world: World, moves: Moves, files: Sequence[str]) -> Change:
    change = Change()
    editors = {file: SourceEditor(world, moves, file) for file in world.sources}
    for editor in editors.values():
        editor.collect()
    _move_declarations(world, moves, editors)
    for file in files:
        new_file = moves.file(file)
        if new_file != file:
            change.moved[file] = new_file
        editor = editors.get(file)
        if editor is None:
            try:
                old = (root / file).read_text(encoding='utf-8')
            except UnicodeDecodeError:
                # A picture or an archive holds no path to write.
                continue
            text = old
        else:
            old, text = editor.source, apply_edits(editor.source, editor.edits)
            change.notes += editor.notes
            if editor.crosses() and 'CARGO_MANIFEST_DIR' in text:
                editor_line = _line(text, text.index('CARGO_MANIFEST_DIR'))
                change.notes.append(Note(new_file, editor_line, 'reads the folder of its package, which is another one now'))
        text, notes = _other_text(world, moves, new_file, text)
        change.notes += notes
        if text != old:
            change.texts[new_file] = text
    change.notes += _stale_checks(root, change)
    return change


def _stale_checks(root: Path, change: Change) -> list[Note]:
    """The revert checks whose text does not stand once in their file any more."""
    text = change.texts.get(REVERT_CHECKS)
    if text is None and not (root / REVERT_CHECKS).is_file():
        return []
    text = text or (root / REVERT_CHECKS).read_text(encoding='utf-8')
    before = {new: old for old, new in change.moved.items()}
    notes: list[Note] = []
    for check in tomllib.loads(text).get('check', []):
        file = str(check['file'])
        source = change.texts.get(file)
        if source is None:
            path = root / before.get(file, file)
            source = path.read_text(encoding='utf-8') if path.is_file() else ''
        count = source.count(str(check['find']))
        if count != 1:
            line = _line(text, text.index(f'id = "{check["id"]}"'))
            notes.append(Note(REVERT_CHECKS, line, f'the text of {check["id"]} stands {count} times in {file}'))
    return notes


def write_change(root: Path, change: Change) -> None:
    for old, new in change.moved.items():
        (root / new).parent.mkdir(parents=True, exist_ok=True)
        (root / old).rename(root / new)
    for file, text in change.texts.items():
        (root / file).write_text(text, encoding='utf-8')
    for folder in sorted({(root / old).parent for old in change.moved}, key=lambda path: len(path.parts), reverse=True):
        if folder.is_dir() and not any(folder.iterdir()):
            folder.rmdir()


def main(arguments: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(description='Moves modules of the core and writes their new paths everywhere.')
    parser.add_argument('--write', action='store_true', help='write the change; without it, only print it')
    parser.add_argument('moves', nargs='+', metavar='<old>=<new>')
    options = parser.parse_args(arguments)
    world = read_world(REPOSITORY)
    moves = read_moves(options.moves, world)
    if isinstance(moves, Refused):
        print(f'refused: {moves.subject} {moves.cause.value}', file=sys.stderr)
        return EXIT_REFUSED
    change = change_of(REPOSITORY, world, moves, tracked_files(REPOSITORY))
    for note in change.notes:
        print(f'check {note}')
    print(f'{len(change.moved)} files move, {len(change.texts)} files get a new text, {len(change.notes)} places to check')
    if options.write:
        write_change(REPOSITORY, change)
        print('written. Next: cargo fmt --all')
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
