"""The program that a Python worker starts again as each of its children.

A worker started by `python [interpreter options] <script | -m module> [arguments]` starts every child with the same
interpreter options, the same entry and the same arguments (see `child_entry`). This module reads that command line.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

# Interpreter options of Python 3.13 that take a value, as a short option (`-W x`, `-Wx`) or the long option that
# takes the next word. `-c` and `-m` end the options and name the entry.
_SHORT_OPTIONS_WITH_VALUE: Final[frozenset[str]] = frozenset({'W', 'X'})
_LONG_OPTIONS_WITH_VALUE: Final[frozenset[str]] = frozenset({'--check-hash-based-pycs'})


class EntryNotRerunnable(StrEnum):
    """Why the command line of the worker cannot be run again by a child. Closed."""

    INTERACTIVE_INTERPRETER = 'INTERACTIVE_INTERPRETER'
    COMMAND_TEXT = 'COMMAND_TEXT'
    SCRIPT_FROM_STDIN = 'SCRIPT_FROM_STDIN'
    ENTRY_MISSING = 'ENTRY_MISSING'
    SCRIPT_PATH_NOT_FOUND = 'SCRIPT_PATH_NOT_FOUND'


@dataclass(frozen=True, slots=True)
class ScriptEntry:
    """`python <interpreter_options> <path> <arguments>`."""

    interpreter_options: tuple[str, ...]
    path: str
    arguments: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ModuleEntry:
    """`python <interpreter_options> -m <module> <arguments>`."""

    interpreter_options: tuple[str, ...]
    module: str
    arguments: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NotRerunnableEntry:
    """A command line that no child can run again; `detail` names the entry as the worker received it."""

    reason: EntryNotRerunnable
    detail: str


type WorkerEntry = ScriptEntry | ModuleEntry | NotRerunnableEntry


def _split_options(words: tuple[str, ...]) -> tuple[tuple[str, ...], str, tuple[str, ...]]:
    """Returns `(interpreter_options, entry_word, rest)`; `entry_word` is `''` when the line has no entry. A word
    `-c` or `-m` is returned as the entry word with the text after it first in `rest`."""
    index = 0
    while index < len(words):
        word = words[index]
        if word == '-' or not word.startswith('-'):
            return words[:index], word, words[index + 1 :]
        if word.startswith('--'):
            index += 2 if word in _LONG_OPTIONS_WITH_VALUE else 1
            continue
        consumed = 1
        for position, letter in enumerate(word[1:], start=1):
            if letter in ('c', 'm'):
                tail = word[position + 1 :]
                before = (word[:position],) if position > 1 else ()
                rest = (tail, *words[index + 1 :]) if tail else words[index + 1 :]
                return (*words[:index], *before), '-' + letter, rest
            if letter in _SHORT_OPTIONS_WITH_VALUE:
                if position == len(word) - 1:
                    consumed = 2
                break
        index += consumed
    return words, '', ()


def interpreter_options(orig_argv: list[str]) -> tuple[str, ...]:
    """The interpreter options before the entry of the command line of the worker (`sys.orig_argv`)."""
    options, _, _ = _split_options(tuple(orig_argv[1:]))
    return options


def read_worker_entry(orig_argv: list[str], *, interactive: bool) -> WorkerEntry:
    """Reads `sys.orig_argv` of the worker. Pure except for one file-existence read of the script path."""
    options, entry, rest = _split_options(tuple(orig_argv[1:]))
    if interactive:
        return NotRerunnableEntry(EntryNotRerunnable.INTERACTIVE_INTERPRETER, ' '.join(orig_argv))
    match entry:
        case '':
            return NotRerunnableEntry(EntryNotRerunnable.ENTRY_MISSING, ' '.join(orig_argv))
        case '-c':
            return NotRerunnableEntry(EntryNotRerunnable.COMMAND_TEXT, '-c')
        case '-':
            return NotRerunnableEntry(EntryNotRerunnable.SCRIPT_FROM_STDIN, '-')
        case '-m':
            if not rest:
                return NotRerunnableEntry(EntryNotRerunnable.ENTRY_MISSING, ' '.join(orig_argv))
            return ModuleEntry(options, rest[0], rest[1:])
        case path:
            if not os.path.exists(path):
                return NotRerunnableEntry(EntryNotRerunnable.SCRIPT_PATH_NOT_FOUND, path)
            return ScriptEntry(options, os.path.abspath(path), rest)
