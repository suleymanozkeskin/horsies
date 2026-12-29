"""The sets of generated cases and the shards (design 6.1, 6.2).

`load_sets()` reads `sets.toml`. `seeds_of(spec, day)` gives the seeds of a set: fixed seeds do not depend on the day; fresh
seeds are the block of the day. `Shard` splits the list of cases of a run over processes: item `k` runs in shard `k % count`.
"""

from __future__ import annotations

import pathlib
import tomllib
from dataclasses import dataclass
from datetime import date
from typing import Final, Literal, cast, get_args

SETS_PATH: Final = pathlib.Path(__file__).parent / 'sets.toml'
SetName = Literal['landing', 'nightly', 'gate']
SET_NAMES: Final[tuple[SetName, ...]] = get_args(SetName)
CORPUS_RESERVED_KEY: Final = 'corpus_reserved'
FRESH_SEED_BLOCK: Final = 100_000
"""Seeds that one day owns: seed = day ordinal * FRESH_SEED_BLOCK + index. The value is the next power-of-ten step above the
largest fresh set (10,000 seeds), so two days never share a seed; the seed stays below 2**64 for every date (a seed is 16 hex
digits)."""


class SetsFileError(Exception):
    """`sets.toml` cannot be read as sets: names the set or the file, and the cause."""

    def __init__(self, subject: str, cause: str) -> None:
        super().__init__(f'{subject}: {cause}')
        self.subject = subject
        self.cause = cause


@dataclass(frozen=True, slots=True)
class SkippedSeed:
    """A fixed seed that the set leaves out, and why. Each one is a case that has no stable verdict on this build."""

    seed: int
    reason: str


@dataclass(frozen=True, slots=True)
class FixedSeeds:
    """The seeds `first_seed` to `first_seed + count - 1`, except `skipped`."""

    first_seed: int
    count: int
    skipped: tuple[SkippedSeed, ...]


@dataclass(frozen=True, slots=True)
class FreshSeeds:
    """`count` seeds of the block of the day."""

    count: int


@dataclass(frozen=True, slots=True)
class SetSpec:
    """`repeat_cases`: the first `repeat_cases` seeds also run twice."""

    name: SetName
    seeds: FixedSeeds | FreshSeeds
    repeat_cases: int


@dataclass(frozen=True, slots=True)
class Shard:
    """Shard `index` of `count` shards."""

    index: int
    count: int

    def holds(self, position: int) -> bool:
        return position % self.count == self.index


class ShardTextError(Exception):
    """The text of a shard is not `INDEX/COUNT` with `0 <= INDEX < COUNT`."""


def parse_shard(text: str) -> Shard:
    """`INDEX/COUNT` to a shard. Raises `ShardTextError`."""
    head, separator, tail = text.partition('/')
    if separator != '/' or not head.isdigit() or not tail.isdigit():
        raise ShardTextError(f'shard {text!r} is not INDEX/COUNT')
    index, count = int(head), int(tail)
    if count < 1 or index >= count:
        raise ShardTextError(f'shard {text!r}: INDEX must be below COUNT, and COUNT at least 1')
    return Shard(index, count)


def _whole(table: dict[str, object], key: str, subject: str, minimum: int) -> int:  # SAFETY: a TOML table of a set file: text keys, values of different types that the functions check one by one
    value = table.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
        raise SetsFileError(subject, f'{key} must be a whole number of at least {minimum}, found {value!r}')
    return value


def _skipped(table: dict[str, object], name: str, first: int, count: int) -> tuple[SkippedSeed, ...]:  # SAFETY: a TOML table of a set file: text keys, values of different types that the functions check one by one
    entries = table.get('skip_seeds', [])
    if not isinstance(entries, list):
        raise SetsFileError(name, 'skip_seeds is a list of {seed, reason}')
    found: list[SkippedSeed] = []
    for entry in cast('list[object]', entries):  # SAFETY: a TOML table of a set file: text keys, values of different types that the functions check one by one
        if not isinstance(entry, dict):
            raise SetsFileError(name, 'skip_seeds is a list of {seed, reason}')
        fields = cast('dict[str, object]', entry)  # SAFETY: a TOML table of a set file: text keys, values of different types that the functions check one by one
        seed, reason = fields.get('seed'), fields.get('reason')
        if not isinstance(seed, int) or isinstance(seed, bool) or not isinstance(reason, str) or not reason:
            raise SetsFileError(name, f'a skipped seed needs a whole seed and a reason, found {fields!r}')
        if not first <= seed < first + count:
            raise SetsFileError(name, f'skipped seed {seed} is not one of the fixed seeds')
        found.append(SkippedSeed(seed, reason))
    if len({s.seed for s in found}) != len(found):
        raise SetsFileError(name, 'a seed is skipped twice')
    return tuple(found)


def _spec(name: SetName, table: dict[str, object]) -> SetSpec:  # SAFETY: a TOML table of a set file: text keys, values of different types that the functions check one by one
    repeat = _whole(table, 'repeat_cases', name, 0)
    if 'fixed_seeds' in table:
        first = _whole(table, 'first_seed', name, 0)
        count = _whole(table, 'fixed_seeds', name, 1)
        seeds: FixedSeeds | FreshSeeds = FixedSeeds(first, count, _skipped(table, name, first, count))
    else:
        if 'skip_seeds' in table:
            raise SetsFileError(name, 'skip_seeds is for fixed seeds only')
        seeds = FreshSeeds(_whole(table, 'fresh_seeds', name, 1))
        count = seeds.count
        if count > FRESH_SEED_BLOCK:
            raise SetsFileError(name, f'fresh_seeds {count} is above the seed block of a day, {FRESH_SEED_BLOCK}')
    if repeat > count:
        raise SetsFileError(name, f'repeat_cases {repeat} is above the number of seeds {count}')
    return SetSpec(name, seeds, repeat)


def _read(path: pathlib.Path) -> dict[str, object]:  # SAFETY: a TOML table of a set file: text keys, values of different types that the functions check one by one
    try:
        with path.open('rb') as handle:
            return tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as failure:
        raise SetsFileError(path.name, f'cannot be read: {failure}') from failure


def corpus_reserved(path: pathlib.Path = SETS_PATH) -> int:
    """The number of corpus entries that the budget of the sets keeps room for. Raises `SetsFileError`."""
    return _whole(_read(path), CORPUS_RESERVED_KEY, path.name, 0)


def load_sets(path: pathlib.Path = SETS_PATH) -> dict[SetName, SetSpec]:
    """Every set of the file. Raises `SetsFileError` for an unreadable file, a missing or unknown set, or a bad number."""
    data = _read(path)
    unknown = sorted(set(data) - set(SET_NAMES) - {CORPUS_RESERVED_KEY})
    if unknown:
        raise SetsFileError(path.name, f'unknown sets {unknown}')
    found: dict[SetName, SetSpec] = {}
    for name in SET_NAMES:
        table = data.get(name)
        if not isinstance(table, dict):
            raise SetsFileError(path.name, f'the set {name} is missing')
        found[name] = _spec(name, cast('dict[str, object]', table))  # SAFETY: a TOML table of a set file: text keys, values of different types that the functions check one by one
    return found


def seeds_of(spec: SetSpec, day: date) -> tuple[int, ...]:
    """The seeds of a set on `day`, in order."""
    match spec.seeds:
        case FixedSeeds(first_seed=first, count=count, skipped=skipped):
            left_out = {s.seed for s in skipped}
            return tuple(seed for seed in range(first, first + count) if seed not in left_out)
        case FreshSeeds(count=count):
            start = day.toordinal() * FRESH_SEED_BLOCK
            return tuple(range(start, start + count))
