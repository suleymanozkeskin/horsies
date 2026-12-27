"""Which cases a run of the runner covers (design 6.1): the items of one pytest run, from the options.

An item is one thing to run: a seed, a case file, a corpus entry, or a seed that runs twice. `select_items` is pure: it
reads no file and no clock. The runner reads the option values and the files, and passes them in.
"""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from datetime import date

from tests.e2e.generated.case import Case
from tests.e2e.generated.corpus import CorpusEntry
from tests.e2e.generated.sets import SetSpec, Shard, seeds_of


@dataclass(frozen=True, slots=True)
class SeedItem:
    """The case that `generate(seed)` gives."""

    seed: int


@dataclass(frozen=True, slots=True)
class FileItem:
    """A case from a file; `name` is the file name."""

    name: str
    case: Case


@dataclass(frozen=True, slots=True)
class CorpusItem:
    """A saved case."""

    entry: CorpusEntry


@dataclass(frozen=True, slots=True)
class RepeatItem:
    """The case of `seed`, run twice: both runs must agree (the verdict and the picks of the model)."""

    seed: int


Item = SeedItem | FileItem | CorpusItem | RepeatItem


def item_id(item: Item) -> str:
    match item:
        case SeedItem(seed=seed):
            return f'seed-{seed}'
        case FileItem(name=name):
            return f'file-{name}'
        case CorpusItem(entry=entry):
            return f'corpus-{entry.name}'
        case RepeatItem(seed=seed):
            return f'twice-{seed}'


def select_items(
    seeds: tuple[int, ...],
    files: tuple[FileItem, ...],
    spec: SetSpec | None,
    corpus: tuple[CorpusEntry, ...],
    day: date,
    shard: Shard,
) -> tuple[Item, ...]:
    """The items, in this order: the given seeds, the given files, the seeds of the set, the repeats of the set, the corpus.
    The corpus is added when a set is chosen. Shard `shard` keeps the items at its positions."""
    items: list[Item] = [*map(SeedItem, seeds), *files]
    if spec is not None:
        set_seeds = seeds_of(spec, day)
        items.extend(map(SeedItem, set_seeds))
        items.extend(RepeatItem(seed) for seed in set_seeds[: spec.repeat_cases])
        items.extend(CorpusItem(entry) for entry in corpus)
    return tuple(item for position, item in enumerate(items) if shard.holds(position))


def ids_of_shard(test_ids: Collection[str], shard: Shard) -> frozenset[str]:
    """The test ids that `shard` runs. The sorted order gives each id its position, so processes that collect the same tests
    in another order still run each test once."""
    return frozenset(test_id for position, test_id in enumerate(sorted(test_ids)) if shard.holds(position))
