"""SplitMix64 stream and the named pick sites of the generator (design 1.5).

The stream is about 15 lines: `SplitMix64`. `Rng` adds the picks. Every pick goes through a named site, so the coverage
report can count them.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from typing import Final

MASK_64: Final[int] = (1 << 64) - 1
GOLDEN_GAMMA: Final[int] = 0x9E3779B97F4A7C15


class SplitMix64:
    """The SplitMix64 generator of Steele, Lea and Flood (2014), with the constants of Vigna's reference."""

    def __init__(self, seed: int) -> None:
        self._state = seed & MASK_64

    def next_u64(self) -> int:
        self._state = (self._state + GOLDEN_GAMMA) & MASK_64
        z = self._state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK_64
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK_64
        return z ^ (z >> 31)


class Rng:
    """Picks for one case. `counts` holds how often each (site, choice) was picked."""

    def __init__(self, seed: int) -> None:
        self._stream = SplitMix64(seed)
        self.counts: Counter[tuple[str, str]] = Counter()

    def below(self, site: str, bound: int) -> int:
        """A number in [0, bound) without modulo bias (rejection sampling over the 64-bit range)."""
        assert bound >= 1, f'site {site}: bound {bound} is below 1'
        limit = (1 << 64) - ((1 << 64) % bound)
        while True:
            draw = self._stream.next_u64()
            if draw < limit:
                self.counts[(site, 'draw')] += 1
                return draw % bound

    def between(self, site: str, low: int, high: int) -> int:
        """A number in [low, high], both included."""
        assert low <= high, f'site {site}: empty range {low}..{high}'
        return low + self.below(site, high - low + 1)

    def pick_text(self, site: str, weights: Mapping[str, int]) -> str:
        """A key of `weights`, with the chance of its weight over the sum. Keys keep their order."""
        total = sum(weights.values())
        assert total > 0 and all(w >= 0 for w in weights.values()), f'site {site}: weights {dict(weights)} are not usable'
        point = self.below(site, total)
        for key, weight in weights.items():
            if point < weight:
                self.counts[(site, key)] += 1
                return key
            point -= weight
        raise AssertionError(f'site {site}: pick ran past the weights')

    def one_in(self, site: str, n: int) -> bool:
        """True with the chance 1 in n."""
        hit = self.below(site, n) == 0
        self.counts[(site, 'yes' if hit else 'no')] += 1
        return hit

    def choose_index(self, site: str, size: int) -> int:
        """A position of a collection of `size` entries."""
        return self.below(site, size)
