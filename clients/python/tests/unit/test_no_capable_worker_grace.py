"""The grace of a claimed task that no live worker can run: the config field.

The return that uses the grace runs in the core
(core/src/broker/lifecycle_tests/unregistered_claims.rs).
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from horsies._catalog.worker_manifest import NO_CAPABLE_WORKER_GRACE_MS_MAX
from horsies.core.models.recovery import (
    DEFAULT_NO_CAPABLE_WORKER_GRACE_MS,
    RecoveryConfig,
)
from horsies.core.worker_manifest import recovery_manifest

pytestmark = pytest.mark.unit


class TestNoCapableWorkerGrace:
    def test_the_default_matches_the_named_constant(self) -> None:
        assert (
            RecoveryConfig().no_capable_worker_grace_ms
            == DEFAULT_NO_CAPABLE_WORKER_GRACE_MS
            == 900_000
        )

    @pytest.mark.parametrize('grace_ms', [0, 86_400_000])
    def test_each_end_of_the_range_is_accepted_and_reaches_the_manifest(
        self,
        grace_ms: int,
    ) -> None:
        config = RecoveryConfig(no_capable_worker_grace_ms=grace_ms)
        assert config.no_capable_worker_grace_ms == grace_ms
        assert recovery_manifest(config).no_capable_worker_grace_ms == grace_ms

    @pytest.mark.parametrize('grace_ms', [-1, 86_400_001])
    def test_a_value_out_of_range_is_refused(self, grace_ms: int) -> None:
        with pytest.raises(ValidationError):
            RecoveryConfig(no_capable_worker_grace_ms=grace_ms)

    def test_the_upper_bound_is_one_day(self) -> None:
        assert NO_CAPABLE_WORKER_GRACE_MS_MAX == 86_400_000
