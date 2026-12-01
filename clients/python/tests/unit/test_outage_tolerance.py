"""The outage tolerance of an app: its constructors, its bounds, its place in
`AppConfig` and in the worker manifest."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest
from pydantic import SecretStr, ValidationError

from horsies import (
    AppConfig,
    ByteSize,
    IsolatedChildren,
    NoOutageTolerance,
    OutageTolerance,
    PostgresConfig,
    ToleratedOutage,
    WorkerProfile,
)
from horsies._catalog import worker_manifest as wire
from horsies.core.errors import ConfigurationError, HorsiesErrorCode
from horsies.core.worker_manifest import (
    outage_tolerance_manifest,
    worker_profile_manifest,
)

pytestmark = [pytest.mark.unit]

DATABASE: Final = PostgresConfig(database_url=SecretStr('postgresql://u:p@h/db'))
MAXIMUM_MS: Final = wire.OUTAGE_DURATION_MS_MAX
MAXIMUM_BYTES: Final = wire.HELD_RESULTS_BUDGET_BYTES_MAX


class TestByteSize:
    def test_each_unit_multiplies_by_a_power_of_1024(self) -> None:
        assert ByteSize.bytes(7).size_bytes == 7
        assert ByteSize.kibibytes(2).size_bytes == 2_048
        assert ByteSize.mebibytes(3).size_bytes == 3_145_728
        assert ByteSize.gibibytes(1).size_bytes == 1_073_741_824


class TestTolerate:
    def test_a_duration_and_a_budget_make_one_value(self) -> None:
        tolerance = OutageTolerance.tolerate(
            duration=timedelta(seconds=60),
            held_results_budget=ByteSize.mebibytes(256),
        )
        assert tolerance == ToleratedOutage(
            duration_ms=60_000,
            held_results_budget_bytes=268_435_456,
        )

    def test_none_is_its_own_variant(self) -> None:
        assert OutageTolerance.none() == NoOutageTolerance()

    def test_the_bounds_are_accepted(self) -> None:
        low = OutageTolerance.tolerate(
            duration=timedelta(milliseconds=1),
            held_results_budget=ByteSize.bytes(1),
        )
        high = OutageTolerance.tolerate(
            duration=timedelta(milliseconds=MAXIMUM_MS),
            held_results_budget=ByteSize.bytes(MAXIMUM_BYTES),
        )
        assert (low.duration_ms, low.held_results_budget_bytes) == (1, 1)
        assert (high.duration_ms, high.held_results_budget_bytes) == (
            MAXIMUM_MS,
            MAXIMUM_BYTES,
        )

    def test_a_zero_duration_is_refused_and_points_to_none(self) -> None:
        with pytest.raises(ConfigurationError) as refused:
            OutageTolerance.tolerate(
                duration=timedelta(0),
                held_results_budget=ByteSize.mebibytes(1),
            )
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID
        assert refused.value.help_text is not None
        assert 'none()' in refused.value.help_text

    def test_a_negative_duration_is_refused(self) -> None:
        with pytest.raises(ConfigurationError) as refused:
            OutageTolerance.tolerate(
                duration=timedelta(seconds=-1),
                held_results_budget=ByteSize.mebibytes(1),
            )
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID

    def test_a_duration_with_microseconds_is_refused(self) -> None:
        with pytest.raises(ConfigurationError) as refused:
            OutageTolerance.tolerate(
                duration=timedelta(milliseconds=1, microseconds=500),
                held_results_budget=ByteSize.mebibytes(1),
            )
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID
        assert 'whole number of milliseconds' in refused.value.message

    def test_a_duration_above_the_maximum_is_refused_with_it(self) -> None:
        with pytest.raises(ConfigurationError) as refused:
            OutageTolerance.tolerate(
                duration=timedelta(milliseconds=MAXIMUM_MS + 1),
                held_results_budget=ByteSize.mebibytes(1),
            )
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID
        assert f'the maximum is {MAXIMUM_MS} ms' in refused.value.notes

    def test_a_zero_budget_is_refused_and_points_to_none(self) -> None:
        with pytest.raises(ConfigurationError) as refused:
            OutageTolerance.tolerate(
                duration=timedelta(seconds=1),
                held_results_budget=ByteSize.bytes(0),
            )
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID
        assert refused.value.help_text is not None
        assert 'none()' in refused.value.help_text

    def test_a_budget_above_the_maximum_is_refused_with_it(self) -> None:
        with pytest.raises(ConfigurationError) as refused:
            OutageTolerance.tolerate(
                duration=timedelta(seconds=1),
                held_results_budget=ByteSize.bytes(MAXIMUM_BYTES + 1),
            )
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID
        assert f'the maximum is {MAXIMUM_BYTES} bytes' in refused.value.notes

    def test_the_variant_class_refuses_a_value_outside_its_bound_too(self) -> None:
        with pytest.raises(ConfigurationError) as refused:
            ToleratedOutage(duration_ms=0, held_results_budget_bytes=1)
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID
        with pytest.raises(ConfigurationError) as refused:
            ToleratedOutage(duration_ms=1, held_results_budget_bytes=0)
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID

    def test_the_constructor_namespace_is_not_built(self) -> None:
        with pytest.raises(TypeError):
            OutageTolerance()


class TestInAppConfig:
    def test_the_field_is_required(self) -> None:
        with pytest.raises(ValidationError):
            AppConfig.model_validate({'database': DATABASE})

    def test_each_variant_is_kept(self) -> None:
        none = AppConfig(
            database=DATABASE,
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
        )
        tolerated = OutageTolerance.tolerate(
            duration=timedelta(seconds=60),
            held_results_budget=ByteSize.mebibytes(256),
        )
        tolerate = AppConfig(
            database=DATABASE,
            database_outage_tolerance=tolerated,
            idempotency_key_horizon=timedelta(days=1),
        )
        assert none.database_outage_tolerance == NoOutageTolerance()
        assert tolerate.database_outage_tolerance == tolerated

    def test_a_profile_budget_is_refused_without_a_tolerance(self) -> None:
        with pytest.raises(ConfigurationError) as refused:
            AppConfig(
                database=DATABASE,
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                worker_profiles={
                    'web': WorkerProfile(
                        isolated=IsolatedChildren(count=1),
                        held_results_budget=ByteSize.mebibytes(64),
                    ),
                },
            )
        assert (
            refused.value.code is HorsiesErrorCode.HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE
        )
        assert "worker_profiles['web']" in refused.value.message

    def test_a_profile_budget_is_kept_with_a_tolerance(self) -> None:
        config = AppConfig(
            database=DATABASE,
            database_outage_tolerance=OutageTolerance.tolerate(
                duration=timedelta(seconds=60),
                held_results_budget=ByteSize.mebibytes(256),
            ),
            idempotency_key_horizon=timedelta(days=1),
            worker_profiles={
                'web': WorkerProfile(
                    isolated=IsolatedChildren(count=1),
                    held_results_budget=ByteSize.mebibytes(64),
                ),
            },
        )
        assert config.worker_profiles['web'].held_results_budget == ByteSize.mebibytes(64)

    @pytest.mark.parametrize('size_bytes', [0, MAXIMUM_BYTES + 1])
    def test_a_profile_budget_outside_its_bound_is_refused(self, size_bytes: int) -> None:
        with pytest.raises(ConfigurationError) as refused:
            WorkerProfile(
                isolated=IsolatedChildren(count=1),
                held_results_budget=ByteSize.bytes(size_bytes),
            )
        assert refused.value.code is HorsiesErrorCode.OUTAGE_TOLERANCE_INVALID


class TestInTheManifest:
    def test_none_is_no_tolerance(self) -> None:
        assert outage_tolerance_manifest(
            OutageTolerance.none()
        ) == wire.OutageToleranceManifestNoTolerance()

    def test_tolerate_carries_both_values(self) -> None:
        manifest = outage_tolerance_manifest(
            OutageTolerance.tolerate(
                duration=timedelta(seconds=60),
                held_results_budget=ByteSize.mebibytes(256),
            ),
        )
        assert manifest == wire.OutageToleranceManifestTolerate(
            duration_ms=60_000,
            held_results_budget_bytes=268_435_456,
        )

    def test_a_profile_without_an_override_keeps_the_app_budget(self) -> None:
        manifest = worker_profile_manifest(WorkerProfile(isolated=IsolatedChildren(count=1)))
        assert manifest.held_results_budget == wire.HeldResultsBudgetChoiceNoOverride()

    def test_a_profile_override_carries_its_bytes(self) -> None:
        manifest = worker_profile_manifest(
            WorkerProfile(
                isolated=IsolatedChildren(count=1),
                held_results_budget=ByteSize.mebibytes(64),
            ),
        )
        assert manifest.held_results_budget == wire.HeldResultsBudgetChoiceBudget(
            bytes=67_108_864,
        )

    def test_the_bounds_are_the_core_bounds(self) -> None:
        assert (wire.OUTAGE_DURATION_MS_MIN, wire.OUTAGE_DURATION_MS_MAX) == (1, 3_600_000)
        assert (
            wire.HELD_RESULTS_BUDGET_BYTES_MIN,
            wire.HELD_RESULTS_BUDGET_BYTES_MAX,
        ) == (1, 16 * 1024**3)
