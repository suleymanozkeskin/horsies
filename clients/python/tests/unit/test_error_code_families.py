# tests/unit/test_error_code_families.py
"""Tests for the error code family design.

Covers:
- Tagged serialization format for built-in codes
- Round-trip identity (built-in enum identity survives JSON serialization)
- Custom code passthrough (non-reserved strings stay as plain str)
- Strict construction (reserved strings and foreign enums rejected)
- Nested model round-trip (the regression case)
- Family-level and member-level match behavior
- Collision guard on duplicate built-in values
- horsies check reserved-code collision detection
"""
from __future__ import annotations
from datetime import timedelta

import json
from enum import Enum as _Enum

import pytest
from pydantic import BaseModel, ValidationError

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.tasks import (
    BUILTIN_CODE_REGISTRY,
    BuiltInTaskCode,
    ContractCode,
    OperationalCode,
    OutcomeCode,
    RetrievalCode,
    TaskError,
)
from horsies.core.types.result import Ok, Result


pytestmark = [pytest.mark.unit]


# ---------------------------------------------------------------------------
# Tagged serialization format
# ---------------------------------------------------------------------------


class TestTaggedSerialization:
    """Built-in codes serialize as tagged dicts, custom codes stay as plain strings."""

    def test_builtin_code_serializes_as_tagged_dict(self) -> None:
        te = TaskError(code=OperationalCode.DATABASE_ERROR, message='err')
        data = te.model_dump(mode='json')
        assert data['code'] == {'__builtin_task_code__': 'DATABASE_ERROR'}

    def test_custom_code_serializes_as_plain_string(self) -> None:
        te = TaskError(code='MY_CUSTOM_CODE', message='custom')
        data = te.model_dump(mode='json')
        assert data['code'] == 'MY_CUSTOM_CODE'

    def test_none_is_refused(self) -> None:
        with pytest.raises(ValidationError, match='code must not be null'):
            TaskError.model_validate({'code': None, 'message': 'none'})

    @pytest.mark.parametrize(
        'code',
        [
            OperationalCode.WORKER_CRASHED,
            ContractCode.WORKFLOW_CONTEXT_MISSING_ID,
            RetrievalCode.WAIT_TIMEOUT,
            OutcomeCode.WORKFLOW_PAUSED,
        ],
        ids=lambda c: f'{type(c).__name__}.{c.name}',
    )
    def test_all_families_use_tagged_format(self, code: BuiltInTaskCode) -> None:
        te = TaskError(code=code, message='test')
        data = te.model_dump(mode='json')
        assert data['code'] == {'__builtin_task_code__': code.value}

    def test_model_dump_json_produces_tagged_format(self) -> None:
        te = TaskError(code=OutcomeCode.TASK_CANCELLED, message='cancelled')
        raw = te.model_dump_json()
        parsed = json.loads(raw)
        assert parsed['code'] == {'__builtin_task_code__': 'TASK_CANCELLED'}

    def test_model_dump_python_mode_also_uses_tagged_format(self) -> None:
        """model_dump() produces tagged dicts too (when_used='always').

        All serialization paths are safe: model_dump(), model_dump(mode='json'),
        model_dump_json(), and json.dumps(model_dump()).
        """
        te = TaskError(code=OutcomeCode.WORKFLOW_PAUSED, message='test')
        python_dict = te.model_dump()
        assert python_dict['code'] == {'__builtin_task_code__': 'WORKFLOW_PAUSED'}

        # json.dumps(model_dump()) → model_validate_json() is safe
        via_json_dumps = json.dumps(python_dict)
        restored = TaskError.model_validate_json(via_json_dumps)
        assert restored.code is OutcomeCode.WORKFLOW_PAUSED

    def test_model_dump_python_mode_custom_code_stays_plain(self) -> None:
        """Custom codes stay as plain strings in python-mode dump."""
        te = TaskError(code='MY_CUSTOM', message='test')
        python_dict = te.model_dump()
        assert python_dict['code'] == 'MY_CUSTOM'
        assert type(python_dict['code']) is str


# ---------------------------------------------------------------------------
# Round-trip coercion: built-in enum identity survives JSON round-trip
# ---------------------------------------------------------------------------


class TestRoundTripCoercion:
    """Built-in enum members must survive JSON serialization via model_validate."""

    @pytest.mark.parametrize(
        'code',
        [
            OperationalCode.DATABASE_ERROR,
            OperationalCode.TASK_EXCEPTION,
            ContractCode.NO_TYPE_AVAILABLE,
            RetrievalCode.RESULT_NOT_READY,
            OutcomeCode.WORKFLOW_PAUSED,
            OutcomeCode.SUB_WORKFLOW_FAILED,
        ],
        ids=lambda c: f'{type(c).__name__}.{c.name}',
    )
    def test_enum_identity_survives_json_roundtrip(
        self, code: BuiltInTaskCode,
    ) -> None:
        original = TaskError(code=code, message='test')
        serialized = original.model_dump_json()
        restored = TaskError.model_validate_json(serialized)

        assert restored.code is code
        assert isinstance(restored.code, type(code))

    @pytest.mark.parametrize(
        'code',
        [
            OperationalCode.WORKER_CRASHED,
            ContractCode.RETURN_TYPE_MISMATCH,
            RetrievalCode.WAIT_TIMEOUT,
            OutcomeCode.TASK_CANCELLED,
        ],
        ids=lambda c: f'{type(c).__name__}.{c.name}',
    )
    def test_enum_identity_survives_dict_json_roundtrip(
        self, code: BuiltInTaskCode,
    ) -> None:
        original = TaskError(code=code, message='test')
        as_dict = original.model_dump(mode='json')
        restored = TaskError.model_validate(as_dict)

        assert restored.code is code
        assert isinstance(restored.code, type(code))


# ---------------------------------------------------------------------------
# Custom code passthrough
# ---------------------------------------------------------------------------


class TestCustomCodePassthrough:
    """Custom codes as plain strings must remain str after round-trip."""

    @pytest.mark.parametrize(
        'custom_code',
        ['MY_CUSTOM_CODE', 'RATE_LIMITED', 'PAYMENT_DECLINED'],
    )
    def test_custom_code_stays_str_after_json_roundtrip(
        self, custom_code: str,
    ) -> None:
        original = TaskError(code=custom_code, message='test')
        serialized = original.model_dump_json()
        restored = TaskError.model_validate_json(serialized)

        assert restored.code == custom_code
        assert type(restored.code) is str

    def test_a_null_code_does_not_round_trip(self) -> None:
        with pytest.raises(ValidationError, match='code must not be null'):
            TaskError.model_validate_json('{"code": null, "message": "test"}')

    def test_former_hydration_code_is_a_custom_code(self) -> None:
        """``'PYDANTIC_HYDRATION_ERROR'`` is not reserved: it stays a
        plain ``str`` on construction and after a JSON round-trip."""
        original = TaskError(code='PYDANTIC_HYDRATION_ERROR', message='user')
        serialized = original.model_dump_json()
        restored = TaskError.model_validate_json(serialized)

        assert json.loads(serialized)['code'] == 'PYDANTIC_HYDRATION_ERROR'
        assert restored.code == 'PYDANTIC_HYDRATION_ERROR'
        assert type(restored.code) is str


# ---------------------------------------------------------------------------
# Strict construction
# ---------------------------------------------------------------------------


class TestStrictConstruction:
    """TaskError(...) rejects reserved built-in strings and foreign enums."""

    def test_reserved_string_rejected(self) -> None:
        with pytest.raises(ValueError, match='reserved built-in error code'):
            TaskError(code='WORKFLOW_PAUSED')

    def test_reserved_string_rejected_operational(self) -> None:
        with pytest.raises(ValueError, match='reserved built-in error code'):
            TaskError(code='DATABASE_ERROR')

    def test_reserved_string_rejected_contract(self) -> None:
        with pytest.raises(ValueError, match='reserved built-in error code'):
            TaskError(code='RETURN_TYPE_MISMATCH')

    def test_reserved_string_rejected_retrieval(self) -> None:
        with pytest.raises(ValueError, match='reserved built-in error code'):
            TaskError(code='RESULT_NOT_READY')

    def test_workflow_stopped_is_reserved_and_not_a_task_code(self) -> None:
        with pytest.raises(ValueError, match='reserved error code name'):
            TaskError(code='WORKFLOW_STOPPED')

    def test_workflow_stopped_is_not_a_built_in_code(self) -> None:
        with pytest.raises(ValueError, match='Unknown built-in task code'):
            TaskError.model_validate(
                {'code': {'__builtin_task_code__': 'WORKFLOW_STOPPED'}},
            )

    def test_dynamically_constructed_reserved_string_rejected(self) -> None:
        code = 'WORKFLOW' + '_' + 'PAUSED'
        with pytest.raises(ValueError, match='reserved built-in error code'):
            TaskError(code=code)

    def test_enum_member_accepted(self) -> None:
        te = TaskError(code=OutcomeCode.WORKFLOW_PAUSED, message='ok')
        assert te.code is OutcomeCode.WORKFLOW_PAUSED

    def test_custom_string_accepted(self) -> None:
        te = TaskError(code='MY_CUSTOM_CODE', message='ok')
        assert te.code == 'MY_CUSTOM_CODE'
        assert type(te.code) is str

    def test_str_subclass_with_reserved_value_rejected(self) -> None:
        class Sneaky(str):
            pass

        with pytest.raises(ValueError, match='reserved built-in error code'):
            TaskError(code=Sneaky('DATABASE_ERROR'))

    def test_custom_str_enum_with_reserved_value_rejected(self) -> None:
        class CustomCode(str, _Enum):
            COLLIDES = 'DATABASE_ERROR'

        with pytest.raises(ValueError, match='reserved built-in error code'):
            TaskError(code=CustomCode.COLLIDES)

    def test_custom_enum_member_is_kept_as_the_member(self) -> None:
        """A custom Enum member stays the member, and its stored text is its value."""

        class CustomCode(_Enum):
            CUSTOM = 'MY_CUSTOM_CODE'

        error = TaskError(code=CustomCode.CUSTOM)

        assert error.code is CustomCode.CUSTOM
        assert error.model_dump(mode='json')['code'] == 'MY_CUSTOM_CODE'

    def test_custom_enum_member_with_a_value_that_is_not_text_rejected(self) -> None:
        class CustomCode(_Enum):
            NUMBERED = 7

        with pytest.raises(ValueError, match='must have a str value'):
            TaskError(code=CustomCode.NUMBERED)

    def test_unknown_tagged_dict_rejected(self) -> None:
        with pytest.raises(ValidationError):
            TaskError.model_validate(
                {'code': {'__builtin_task_code__': 'NOT_A_REAL_CODE'}},
            )

    def test_non_tagged_dict_rejected(self) -> None:
        with pytest.raises(ValidationError):
            TaskError.model_validate(
                {'code': {'some_other_key': 'value'}},
            )


# ---------------------------------------------------------------------------
# Nested model round-trip (regression case)
# ---------------------------------------------------------------------------


class TestNestedModelRoundTrip:
    """TaskError nested inside user Pydantic models must survive round-trip.

    This was the regression introduced by the original two-path design:
    generic Pydantic model_validate() used to hit the strict validator,
    failing on valid persisted data.
    """

    def test_nested_taskerror_roundtrips_via_model_validate(self) -> None:
        class Payload(BaseModel):
            error: TaskError

        original = Payload(
            error=TaskError(
                code=OutcomeCode.WORKFLOW_PAUSED, message='paused',
            ),
        )
        data = original.model_dump(mode='json')
        restored = Payload.model_validate(data)

        assert restored.error.code is OutcomeCode.WORKFLOW_PAUSED

    def test_nested_taskerror_roundtrips_via_model_validate_json(self) -> None:
        class Payload(BaseModel):
            error: TaskError

        original = Payload(
            error=TaskError(
                code=OperationalCode.DATABASE_ERROR, message='err',
            ),
        )
        raw = original.model_dump_json()
        restored = Payload.model_validate_json(raw)

        assert restored.error.code is OperationalCode.DATABASE_ERROR

    def test_nested_user_string_roundtrips(self) -> None:
        class Payload(BaseModel):
            error: TaskError

        original = Payload(
            error=TaskError(code='MY_CODE', message='custom'),
        )
        raw = original.model_dump_json()
        restored = Payload.model_validate_json(raw)

        assert restored.error.code == 'MY_CODE'
        assert type(restored.error.code) is str

    def test_deeply_nested_taskerror_roundtrips(self) -> None:
        class Inner(BaseModel):
            error: TaskError

        class Outer(BaseModel):
            inner: Inner

        original = Outer(
            inner=Inner(
                error=TaskError(
                    code=RetrievalCode.TASK_NOT_FOUND, message='gone',
                ),
            ),
        )
        raw = original.model_dump_json()
        restored = Outer.model_validate_json(raw)

        assert restored.inner.error.code is RetrievalCode.TASK_NOT_FOUND


# ---------------------------------------------------------------------------
# Match behavior
# ---------------------------------------------------------------------------


class TestMatchBehavior:
    """Verify match/case works for both member-level and family-level matching."""

    def test_member_level_match(self) -> None:
        te = TaskError(code=OutcomeCode.WORKFLOW_PAUSED, message='paused')
        matched = False
        match te.code:
            case OutcomeCode.WORKFLOW_PAUSED:
                matched = True
            case _:
                pass
        assert matched

    def test_family_level_match(self) -> None:
        te = TaskError(code=OperationalCode.DATABASE_ERROR, message='err')
        matched_family: str | None = None
        match te.code:
            case OperationalCode():
                matched_family = 'operational'
            case ContractCode():
                matched_family = 'contract'
            case RetrievalCode():
                matched_family = 'retrieval'
            case OutcomeCode():
                matched_family = 'outcome'
            case _:
                matched_family = 'unknown'
        assert matched_family == 'operational'

    def test_family_match_after_roundtrip(self) -> None:
        """Family-level match must work after JSON round-trip."""
        te = TaskError(code=RetrievalCode.WAIT_TIMEOUT, message='timeout')
        restored = TaskError.model_validate_json(te.model_dump_json())

        matched_family: str | None = None
        match restored.code:
            case RetrievalCode():
                matched_family = 'retrieval'
            case _:
                matched_family = 'other'
        assert matched_family == 'retrieval'

    def test_user_string_does_not_match_family(self) -> None:
        te = TaskError(code='MY_CODE', message='custom')
        matched_family: str | None = None
        match te.code:
            case OperationalCode():
                matched_family = 'operational'
            case ContractCode():
                matched_family = 'contract'
            case RetrievalCode():
                matched_family = 'retrieval'
            case OutcomeCode():
                matched_family = 'outcome'
            case str():
                matched_family = 'user_string'
            case _:
                matched_family = 'unknown'
        assert matched_family == 'user_string'


# ---------------------------------------------------------------------------
# Registry integrity
# ---------------------------------------------------------------------------


class TestBuiltinCodeRegistry:
    """Verify the BUILTIN_CODE_REGISTRY is complete and consistent."""

    def test_registry_contains_all_families(self) -> None:
        for family in (OperationalCode, ContractCode, RetrievalCode, OutcomeCode):
            for member in family:
                assert member.value in BUILTIN_CODE_REGISTRY
                assert BUILTIN_CODE_REGISTRY[member.value] is member

    def test_registry_count(self) -> None:
        expected = (
            len(OperationalCode)
            + len(ContractCode)
            + len(RetrievalCode)
            + len(OutcomeCode)
        )
        assert len(BUILTIN_CODE_REGISTRY) == expected

    def test_no_cross_family_value_overlap(self) -> None:
        """Each string value appears in exactly one family."""
        all_values: dict[str, str] = {}
        for family in (OperationalCode, ContractCode, RetrievalCode, OutcomeCode):
            for member in family:
                family_name = type(member).__name__
                assert member.value not in all_values, (
                    f'{member.value} appears in both '
                    f'{all_values[member.value]} and {family_name}'
                )
                all_values[member.value] = family_name


# ---------------------------------------------------------------------------
# horsies check: reserved-code collision detection
# ---------------------------------------------------------------------------


class TestCheckReservedCodeCollision:
    """horsies check must flag statically visible reserved-code collisions."""

    def test_exception_mapper_collision_detected(self) -> None:
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig
        from horsies.core.errors import HorsiesErrorCode

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url='postgresql://x/y'),
                exception_mapper={ValueError: 'DATABASE_ERROR'},
            ),
        )
        errors = app._check_runtime_policy_safety()
        collision_errors = [
            e for e in errors
            if e.code == HorsiesErrorCode.CHECK_RESERVED_CODE_COLLISION
        ]
        assert len(collision_errors) == 1
        assert 'DATABASE_ERROR' in collision_errors[0].message
        assert 'OperationalCode' in collision_errors[0].message

    def test_global_default_collision_detected(self) -> None:
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig
        from horsies.core.errors import HorsiesErrorCode

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url='postgresql://x/y'),
                default_unhandled_error_code='DATABASE_ERROR',
            ),
        )
        errors = app._check_runtime_policy_safety()
        collision_errors = [
            e for e in errors
            if e.code == HorsiesErrorCode.CHECK_RESERVED_CODE_COLLISION
        ]
        assert len(collision_errors) == 1
        assert 'DATABASE_ERROR' in collision_errors[0].message

    def test_default_unhandled_exception_not_flagged(self) -> None:
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig
        from horsies.core.errors import HorsiesErrorCode

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url='postgresql://x/y'),
            ),
        )
        errors = app._check_runtime_policy_safety()
        collision_errors = [
            e for e in errors
            if e.code == HorsiesErrorCode.CHECK_RESERVED_CODE_COLLISION
        ]
        assert len(collision_errors) == 0

    def test_custom_string_not_flagged(self) -> None:
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig
        from horsies.core.errors import HorsiesErrorCode

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url='postgresql://x/y'),
                exception_mapper={ValueError: 'MY_CUSTOM_CODE'},
            ),
        )
        errors = app._check_runtime_policy_safety()
        collision_errors = [
            e for e in errors
            if e.code == HorsiesErrorCode.CHECK_RESERVED_CODE_COLLISION
        ]
        assert len(collision_errors) == 0

    def test_former_hydration_code_in_exception_mapper_not_flagged(self) -> None:
        """An ``exception_mapper`` value ``PYDANTIC_HYDRATION_ERROR`` passes the check."""
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig
        from pydantic import SecretStr

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url=SecretStr('postgresql://x/y'),
                ),
                exception_mapper={ValueError: 'PYDANTIC_HYDRATION_ERROR'},
            ),
        )
        errors = app._check_runtime_policy_safety()  # pyright: ignore[reportPrivateUsage]
        assert errors == []

    def test_former_hydration_code_as_default_not_flagged(self) -> None:
        """A ``default_unhandled_error_code`` of ``PYDANTIC_HYDRATION_ERROR`` passes the check."""
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig
        from pydantic import SecretStr

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(
                    database_url=SecretStr('postgresql://x/y'),
                ),
                default_unhandled_error_code='PYDANTIC_HYDRATION_ERROR',
            ),
        )
        errors = app._check_runtime_policy_safety()  # pyright: ignore[reportPrivateUsage]
        assert errors == []

    def test_per_task_exception_mapper_collision_detected(self) -> None:
        # The task wrapper freezes exception_mapper as MappingProxyType, so the
        # check must match Mapping, not dict, or this collision slips through.
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig
        from horsies.core.errors import HorsiesErrorCode

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url='postgresql://x/y'),
            ),
        )

        @app.task('boom', exception_mapper={ValueError: 'DATABASE_ERROR'})
        def boom() -> Result[int, TaskError]:
            return Ok(1)

        from types import MappingProxyType
        assert isinstance(app.tasks['boom'].exception_mapper, MappingProxyType)

        errors = app._check_runtime_policy_safety()
        collision_errors = [
            e for e in errors
            if e.code == HorsiesErrorCode.CHECK_RESERVED_CODE_COLLISION
        ]
        assert len(collision_errors) == 1
        assert 'DATABASE_ERROR' in collision_errors[0].message
        assert "task 'boom'" in collision_errors[0].notes

    def test_frozen_global_mapper_collision_detected(self) -> None:
        # A MappingProxyType global mapper must also be scanned (Mapping, not dict).
        from types import MappingProxyType
        from horsies.core.app import Horsies
        from horsies.core.models.app import AppConfig
        from horsies.core.models.broker import PostgresConfig
        from horsies.core.errors import HorsiesErrorCode

        app = Horsies(
            config=AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url='postgresql://x/y'),
                exception_mapper=MappingProxyType({ValueError: 'DATABASE_ERROR'}),
            ),
        )
        errors = app._check_runtime_policy_safety()
        collision_errors = [
            e for e in errors
            if e.code == HorsiesErrorCode.CHECK_RESERVED_CODE_COLLISION
        ]
        assert len(collision_errors) == 1
        assert 'DATABASE_ERROR' in collision_errors[0].message
