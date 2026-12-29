"""The text of a rule that pydantic names in a refusal, with no part of the refused input.

The text of a refusal is stored, and the value codec of the app does not cover it. Most texts of pydantic name the rule only:
`Input should be greater than 0`. Some also show a part of the input: `Input tag 'secret' found using 'kind' ...`.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping
from typing import Any, Final, get_args

RULES_THAT_SHOW_NO_INPUT: Final[frozenset[str]] = frozenset((
    'arguments_type',
    'assertion_error',
    'bool_parsing',
    'bool_type',
    'bytes_too_long',
    'bytes_too_short',
    'bytes_type',
    'callable_type',
    'complex_str_parsing',
    'complex_type',
    'counter_type',
    'dataclass_exact_type',
    'dataclass_type',
    'date_from_datetime_inexact',
    'date_from_datetime_parsing',
    'date_future',
    'date_parsing',
    'date_past',
    'date_type',
    'datetime_from_date_parsing',
    'datetime_future',
    'datetime_object_invalid',
    'datetime_parsing',
    'datetime_past',
    'datetime_type',
    'decimal_max_digits',
    'decimal_max_places',
    'decimal_parsing',
    'decimal_type',
    'decimal_whole_digits',
    'default_factory_not_called',
    'deque_type',
    'dict_type',
    'ellipsis_error',
    'enum',
    'extra_forbidden',
    'finite_number',
    'float_parsing',
    'float_type',
    'fraction_parsing',
    'fraction_type',
    'frozen_dict_type',
    'frozen_field',
    'frozen_instance',
    'frozen_set_type',
    'get_attribute_error',
    'greater_than',
    'greater_than_equal',
    'int_from_float',
    'int_parsing',
    'int_parsing_size',
    'int_type',
    'invalid_key',
    'is_instance_of',
    'is_subclass_of',
    'iterable_type',
    'iteration_error',
    'json_invalid',
    'json_type',
    'less_than',
    'less_than_equal',
    'list_type',
    'literal_error',
    'mapping_type',
    'missing',
    'missing_argument',
    'missing_keyword_only_argument',
    'missing_positional_only_argument',
    'missing_sentinel_error',
    'model_attributes_type',
    'model_type',
    'multiple_argument_values',
    'multiple_of',
    'named_tuple_type',
    'needs_python_object',
    'no_such_attribute',
    'none_required',
    'ordered_dict_type',
    'recursion_depth_exceeded',
    'recursion_loop',
    'set_item_not_hashable',
    'set_type',
    'string_not_ascii',
    'string_pattern_mismatch',
    'string_too_long',
    'string_too_short',
    'string_type',
    'string_unicode',
    'time_delta_parsing',
    'time_delta_type',
    'time_parsing',
    'time_type',
    'timezone_aware',
    'timezone_naive',
    'too_long',
    'too_short',
    'tuple_type',
    'unexpected_keyword_argument',
    'unexpected_positional_argument',
    'union_tag_not_found',
    'url_parsing',
    'url_scheme',
    'url_syntax_violation',
    'url_too_long',
    'url_type',
    'uuid_type',
    'uuid_version',
    'value_error',
))
"""The rules of pydantic whose text holds no part of the input. `value_error` and `assertion_error` hold the words of a
validator of the program."""


def _is_rule_of_pydantic(rule: str) -> bool:
    """Whether `rule` is a rule that the loaded pydantic defines. Another name is an error type of the program
    (`PydanticCustomError`). With no list of pydantic to ask, every name counts as one of its rules."""
    core_schema = sys.modules.get('pydantic_core.core_schema')
    rules = get_args(getattr(core_schema, 'ErrorType', None))
    return not rules or rule in rules


# SAFETY: `problem` is one entry of `ValidationError.errors()`: its `ctx` holds the facts of the rule, of any type.
def rule_text(problem: Mapping[str, Any]) -> str:
    """The rule that the input broke, for a stored text: the text of pydantic when it holds no part of the input, or the
    words of the program for an error type of its own. A rule that this client does not know is named, and its text, which
    can hold the input, is left out."""
    rule = str(problem['type'])
    if rule in RULES_THAT_SHOW_NO_INPUT or not _is_rule_of_pydantic(rule):
        return str(problem['msg'])
    match problem:
        case {'type': 'union_tag_invalid', 'ctx': {'discriminator': discriminator, 'expected_tags': tags}}:
            return f'Input tag found using {discriminator} does not match any of the expected tags: {tags}'
        case {'type': 'uuid_parsing'}:
            return 'Input should be a valid UUID'
        case {'type': 'bytes_invalid_encoding', 'ctx': {'encoding': encoding}}:
            return f'Data should be valid {encoding}'
        case {'type': 'timezone_offset', 'ctx': {'tz_expected': expected}}:
            return f'Timezone offset of {expected} required'
        case _:
            return f'Input should follow the rule {rule} of pydantic'
