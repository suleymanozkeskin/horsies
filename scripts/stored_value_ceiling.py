#!/usr/bin/env python3
"""Write the ceiling of one stored value into each text that states it, from the one constant STORED_VALUE_MAXIMUM of the core.

    python3 scripts/stored_value_ceiling.py          write the texts
    python3 scripts/stored_value_ceiling.py --check  exit 1 when a text differs, with its name

SQL files, specification texts and pages cannot read a Rust constant. A place is named by the words before its number and not by the
number: the limit of a wrapper (value + margin) can be equal to an earlier limit of a value. A place that does not occur as often as it
states stops the program, so a moved text cannot drop out in silence.

Then run the programs that read these texts: scripts/write_generated_files.sh.
"""
from __future__ import annotations

import re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MIB = 1024 * 1024
SCHEMA = 'core/store/baseline/0001_schema.sql'
DDL_CHECK = 'core/src/sql_tests/cases/v57/ddl_check_v57.sql'
ENCODED_BOUND = r'bytes, 1,024 to [0-9,]+ \(1 KiB to '

# (file, the words before the number, the form of the number, how often)
PLACES: tuple[tuple[str, str, str, int], ...] = (
    (SCHEMA, r'STORED_VALUE_MAXIMUM +=[ ]', 'value', 1),
    (SCHEMA, r'STORED_VALUE_MAXIMUM +=[ ][0-9]+ bytes \(', 'mib', 1),
    (SCHEMA, r'AND octet_length\(input\) <= ', 'value', 1),
    (SCHEMA, r'_input_length CHECK \(octet_length\((?:static_)?input\) <= ', 'value', 3),
    (SCHEMA, r'_result_length CHECK \(octet_length\(result\) <= ', 'value', 1),
    (SCHEMA, r'AND octet_length\(value\) <= ', 'value', 1),
    (SCHEMA, r'_signals_payload_length CHECK \(octet_length\(payload\) <= ', 'value', 1),
    (SCHEMA, r'stored_value_limit BETWEEN 1024 AND ', 'value', 1),
    (SCHEMA, r'_error_data_length CHECK \(octet_length\(error_data\) <= ', 'wrapper', 2),
    (SCHEMA, r'_result_or_error_length CHECK \(octet_length\(result_or_error\) <= ', 'wrapper', 1),
    (SCHEMA, r'_envelope_length CHECK \(octet_length\(envelope\) <= ', 'wrapper', 1),
    (SCHEMA, r'_caller_commands_payload_length CHECK \(octet_length\(payload\) <= ', 'wrapper', 1),
    ('core/store/src/broker/outbox.rs', r'octet_length\(payload\) >= 1\) AND \(octet_length\(payload\) <= ', 'wrapper', 1),
    ('core/store/src/broker/outbox/app_outbox.rs', r'octet_length\(payload\) BETWEEN 1 AND ', 'wrapper', 1),
    ('core/store/src/broker/outbox/app_outbox_install.sql', r'octet_length\(payload\) BETWEEN 1 AND ', 'wrapper', 1),
    (DDL_CHECK, r"_static_input_length'\)\n +AND c\.definition LIKE '%<= ", 'value', 1),
    (DDL_CHECK, r"'perennial_caller_commands_payload_length'\)\n +AND c\.definition LIKE '%<= ", 'wrapper', 1),
    (DDL_CHECK, r"_stored_value_limit_range'\n +AND c\.definition LIKE '%", 'value', 1),
    ('core/src/sql_tests/cases/v57/v57_setup.sql', r'VALUES \(now\(\), 1, ', 'value', 1),
    ('core/durable/src/durable/semantics_tests.rs', r'message\.contains\("is above ', 'value', 1),
    ('core/model/src/core/defaults.rs', r'encoded size of a single stored user value \(', 'mib', 1),
    ('core/model/src/core/value_codec.rs', r'for a raw user value column \(', 'mib', 1),
    ('core/store/src/broker/registries.rs', r'stored_value_limit` and schedule inputs \(', 'mib', 1),
    ('core/store/src/broker/terminalization.rs', r'Defaults to \[`STORED_VALUE_MAXIMUM`\] \(', 'mib', 1),
    ('core/worker/src/worker/held_ends.rs', r'\(`STORED_VALUE_MAXIMUM`, ', 'mib', 1),
    ('spec/model/definitions.toml', r'StoredValueLimit\.at_most_bytes\(1 KiB\.\.', 'mib', 1),
    ('clients/python/perennial/_definitions.py', r'bytes, 1,024 to ', 'commas', 1),
    ('clients/python/perennial/_definitions.py', ENCODED_BOUND, 'mib', 1),
    ('clients/python/perennial/_definitions.py', r'that Perennial can store: ', 'mib', 1),
    ('spec/python/perennial/_definitions.pyi', r'bytes, 1,024 to ', 'commas', 1),
    ('spec/python/perennial/_definitions.pyi', ENCODED_BOUND, 'mib', 1),
    ('spec/python/perennial/_definitions.pyi', r'that Perennial can store: ', 'mib', 1),
    ('clients/python/tests/unit/test_declared_numbers_reach_the_check.py', r"STORED_VALUE_BOUND: Final = '1024\.\.=", 'value', 1),
    ('clients/python/tests/unit/test_declared_numbers_reach_the_check.py', r'\(spec: 1 KiB\.\.', 'mib', 1),
    ('clients/python/tests/unit/test_pu_config_checks.py', r"at_most_bytes\(n\)\), \(1024, ", 'mib', 1),
    ('clients/python/tests/unit/test_pu_config_checks.py', r"at_most_bytes\(n\)\), \(1024, [0-9]+ \* 1024 \* 1024\), \(1023, ", 'mib', 1),
    ('clients/python/tests/unit/test_pu_config_checks.py', r"\* 1024 \* 1024 \+ 1\), '1024\.\.=", 'value', 1),
    ('clients/typescript/tests/integration/old_config_bounds.test.ts', r'atMostBytes\(v\) \}\), accepted: \[1024, ', 'rust', 1),
    ('clients/typescript/perennial/src/api/types.ts', r'bytes, 1,024 to ', 'commas', 1),
    ('clients/typescript/perennial/src/api/types.ts', ENCODED_BOUND, 'mib', 1),
    ('clients/typescript/perennial/src/api/types.ts', r'that Perennial can store: ', 'mib', 1),
    ('spec/typescript/perennial.d.ts', r'bytes, 1,024 to ', 'commas', 1),
    ('spec/typescript/perennial.d.ts', ENCODED_BOUND, 'mib', 1),
    ('spec/typescript/perennial.d.ts', r'that Perennial can store: ', 'mib', 1),
    ('website/src/content/docs/typescript/configuration/app-config.md', r'one stored input, output, payload or published value \(1 KiB to ', 'mib', 1),
    ('website/src/content/docs/workers/worker-architecture.md', r'stored_value_limit=\)` \| 8 MiB \| 1 KiB to ', 'mib', 1),
    ('website/src/content/docs/internals/database-schema.md', r'published value\): schema ceiling \| ', 'commas', 1),
    ('website/src/content/docs/internals/database-schema.md', r'published value\): schema ceiling \| [0-9,]+ bytes \(', 'mib', 1),
    ('website/src/content/docs/internals/database-schema.md', r'by default \(1 KiB to ', 'mib', 1),
    ('website/src/content/docs/internals/serialization.md', r'At most `n` bytes, 1,024 to ', 'commas', 1),
    ('website/src/content/docs/internals/serialization.md', r'that Perennial can store: ', 'mib', 1),
    ('core/model/src/core/config/payload.rs', r'\n/// (?=[0-9]+ MiB\)\.)', 'mib', 1),
    ('core/src/sql_tests/cases/v57/row_rules_proof.sql', r'(?i:a value over a length bound of )', 'mib', 2),
    ('clients/rust/perennial/src/definitions.rs', r'bytes, 1,024 to ', 'commas', 1),
    ('clients/rust/perennial/src/definitions.rs', ENCODED_BOUND, 'mib', 1),
    ('clients/rust/perennial/src/definitions.rs', r'that Perennial can store: ', 'mib', 1),
    ('spec/rust/perennial/src/definitions.rs', r'bytes, 1,024 to ', 'commas', 1),
    ('spec/rust/perennial/src/definitions.rs', ENCODED_BOUND, 'mib', 1),
    ('spec/rust/perennial/src/definitions.rs', r'that Perennial can store: ', 'mib', 1),
    ('clients/python/tests/integration/test_body_end_texts.py', r'\(above the maximum of ', 'mib', 1),
    ('clients/python/tests/unit/test_body_end_above_stored_maximum.py', r'small in memory, and above the ', 'mib', 1),
    ('clients/python/tests/e2e/scenarios/programs/records.py', r'The setting allows 1 KiB to ', 'mib', 1),
    ('clients/typescript/tests/e2e/scenarios/programs/records.ts', r'The setting allows 1 KiB to ', 'mib', 1),
    ('clients/typescript/tests/integration/durable_end_over_stored_value_bound.test.ts', r'\n// (?=[0-9]+ MiB\)\. Needs Postgres)', 'mib', 1),
    ('website/src/content/docs/internals/serialization.md', r'`STORED_SCHEDULE_INPUT` \| ', 'commas', 1),
    ('website/src/content/docs/internals/serialization.md', r'`ERROR_DATA`, `REPLY` \| ', 'wrapper_commas', 1),
    ('website/src/content/docs/internals/serialization.md', r'when the JSON text is above ', 'commas', 1),
    ('website/src/content/docs/operations/app-outbox-ddl.md', r'octet_length\(payload\) BETWEEN 1 AND ', 'wrapper', 1),
)


def constant(file: str, name: str) -> int:
    found = re.search(rf'pub const {name}: usize = ([0-9_]+);', (ROOT / file).read_text(encoding='utf-8'))
    if found is None:
        sys.exit(f'{file} has no constant {name} with a plain number')
    return int(found[1].replace('_', ''))


def main() -> None:
    value = constant('core/model/src/core/defaults.rs', 'STORED_VALUE_MAXIMUM')
    if value % MIB:
        sys.exit(f'STORED_VALUE_MAXIMUM is {value}, and the texts state whole MiB')
    wrapper = value + constant('core/model/src/core/value_codec.rs', 'STORED_VALUE_WRAPPER_MARGIN')
    forms = {'value': str(value), 'wrapper': str(wrapper), 'rust': f'{value:_}', 'commas': f'{value:,}', 'wrapper_commas': f'{wrapper:,}', 'mib': str(value // MIB)}
    texts: dict[str, str] = {}
    for file, before, form, times in PLACES:
        text = texts.get(file) or (ROOT / file).read_text(encoding='utf-8')
        texts[file], found = re.subn(rf'({before})[0-9][0-9_,]*[0-9]|({before})[0-9]', lambda hit: (hit[1] or hit[2]) + forms[form], text)
        if found != times:
            sys.exit(f'{file}: the place {before!r} occurs {found} times, not {times}')
    changed = [file for file, text in texts.items() if text != (ROOT / file).read_text(encoding='utf-8')]
    if '--check' in sys.argv[1:]:
        sys.exit('\n'.join(f'{file} states another ceiling than STORED_VALUE_MAXIMUM' for file in changed) or 0)
    for file in changed:
        (ROOT / file).write_text(texts[file], encoding='utf-8')
    print(f'stored value ceiling {value}, wrapper {wrapper}: {len(changed)} files written, {len(PLACES)} places')


main()
