#!/usr/bin/env python3
"""Generate the row rule functions of the baseline schema.

PostgreSQL keeps no prepared form of a table CHECK between statements: each
statement that writes a row of a table reads the stored text of every CHECK of
that table again. The cost follows the length of the stored text, not the
number of rows. For a statement that writes one row it is larger than the write
itself.

PL/pgSQL keeps the parsed and planned form of its expressions for the session.
So this tool moves the rules of each table that has a CHECK into PL/pgSQL
functions, and the table keeps one CHECK that calls ``<table>_row_rules`` with
the columns that a rule reads:

  - the rule texts are the readable CHECK texts of ``0001_schema.sql``, with
    ``pg_catalog.`` before each function: that file stays the one source of
    every rule;
  - ``<table>_row_rules`` tests all rules in one expression. A CHECK passes when
    its expression is not false, so the test is
    ``(rule) IS NOT FALSE AND (rule) IS NOT FALSE ...``;
  - a row that fails the test goes to ``<table>_refuse_row``. A session loads
    the body of that function only when a row breaks a rule, so a session that
    writes valid rows does not hold the texts of the refusals;
  - ``<table>_refuse_row`` tests the rules one by one, in the byte order of
    their constraint names, which is the order in which PostgreSQL tests
    the CHECKs of a table. The first broken rule raises ``check_violation``
    (SQLSTATE 23514) with the name of its constraint, the name of the table
    and the message text of PostgreSQL for a broken CHECK;
  - a row that fails the test and breaks no rule is a defect of the generated
    functions: it raises ``internal_error``;
  - a table of ``COMMON_ROWS`` has a short test before the test of all rules, for
    each kind of row that the engine writes most to it. The short test fixes
    columns: to one value, to NULL, or to a value that is not NULL. The other
    columns that it names are open: it does not ask them. The rules that an open
    column can break stand in the short test as they are written, and every other
    rule is left out. So a row that passes a short test breaks no rule, when each
    rule that was left out holds for the fixed columns with every value of the
    open ones. The tool cannot see that: ``row_rules_proof.sql`` proves it for
    every value that a short test lets pass. A row that fails the short tests goes
    on to the test of all rules;
  - what tells a kind of row from the others stands alone, before the rest of its
    short test. PL/pgSQL prepares each expression that it reaches once in each
    transaction, so a row of another kind pays for that one small expression only.
    The kinds of a table are one chain: a row of one kind is not asked for a later
    one, also when it fails its short test.

The functions have no ``SET search_path``, and they run with the search path of
the writer. So the tool names the schema of each function that a rule calls, and
of ``<table>_refuse_row``. The first place of ``pg_catalog`` in every search path
is not enough: PostgreSQL takes a function of another schema when its argument
types fit better, for example ``cardinality(integer[])`` before
``pg_catalog.cardinality(anyarray)``. The same holds for an operator, and the tool
does not change operators: a rule of ``0001_schema.sql`` writes a cast that gives
the operator its exact form in ``pg_catalog``, or ``OPERATOR(pg_catalog.<@)`` when
there is only a form for any type.
The word lists below are closed. A rule with another word stops the tool.

Run the generated SQL after ``0001_schema.sql`` and before any leaf partition
is made, so that each leaf takes the one CHECK of its parent.

Usage:
  python3 tools/row-rules/generate.py \\
      --schema core/store/baseline/0001_schema.sql \\
      --out core/store/baseline/0002_row_rules.sql

  python3 tools/row-rules/generate.py \\
      --schema core/store/baseline/0001_schema.sql \\
      --out core/store/baseline/0002_row_rules.sql \\
      --check

Exit codes: 0; 1 when ``--check`` finds the output out of date; 2 when the
schema file is missing. A schema that the tool cannot read as it expects ends
the run with a message that names the table and the rule.
"""

from __future__ import annotations

import argparse
import difflib
import pathlib
import re
import sys
from dataclasses import dataclass

# The functions of pg_catalog that a rule calls. The tool writes each one with its schema.
CATALOG_FUNCTIONS: frozenset[str] = frozenset(
    {
        "octet_length", "cardinality", "array_position", "array_positions", "array_ndims", "array_lower",
        "num_nulls", "num_nonnulls", "ceil",
    }
)  # fmt: skip

# Every other word of a rule that is not a column of its table: SQL keywords, type names of casts, the
# expressions COALESCE, LEAST and GREATEST (SQL syntax, which no schema can replace), and the schema of an operator.
RULE_WORDS: frozenset[str] = frozenset(
    {
        "AND", "OR", "NOT", "IS", "NULL", "IN", "BETWEEN", "DISTINCT", "FROM",
        "CASE", "WHEN", "THEN", "ELSE", "END", "ALL", "ANY", "ARRAY", "TRUE", "FALSE",
        "smallint", "integer", "bigint", "numeric", "uuid", "text", "bytea", "boolean", "interval", "timestamptz",
        "coalesce", "least", "greatest", "OPERATOR", "pg_catalog",
    }
)  # fmt: skip

SCHEMA_NAME = "perennial"
# What stands between two tests of one IF: each test has a line of its own.
TEST_BREAK = "\n       AND "
SHORT_TEST_BREAK = "\n           AND "
WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
STRING_RE = re.compile(r"'[^']*'")
# A string literal, or a function of pg_catalog that a rule names without its schema.
CATALOG_CALL_RE = re.compile(r"'[^']*'|(?<![\w.])(?:" + "|".join(sorted(CATALOG_FUNCTIONS)) + r")(?=\s*\()")
# The form of the readable schema: a table, a column of a table, a CHECK of a table.
TABLE_RE = re.compile(r"^CREATE (?:UNLOGGED )?TABLE (\w+) \(\n", re.M)
COLUMN_RE = re.compile(r"^    ([a-z_][a-z0-9_]*) ([a-z]+(?: [a-z]+)*?)(\[\])?(?: NOT NULL| NULL|,|$)", re.M)
CHECK_RE = re.compile(r"CONSTRAINT (\w+) CHECK \(")

GENERATED_HEADER = (
    "-- Generated by tools/row-rules/generate.py from the baseline schema.",
    "-- Do not edit by hand; regenerate with:",
    "--   python3 tools/row-rules/generate.py --schema core/store/baseline/0001_schema.sql --out core/store/baseline/0002_row_rules.sql",
    "--",
    "-- PostgreSQL reads the stored text of every CHECK of a table again in each statement that writes the table, and",
    "-- keeps the planned expressions of a PL/pgSQL function for the session. For each table with a CHECK, the rules of",
    "-- its CHECKs are in the function <table>_row_rules, with the readable rule texts of 0001_schema.sql and the schema",
    "-- pg_catalog before each function that a rule calls (the functions run with the search path of the writer). The table",
    "-- has one CHECK that calls it with the columns that a rule reads. The function tests all rules in one expression (a",
    "-- rule holds when it is not false, as a CHECK does). A row that fails the test goes to <table>_refuse_row, which",
    "-- tests the rules one by one, in the byte order of their constraint names (the order of PostgreSQL). The first",
    "-- broken rule raises check_violation (23514) with the name of its constraint. A session loads <table>_refuse_row",
    "-- only when a row breaks a rule, so it does not hold the texts of the refusals. Apply after 0001_schema.sql and",
    "-- before any leaf partition is made.",
    "--",
    "-- The functions of the task runs and of the attempt queue first have a short test for each kind of row that the engine",
    "-- writes most. It fixes columns to one value, to NULL or to a value, and it has the rules that another column can",
    "-- break. The rules that it leaves out hold for the fixed columns: the test v57_row_rules_equivalence_proof proves it",
    "-- for every value that a short test lets pass. A row that fails the short tests goes on to the test of all rules. What",
    "-- tells a kind of row from the others stands alone: PL/pgSQL prepares each expression that it reaches once in each",
    "-- transaction, so a row of another kind pays for one small expression.",
    "",
)


@dataclass(frozen=True)
class Rule:
    """One CHECK of the readable schema: its constraint name, its expression on one line and the columns that it reads."""

    name: str
    expression: str
    columns: frozenset[str]


@dataclass(frozen=True)
class TableRules:
    """The rules of one table, in the byte order of their names, and the columns that they read, in table order."""

    table: str
    rules: tuple[Rule, ...]
    columns: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class CommonRow:
    """A kind of row that the engine writes most to a table.

    A column of `first` and of `equal` has that value, and a column of `present` has a value. A column of `open` may have
    any value or none, and the test does not ask it. Every other column that a rule of the table reads is NULL.
    """

    kind: str
    # What tells this kind from the other rows of the table. The function asks it alone, before the rest.
    first: tuple[tuple[str, int], ...]
    equal: tuple[tuple[str, int], ...]
    present: tuple[str, ...]
    open: tuple[str, ...]
    # The rules that a value of an open column can break, without the name of the table. They stay in the short test.
    kept: tuple[str, ...]


def entries_of(owner: str, origin: int, names_of_the_owner: tuple[str, ...]) -> tuple[CommonRow, ...]:
    """The rows of a queue entry with no run limit at its first attempt, from its insert to its begin."""
    same = (("attempt", 1), ("suspect_count", 0), ("failed_begins", 0))
    claim = (*names_of_the_owner, "claim_generation", "worker_id")
    open_after_a_claim = ("due_at", "lease_until", "claimed_at", "priority", "queue_stripe", "cluster_stripe")
    kept_after_a_claim = ("claimed_at_by_state", "lease_by_state", "priority_range")
    return (
        CommonRow(
            kind=f"the waiting entry of {owner}",
            first=(("state", 1), ("origin", origin)),
            equal=(*same, ("claims", 0)),
            present=names_of_the_owner,
            open=("due_at", "priority"),
            kept=("priority_range",),
        ),
        CommonRow(
            kind=f"the claimed entry of {owner}",
            first=(("state", 2), ("origin", origin)),
            equal=(*same, ("claims", 1)),
            present=claim,
            open=open_after_a_claim,
            kept=kept_after_a_claim,
        ),
        CommonRow(
            kind=f"the begun entry of {owner}",
            first=(("state", 3), ("origin", origin)),
            equal=(*same, ("claims", 1)),
            present=(*claim, "begun_at"),
            open=open_after_a_claim,
            kept=kept_after_a_claim,
        ),
    )


# The columns of a task run that its caller or its definition gives, and the rules that their values can break.
GIVEN_FOR_A_RUN = ("trace_id", "due_at", "deadline", "priority", "max_attempts", "deadline_scope", "input", "trace_carrier")
KEPT_FOR_A_RUN = (
    "deadline_after_due", "deadline_scope", "input_length", "max_attempts_range", "priority_range", "trace_carrier_length", "trace_pair",
)  # fmt: skip

# The tables with a short test, and the rows that it is for. A row meets the tests in this order.
COMMON_ROWS: dict[str, tuple[CommonRow, ...]] = {
    "perennial_attempt_queue": (
        *entries_of("a send of an app", 1, ()),
        *entries_of("a workflow step", 4, ("workflow_run_id", "step_seq")),
    ),
    "perennial_task_runs": (
        CommonRow(
            kind="the task run of a send of an app with no run limit",
            first=(("origin", 1),),
            equal=(("invocation", 1), ("answer_limit_kind", 1)),
            present=("request_digest", "route_id"),
            open=(*GIVEN_FOR_A_RUN, "key_digest", "key_text"),
            kept=(*KEPT_FOR_A_RUN, "key_text_pair"),
        ),
        CommonRow(
            kind="the task run of a workflow step with no run limit",
            first=(("origin", 4),),
            equal=(),
            present=("workflow_run_id", "step_seq"),
            open=(*GIVEN_FOR_A_RUN, "invocation", "route_id"),
            kept=(*KEPT_FOR_A_RUN, "invocation_known", "route_by_invocation"),
        ),
    ),
}


def balanced(text: str, start: int) -> int:
    """The index after the ')' that closes the '(' at `start`. A comment and a string literal hold no bracket."""
    if text[start] != "(":
        raise SystemExit(f"row-rules: expected '(' at offset {start}")
    depth = 0
    i = start
    in_comment = False
    while i < len(text):
        ch = text[i]
        if in_comment:
            in_comment = ch != "\n"
        elif text.startswith("--", i):
            in_comment = True
        elif ch == "'":
            closing = text.find("'", i + 1)
            if closing < 0:
                raise SystemExit("row-rules: a string literal of the schema has no end")
            i = closing
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    raise SystemExit("row-rules: a bracket of the schema has no end")


def table_blocks(schema: str) -> list[tuple[str, str]]:
    """Each table of the schema with the text of its columns and constraints, in the order of the schema."""
    blocks: list[tuple[str, str]] = []
    for match in TABLE_RE.finditer(schema):
        start = match.end() - 2  # the '(' that opens the column list
        blocks.append((match.group(1), schema[start : balanced(schema, start)]))
    return blocks


def column_types(block: str) -> dict[str, str]:
    """The declared type of each column of a table block, in table order."""
    types: dict[str, str] = {}
    for match in COLUMN_RE.finditer(block):
        name, sql_type, array = match.group(1), match.group(2), match.group(3)
        if name not in ("constraint", "check"):
            types[name] = sql_type + ("[]" if array else "")
    return types


def one_line(readable: str) -> str:
    """The expression of a CHECK on one line: no `--` comment, each run of white space as one space."""
    without_comments = "\n".join(line.split("--", 1)[0] for line in readable.split("\n"))
    return " ".join(without_comments.split())


def with_catalog_schema(expression: str) -> str:
    """The expression with `pg_catalog.` before each function that it calls. A string literal stays as it is."""

    def named(found: re.Match[str]) -> str:
        text = found.group(0)
        return text if text.startswith("'") else f"pg_catalog.{text}"

    return CATALOG_CALL_RE.sub(named, expression)


def columns_read(table: str, name: str, expression: str, types: dict[str, str]) -> frozenset[str]:
    """The columns of the table that the rule `name` reads. A word that is no column and no rule word stops the tool."""
    found: set[str] = set()
    for word in WORD_RE.findall(STRING_RE.sub("''", expression)):
        if word in types:
            found.add(word)
        elif word not in RULE_WORDS and word not in CATALOG_FUNCTIONS:
            raise SystemExit(
                f"row-rules: {table}.{name}: the word {word!r} is no column of the table and is not in the "
                f"word lists of the tool. Add a function of pg_catalog to CATALOG_FUNCTIONS, and a keyword or a "
                f"type name to RULE_WORDS."
            )
    return frozenset(found)


def table_rules(table: str, block: str) -> TableRules:
    """The rules and the read columns of one table block that has a CHECK."""
    types = column_types(block)
    rules: list[Rule] = []
    for match in CHECK_RE.finditer(block):
        start = match.end() - 1
        end = balanced(block, start)
        expression = with_catalog_schema(one_line(block[start + 1 : end - 1]))
        read = columns_read(table, match.group(1), expression, types)
        rules.append(Rule(name=match.group(1), expression=expression, columns=read))
    rules.sort(key=lambda rule: rule.name.encode("ascii"))
    read_by_any = frozenset().union(*(rule.columns for rule in rules))
    columns = tuple((name, sql_type) for name, sql_type in types.items() if name in read_by_any)
    return TableRules(table=table, rules=tuple(rules), columns=columns)


def refusal(table: str, rule: Rule) -> str:
    """The statement that refuses a row that breaks the rule, as PostgreSQL refuses a broken CHECK."""
    message = f'new row for relation "{table}" violates check constraint "{rule.name}"'
    return (
        f"    IF NOT ({rule.expression}) THEN\n"
        f"        RAISE EXCEPTION USING ERRCODE = 'check_violation', SCHEMA = '{SCHEMA_NAME}', TABLE = '{table}',\n"
        f"            CONSTRAINT = '{rule.name}',\n"
        f"            MESSAGE = '{message}';\n"
        f"    END IF;"
    )


def boolean_function_sql(name: str, found: TableRules, body: str) -> str:
    """A PL/pgSQL function over the columns that the rules of the table read. `body` stands between BEGIN and END."""
    parameters = ",\n".join(f'    "{column}" {sql_type}' for column, sql_type in found.columns)
    return (
        f"CREATE FUNCTION {name}(\n{parameters}\n) RETURNS boolean\n"
        f"    LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE\n"
        f"    AS $rules$\n"
        f"BEGIN\n"
        f"{body}"
        f"END\n"
        f"$rules$;\n"
    )


def refuse_row_sql(found: TableRules) -> str:
    """The function that refuses a row under the name of the first rule that the row breaks."""
    refusals = "\n".join(refusal(found.table, rule) for rule in found.rules)
    return boolean_function_sql(
        f"{found.table}_refuse_row",
        found,
        f"{refusals}\n"
        f"    RAISE EXCEPTION USING ERRCODE = 'internal_error',\n"
        f"        MESSAGE = '{found.table}_row_rules refused a row that breaks no rule of its list';\n",
    )


def absent_columns(found: TableRules, row: CommonRow) -> list[str]:
    """The columns that are NULL in the common row, in table order. A column that `row` names twice, or that no rule
    reads, stops the tool."""
    named = [column for column, _ in (*row.first, *row.equal)] + [*row.present, *row.open]
    read = [column for column, _ in found.columns]
    if len(set(named)) != len(named) or not set(named) <= set(read):
        raise SystemExit(f"row-rules: {found.table}: the common row {row.kind!r} names a column twice, or one that no rule reads")
    return [column for column in read if column not in named]


def kept_rules(found: TableRules, row: CommonRow) -> list[Rule]:
    """The rules that stay in the short test, in the order of the table. A name that is no rule of the table, and a rule
    that reads no open column, stop the tool: such a rule holds for each row of the kind, or for none."""
    rules = {rule.name.removeprefix(f"{found.table}_"): rule for rule in found.rules}
    if needless := [name for name in row.kept if name not in rules or not rules[name].columns & set(row.open)]:
        raise SystemExit(f"row-rules: {found.table}: the common row {row.kind!r} keeps {needless}: no rules that read an open column")
    return [rule for name, rule in rules.items() if name in row.kept]


def short_test_sql(found: TableRules, row: CommonRow, keyword: str) -> str:
    """The short test of one common row. It has one test on each line: `row_rules_proof.sql` reads them from the function.
    `keyword` begins it: IF for the first one of the table, and ELSIF for each later one."""
    asked_alone = " AND ".join(f"{column} = {value}" for column, value in row.first)
    tests = [f"{column} = {value}" for column, value in row.equal]
    tests += [f"{column} IS NOT NULL" for column in row.present]
    tests.append(f"pg_catalog.num_nonnulls({', '.join(absent_columns(found, row))}) = 0")
    tests += [f"({rule.expression}) IS NOT FALSE" for rule in kept_rules(found, row)]
    return (
        f"    -- Short test: {row.kind}.\n"
        f"    {keyword} {asked_alone} THEN\n"
        f"        IF {SHORT_TEST_BREAK.join(tests)}\n"
        f"        THEN\n"
        f"            RETURN true;\n"
        f"        END IF;\n"
    )


def short_tests_sql(found: TableRules) -> str:
    """The short tests of the table in one chain, so a row that is of one kind is not asked for a later one. Empty for a
    table with no common row."""
    rows = COMMON_ROWS.get(found.table, ())
    chain = "".join(short_test_sql(found, row, "IF" if place == 0 else "ELSIF") for place, row in enumerate(rows))
    return f"{chain}    END IF;\n" if rows else ""


def row_rules_sql(found: TableRules) -> str:
    """The function that tests a row at once, first for the common rows of the table and then for all rules. It gives a row
    that fails to the refusing function."""
    test = TEST_BREAK.join(f"({rule.expression}) IS NOT FALSE" for rule in found.rules)
    arguments = ", ".join(f'"{column}"' for column, _ in found.columns)
    return boolean_function_sql(
        f"{found.table}_row_rules",
        found,
        f"{short_tests_sql(found)}"
        f"    IF {test}\n"
        f"    THEN\n"
        f"        RETURN true;\n"
        f"    END IF;\n"
        f"    RETURN {SCHEMA_NAME}.{found.table}_refuse_row({arguments});\n",
    )


def table_sql(found: TableRules) -> str:
    """The two functions of one table and the CHECK that calls the first test."""
    name = f"{found.table}_row_rules"
    drops = ",\n".join(f"    DROP CONSTRAINT {rule.name}" for rule in found.rules)
    arguments = ", ".join(column for column, _ in found.columns)
    count = len(found.rules)
    counted = "1 rule" if count == 1 else f"{count} rules"
    return (
        f"-- {found.table}: {counted}\n"
        f"{refuse_row_sql(found)}"
        f"{row_rules_sql(found)}"
        f"ALTER TABLE {found.table}\n{drops},\n"
        f"    ADD CONSTRAINT {name} CHECK ({name}({arguments}));\n"
        f"COMMENT ON CONSTRAINT {name} ON {found.table} IS\n"
        f"    'the {counted} of this table, in the function of the same name; "
        f"a broken rule is refused under the name of its own constraint';\n"
    )


def generate(schema: str) -> tuple[str, dict[str, int]]:
    """The generated SQL text for the schema text, and the counts of tables, rules and arguments."""
    totals = {"tables": 0, "rules": 0, "arguments": 0}
    parts = ["\n".join(GENERATED_HEADER)]
    for table, block in table_blocks(schema):
        if CHECK_RE.search(block) is None:
            continue
        found = table_rules(table, block)
        totals["tables"] += 1
        totals["rules"] += len(found.rules)
        totals["arguments"] += len(found.columns)
        parts.append(table_sql(found))
    if totals["tables"] == 0:
        raise SystemExit("row-rules: the schema has no table with a CHECK")
    if unknown := COMMON_ROWS.keys() - {table for table, block in table_blocks(schema) if CHECK_RE.search(block)}:
        raise SystemExit(f"row-rules: COMMON_ROWS names tables that have no CHECK in the schema: {sorted(unknown)}")
    return "\n".join(parts), totals


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate or verify the row rule functions of the baseline schema.")
    parser.add_argument("--schema", required=True, type=pathlib.Path, help="Path to the readable baseline schema.")
    parser.add_argument("--out", required=True, type=pathlib.Path, help="Path to the generated row rules file.")
    parser.add_argument(
        "--check", action="store_true", help="Verify that --out is up to date with --schema, without writing."
    )
    parser.add_argument("--quiet", action="store_true", help="Print nothing on success.")
    return parser.parse_args(argv)


def summary(totals: dict[str, int]) -> str:
    return f"tables={totals['tables']} rules={totals['rules']} arguments={totals['arguments']}"


def check(out: pathlib.Path, schema: pathlib.Path, expected: str, totals: dict[str, int], quiet: bool) -> int:
    """Compares the file `out` with the expected text. Returns the exit code."""
    regenerate = f"  python3 tools/row-rules/generate.py --schema {schema} --out {out}"
    if not out.is_file():
        print(f"row-rules: {out} does not exist. Generate it with:\n{regenerate}", file=sys.stderr)
        return 1
    actual = out.read_text(encoding="utf-8")
    if actual != expected:
        diff = list(
            difflib.unified_diff(
                actual.splitlines(keepends=True), expected.splitlines(keepends=True), fromfile=str(out), tofile="<generated>", n=2
            )
        )
        print(f"row-rules: {out} is out of date with {schema}. Regenerate with:\n{regenerate}", file=sys.stderr)
        sys.stderr.writelines(diff[:40])
        if len(diff) > 40:
            print(f"... ({len(diff) - 40} more diff lines omitted)", file=sys.stderr)
        return 1
    if not quiet:
        print(f"row-rules: ok ({out} up-to-date; {summary(totals)})")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not args.schema.is_file():
        print(f"row-rules: schema file not found: {args.schema}", file=sys.stderr)
        return 2
    expected, totals = generate(args.schema.read_text(encoding="utf-8"))
    if args.check:
        return check(args.out, args.schema, expected, totals, args.quiet)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(expected, encoding="utf-8")
    if not args.quiet:
        print(f"row-rules: wrote {args.out} ({summary(totals)})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
