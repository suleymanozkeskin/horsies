//! The rules of a table of the schema `perennial`, wherever the schema keeps
//! them: as a constraint of the table (a CHECK or a foreign key), or as a
//! rule of the row rule functions of the table
//! (`core/store/baseline/0002_row_rules.sql`, which `tools/row-rules/generate.py`
//! writes). A test names a rule by the name of its constraint in
//! `core/store/baseline/0001_schema.sql`.

use tokio_postgres::Client;

/// Where the schema keeps a rule of a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RulePlace {
    /// A constraint of the table.
    Constraint,
    /// A rule of the row rule functions of the table.
    RowRule,
}

/// Where the schema keeps the rule `rule` of `perennial.<table>`. Panics when
/// the table has no rule of that name, or has it in both places.
async fn rule_place(client: &Client, table: &str, rule: &str) -> RulePlace {
    let found = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_constraint c \
                            WHERE c.conrelid = to_regclass('perennial.' || $1::text) \
                              AND c.conname = $2::text), \
                    EXISTS (SELECT 1 FROM pg_proc p \
                            JOIN pg_namespace n ON n.oid = p.pronamespace \
                            WHERE n.nspname = 'perennial' AND p.proname = $1::text || '_refuse_row' \
                              AND strpos(p.prosrc, 'CONSTRAINT = ' || quote_literal($2::text)) > 0)",
            &[&table, &rule],
        )
        .await
        .unwrap_or_else(|cause| panic!("find the rule {rule} of perennial.{table}: {cause:?}"));
    match (found.get::<_, bool>(0), found.get::<_, bool>(1)) {
        (true, false) => RulePlace::Constraint,
        (false, true) => RulePlace::RowRule,
        (false, false) => panic!("perennial.{table} has no rule {rule}"),
        (true, true) => panic!(
            "perennial.{table} has the rule {rule} as a constraint and in its row rule functions"
        ),
    }
}

/// The definitions of the row rule functions of `perennial.<table>`, as
/// `pg_get_functiondef` gives them: a `CREATE OR REPLACE FUNCTION` statement for
/// `<table>_refuse_row`, then one for `<table>_row_rules`.
async fn row_rule_functions(client: &Client, table: &str) -> String {
    client
        .query_one(
            "SELECT string_agg(pg_get_functiondef(p.oid), E';\\n' ORDER BY p.proname) FROM pg_proc p \
             JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'perennial' \
               AND p.proname IN ($1::text || '_refuse_row', $1::text || '_row_rules')",
            &[&table],
        )
        .await
        .unwrap_or_else(|cause| {
            panic!("read the row rule functions of perennial.{table}: {cause:?}")
        })
        .get(0)
}

/// The text of the rule `rule` in the definitions of the row rule functions: the
/// expression of its refusal, which stands two lines above the constraint
/// name. Panics when the definition has no such refusal. Pure.
fn row_rule_text<'a>(definition: &'a str, rule: &str) -> &'a str {
    let lines: Vec<&str> = definition.lines().collect();
    let name_line = format!("CONSTRAINT = '{rule}',");
    let named = lines
        .iter()
        .position(|line| line.trim() == name_line)
        .unwrap_or_else(|| panic!("no refusal of the rule {rule} in:\n{definition}"));
    named
        .checked_sub(2)
        .and_then(|test| lines[test].trim().strip_prefix("IF NOT ("))
        .and_then(|rest| rest.strip_suffix(") THEN"))
        .unwrap_or_else(|| {
            panic!("no test before the refusal of the rule {rule} in:\n{definition}")
        })
}

/// What a line of the row rule functions is for one rule text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuleLine {
    /// The rule in the test of `<table>_row_rules`, which passes a row that
    /// breaks no rule.
    FirstTest,
    /// The test of the refusal of the rule in `<table>_refuse_row`.
    Refusal,
    /// A line of another rule, or no rule.
    Other,
}

/// What `line` is for the rule text `text`. Pure.
fn rule_line(line: &str, text: &str) -> RuleLine {
    let trimmed = line.trim();
    let in_first_test = trimmed == format!("IF ({text}) IS NOT FALSE")
        || trimmed == format!("AND ({text}) IS NOT FALSE");
    match trimmed == format!("IF NOT ({text}) THEN") {
        true => RuleLine::Refusal,
        false => match in_first_test {
            true => RuleLine::FirstTest,
            false => RuleLine::Other,
        },
    }
}

/// The text that stands in the place of a lifted rule.
const LIFTED: &str = "true";

/// The definitions of the row rule functions with the rule `rule` lifted:
/// [`LIFTED`] stands in the place of its text in the first test and in its
/// refusal, so every other rule holds as before. A rule that is lifted
/// already leaves the definition as it is. Panics when the rule is not once
/// in each of the two places. Pure.
fn without_row_rule(definition: &str, rule: &str) -> String {
    let text = row_rule_text(definition, rule);
    match text == LIFTED {
        true => definition.to_owned(),
        false => with_rule_text_lifted(definition, rule, text),
    }
}

/// `definition` with [`LIFTED`] in the place of the text `text` of the rule
/// `rule`, in the first test and in the refusal of the rule. Pure.
fn with_rule_text_lifted(definition: &str, rule: &str, text: &str) -> String {
    let rule_in_brackets = format!("({text})");
    let kinds: Vec<RuleLine> = definition
        .lines()
        .map(|line| rule_line(line, text))
        .collect();
    for place in [RuleLine::FirstTest, RuleLine::Refusal] {
        let lines_of_place = kinds.iter().filter(|kind| **kind == place).count();
        assert_eq!(
            lines_of_place, 1,
            "the rule {rule} is not once in the place {place:?} of:\n{definition}"
        );
    }
    definition
        .lines()
        .zip(&kinds)
        .map(|(line, kind)| match kind {
            RuleLine::FirstTest | RuleLine::Refusal => {
                line.replacen(&rule_in_brackets, &format!("({LIFTED})"), 1)
            }
            RuleLine::Other => line.to_owned(),
        })
        .collect::<Vec<String>>()
        .join("\n")
}

/// The expression of the rule `rule` of `perennial.<table>` over the columns
/// of the table.
pub async fn rule_expression(client: &Client, table: &str, rule: &str) -> String {
    match rule_place(client, table, rule).await {
        RulePlace::Constraint => client
            .query_one(
                "SELECT pg_get_expr(c.conbin, c.conrelid) FROM pg_constraint c \
                 WHERE c.conrelid = to_regclass('perennial.' || $1::text) \
                   AND c.conname = $2::text AND c.contype = 'c'",
                &[&table, &rule],
            )
            .await
            .unwrap_or_else(|cause| panic!("perennial.{table} has no CHECK {rule}: {cause:?}"))
            .get(0),
        RulePlace::RowRule => {
            row_rule_text(&row_rule_functions(client, table).await, rule).to_owned()
        }
    }
}

/// The statement that lifts the rule `rule` of `perennial.<table>`. For a
/// constraint it is the `ALTER TABLE` that drops it (a partitioned table
/// drops it from its partitions too). For a rule of the row rule functions it
/// is the definitions of both functions without the rule: the other rules of
/// the table stay, and a rule that is lifted already stays lifted. A
/// transaction that runs the statement and rolls back restores the rule.
/// The text of a row rule holds several commands, so it runs as a script and
/// not as a prepared statement.
pub async fn lift_statement(client: &Client, table: &str, rule: &str) -> String {
    match rule_place(client, table, rule).await {
        RulePlace::Constraint => format!("ALTER TABLE perennial.{table} DROP CONSTRAINT {rule}"),
        RulePlace::RowRule => without_row_rule(&row_rule_functions(client, table).await, rule),
    }
}

/// Lifts the rule `rule` of `perennial.<table>`: runs its [`lift_statement`]
/// on `client`.
pub(crate) async fn lift_rule(client: &Client, table: &str, rule: &str) {
    let lift = lift_statement(client, table, rule).await;
    client
        .batch_execute(&lift)
        .await
        .unwrap_or_else(|cause| panic!("{lift}: {cause:?}"));
}

#[cfg(test)]
mod tests {
    use super::{row_rule_text, without_row_rule};

    /// The row rule functions of a table with two rules, in the form of the build tool.
    const DEFINITION: &str =
        "CREATE OR REPLACE FUNCTION perennial.a_refuse_row(state smallint, kind smallint)
 RETURNS boolean
 LANGUAGE plpgsql
 IMMUTABLE PARALLEL SAFE
AS $function$
BEGIN
    IF NOT (kind IN (1, 2)) THEN
        RAISE EXCEPTION USING ERRCODE = 'check_violation', SCHEMA = 'perennial', TABLE = 'a',
            CONSTRAINT = 'a_kind_known',
            MESSAGE = 'new row for relation \"a\" violates check constraint \"a_kind_known\"';
    END IF;
    IF NOT (state IN (1, 2)) THEN
        RAISE EXCEPTION USING ERRCODE = 'check_violation', SCHEMA = 'perennial', TABLE = 'a',
            CONSTRAINT = 'a_state_known',
            MESSAGE = 'new row for relation \"a\" violates check constraint \"a_state_known\"';
    END IF;
    RAISE EXCEPTION USING ERRCODE = 'internal_error',
        MESSAGE = 'a_row_rules refused a row that breaks no rule of its list';
END
$function$
;
CREATE OR REPLACE FUNCTION perennial.a_row_rules(state smallint, kind smallint)
 RETURNS boolean
 LANGUAGE plpgsql
 IMMUTABLE PARALLEL SAFE
AS $function$
BEGIN
    IF (kind IN (1, 2)) IS NOT FALSE
       AND (state IN (1, 2)) IS NOT FALSE
    THEN
        RETURN true;
    END IF;
    RETURN perennial.a_refuse_row(state, kind);
END
$function$";

    #[test]
    fn the_text_of_a_rule_is_the_expression_of_its_refusal() {
        assert_eq!(row_rule_text(DEFINITION, "a_kind_known"), "kind IN (1, 2)");
        assert_eq!(
            row_rule_text(DEFINITION, "a_state_known"),
            "state IN (1, 2)"
        );
    }

    #[test]
    #[should_panic(expected = "no refusal of the rule a_other")]
    fn a_rule_that_the_function_does_not_hold_has_no_text() {
        let _ = row_rule_text(DEFINITION, "a_other");
    }

    #[test]
    fn a_lifted_rule_is_true_in_both_places_and_the_other_rule_stays() {
        let lifted = without_row_rule(DEFINITION, "a_state_known");
        assert!(lifted
            .contains("    IF (kind IN (1, 2)) IS NOT FALSE\n       AND (true) IS NOT FALSE\n"));
        assert!(lifted.contains("    IF NOT (true) THEN\n"));
        assert!(lifted.contains("    IF NOT (kind IN (1, 2)) THEN\n"));
        assert!(!lifted.contains("state IN (1, 2)"));
        assert_eq!(lifted.lines().count(), DEFINITION.lines().count());
    }

    #[test]
    fn a_rule_that_is_lifted_already_stays_lifted_beside_another_lifted_rule() {
        let one_lifted = without_row_rule(DEFINITION, "a_state_known");
        let both_lifted = without_row_rule(&one_lifted, "a_kind_known");
        assert_eq!(without_row_rule(&one_lifted, "a_state_known"), one_lifted);
        assert_eq!(without_row_rule(&both_lifted, "a_state_known"), both_lifted);
        assert_eq!(without_row_rule(&both_lifted, "a_kind_known"), both_lifted);
        assert_eq!(row_rule_text(&both_lifted, "a_kind_known"), "true");
    }

    #[test]
    fn the_first_rule_of_the_first_test_is_lifted_in_its_own_line() {
        let lifted = without_row_rule(DEFINITION, "a_kind_known");
        assert!(lifted
            .contains("    IF (true) IS NOT FALSE\n       AND (state IN (1, 2)) IS NOT FALSE\n"));
        assert!(lifted.contains("    IF NOT (state IN (1, 2)) THEN\n"));
        assert!(!lifted.contains("kind IN (1, 2)"));
    }
}
