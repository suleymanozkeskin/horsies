"""The SQL text of the stored-key rewrite, made from the key map of `edits.py` (`edits.KEY_RENAMES`).

`stored_codes.py` writes this text into the stored-key section of the run table migration (`section_text`). A later
migration that rewrites other places of the same keys (the task inputs and the history) writes the same text from
the same map: it imports this module.

The text creates these functions; the migration that holds them drops them at its end (`DROPPED_FUNCTIONS`):

- the map, as tables: `horsies_stored_key_renames()`, `horsies_stored_engine_keys()`, `horsies_stored_error_keys()`,
  `horsies_stored_error_data_forms()`, `horsies_stored_key_value_renames()`;
- the rewrite: `horsies_stored_document_keys_renamed(text)` for a stored document (a task result, a task input) and
  `horsies_stored_error_keys_renamed(text)` for a stored error object (a run error). Each returns the new text and
  `form_broken`: true when the rewrite cannot read the text (it is not JSON, or deeper than `MAX_DOCUMENT_DEPTH`), or
  an object that the rewrite must change is not in the compact form of the writers (a rebuild of the object with no
  change differs from its stored text). Then the text stays as it is. A caller refuses such a row before the
  rewrite, with its place and row count (fails closed);
- `horsies_stored_old_engine_key_pattern()`: the anchored pattern of an old engine key, with white space allowed, for
  the end check of a migration.

Rules of the rewrite (each object is parsed with the `json` type, which keeps the text of each value):

- An engine key (prefix `__h_`) is renamed where it opens a member, anchored at `{` or `,`: a user key cannot start
  with `__h_`, and a quote right after `{` or `,` opens a key or closes a string, and then the next byte is not `_`.
  Each key of the map at the top level of the object under it is renamed too.
- In each error object (the `err` of a task result envelope, or a stored run error) each error key of the map is
  renamed. The data of the error is renamed only when the error has a built-in code of `error_data` and the data
  members are the form's members in order: a user value can hold a key with an old text.
- Every value keeps its stored text. An object is built again only when it changes, and only when the rebuild with
  no change equals its stored text.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Final

import edits

# A key of the map goes into SQL literals and a regular expression unquoted, so it holds these bytes only.
KEY_TEXT: Final = re.compile(r"[a-z_][a-z0-9_]*")
VALUE_TEXT: Final = re.compile(r"[a-z][a-z0-9_]*")
CODE_TEXT: Final = re.compile(r"[A-Z][A-Z0-9]*(_[A-Z0-9]+)*")
ENGINE_KEY_PREFIX: Final = "__h_"
# The deepest JSON level that the walk of a stored document reads: the strict read rule of the core bounds a stored
# value at 300 levels, and the walk stops at the first task result envelope or engine member.
MAX_DOCUMENT_DEPTH: Final = 300
# The markers that may stand in for the escape \u0000 while the rewrite reads a text: the escapes \ue000 to \uefff.
NUL_MARKER_COUNT: Final = 4096

DROPPED_FUNCTIONS: Final = (
    "horsies_stored_document_keys_renamed(text)",
    "horsies_stored_error_keys_renamed(text)",
    "horsies_stored_parts_renamed(text)",
    "horsies_stored_nul_free(text)",
    "horsies_stored_key_parts(json, integer)",
    "horsies_stored_envelope_renamed(json)",
    "horsies_stored_engine_object_renamed(json)",
    "horsies_stored_error_renamed(json)",
    "horsies_stored_data_renamed(text, json)",
    "horsies_stored_key_candidate(text)",
    "horsies_stored_object_text(json)",
    "horsies_stored_old_engine_key_pattern()",
    "horsies_stored_key_value_renames()",
    "horsies_stored_error_data_forms()",
    "horsies_stored_error_keys()",
    "horsies_stored_engine_keys()",
    "horsies_stored_key_renames()",
)


class MapFailure(Exception):
    """The key map breaks a rule of the rewrite."""


def checked_renames(renames: edits.StoredKeyRenames) -> edits.StoredKeyRenames:
    """`renames` after the rules of the rewrite. Raises MapFailure with the text that breaks a rule.

    Rules: each key and value is a plain lower-case name; a new key is not also an old key; each engine key starts
    with `__h_` and each other key does not; engine and error keys are keys of the map; a form has a code name, no
    member twice, and at least one member that the map renames or that has a value rename; no two forms are equal;
    a value rename names a key of a form.
    """
    for old, new in renames.keys.items():
        for text in (old, new):
            if KEY_TEXT.fullmatch(text) is None:
                raise MapFailure(f"edits.KEY_RENAMES: the key {text!r} is not a plain lower-case name")
        if new in renames.keys:
            raise MapFailure(f"edits.KEY_RENAMES: the new key {new!r} is also an old key")
        if old.startswith(ENGINE_KEY_PREFIX) != new.startswith(ENGINE_KEY_PREFIX):
            raise MapFailure(f"edits.KEY_RENAMES: {old!r} and {new!r} differ in the engine key prefix")
        if old.startswith(ENGINE_KEY_PREFIX) != (old in renames.engine_keys):
            raise MapFailure(f"edits.KEY_RENAMES: {old!r} is an engine key exactly when it starts with __h_")
    for key in (*renames.engine_keys, *renames.error_keys):
        if key not in renames.keys:
            raise MapFailure(f"edits.KEY_RENAMES: {key!r} is not a key of the map")
    value_keys = {value.key for value in renames.values}
    forms: set[tuple[str, tuple[str, ...]]] = set()
    for form in renames.error_data:
        if CODE_TEXT.fullmatch(form.code) is None:
            raise MapFailure(f"edits.KEY_RENAMES: the form code {form.code!r} is not a code name")
        if len(set(form.members)) != len(form.members) or not form.members:
            raise MapFailure(f"edits.KEY_RENAMES: the form of {form.code} has no member or a member twice")
        if not any(member in renames.keys or member in value_keys for member in form.members):
            raise MapFailure(f"edits.KEY_RENAMES: the form of {form.code} has nothing to rename")
        for member in form.members:
            if KEY_TEXT.fullmatch(member) is None:
                raise MapFailure(f"edits.KEY_RENAMES: the member {member!r} is not a plain lower-case name")
        if (form.code, form.members) in forms:
            raise MapFailure(f"edits.KEY_RENAMES: the form of {form.code} {form.members} is there twice")
        forms.add((form.code, form.members))
    form_members = {member for form in renames.error_data for member in form.members}
    for value in renames.values:
        for text in (value.old, value.new):
            if VALUE_TEXT.fullmatch(text) is None:
                raise MapFailure(f"edits.KEY_RENAMES: the value {text!r} is not a plain lower-case name")
        if value.key not in form_members:
            raise MapFailure(f"edits.KEY_RENAMES: the value key {value.key!r} is in no form")
    return renames


def literal(text: str) -> str:
    """`text` as an SQL literal. The rules of `checked_renames` leave no quote in it."""
    return "'" + text + "'"


def array(texts: Sequence[str]) -> str:
    """`texts` as an SQL text array."""
    return "ARRAY[" + ", ".join(literal(text) for text in texts) + "]"


def values_function(name: str, columns: str, rows: Sequence[str], comment: str) -> str:
    """A function `name()` that returns `rows` (each an SQL row text) as a table of `columns`."""
    body = ",\n".join(f"        ({row})" for row in rows)
    return f"""{comment}
CREATE FUNCTION {name}() RETURNS TABLE({columns})
    LANGUAGE sql IMMUTABLE
AS $$
    VALUES
{body}
$$;"""


def map_functions(renames: edits.StoredKeyRenames) -> str:
    """The functions that hold the map as tables."""
    keys = [f"{literal(old)}, {literal(new)}" for old, new in renames.keys.items()]
    engine = [f"{literal(key)}, {literal(renames.keys[key])}" for key in renames.engine_keys]
    error = [f"{literal(key)}, {literal(renames.keys[key])}" for key in renames.error_keys]
    forms = [f"{literal(form.code)}, {array(form.members)}" for form in renames.error_data]
    values = [f"{literal(value.key)}, {literal(value.old)}, {literal(value.new)}" for value in renames.values]
    return "\n\n".join(
        (
            values_function(
                "horsies_stored_key_renames",
                "old_key text, new_key text",
                keys,
                "-- horsies_stored_key_renames(): every stored key whose text this migration changes, with the old and the new\n"
                "-- text.",
            ),
            values_function(
                "horsies_stored_engine_keys",
                "old_key text, new_key text",
                engine,
                "-- horsies_stored_engine_keys(): the reserved engine keys (prefix __h_) of horsies_stored_key_renames(). Each\n"
                "-- is renamed where it opens a member; the keys at the top level of the object under it are renamed too.",
            ),
            values_function(
                "horsies_stored_error_keys",
                "old_key text, new_key text",
                error,
                "-- horsies_stored_error_keys(): the keys of horsies_stored_key_renames() at the top level of a stored error\n"
                "-- object, renamed in every error object of a result envelope and of a run error.",
            ),
            values_function(
                "horsies_stored_error_data_forms",
                "code text, members text[]",
                forms,
                "-- horsies_stored_error_data_forms(): the data that the engine writes with a built-in code (its new text), as\n"
                "-- the old keys in writer order. The keys and values of a data object are renamed only when its error has the\n"
                "-- code and its members are these, in this order: a user value can hold a key with an old text.",
            ),
            values_function(
                "horsies_stored_key_value_renames",
                "data_key text, old_value text, new_value text",
                values,
                "-- horsies_stored_key_value_renames(): the string values of a data key (its old text) that take a new text,\n"
                "-- inside the data forms of horsies_stored_error_data_forms() only.",
            ),
        )
    )


REWRITE_FUNCTIONS: Final = f"""\
-- horsies_stored_old_engine_key_pattern(): the pattern of an old engine key that opens a member, anchored at "{{" or
-- ",", with white space allowed. The end check of a migration reads it.
CREATE FUNCTION horsies_stored_old_engine_key_pattern() RETURNS text
    LANGUAGE sql IMMUTABLE
AS $$
    SELECT '[{{,]\\s*"(' || string_agg(k.old_key, '|' ORDER BY k.old_key) || ')"\\s*:' FROM horsies_stored_engine_keys() AS k
$$;

-- horsies_stored_object_text(p_object): the JSON object p_object built again from its members, in their order, each
-- value with its stored text, with no white space: the form that every writer writes. NULL gives NULL.
CREATE FUNCTION horsies_stored_object_text(p_object json) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT
AS $$
    SELECT '{{' || coalesce(string_agg(to_json(e.key)::text || ':' || e.value::text, ',' ORDER BY e.position), '') || '}}'
    FROM json_each(p_object) WITH ORDINALITY AS e(key, value, position)
$$;

-- horsies_stored_key_candidate(p_text): whether p_text holds a text that the key rewrite reads: an old engine key or
-- error key in quotes, or the code object of a code with a data form. A text with none needs no parse.
CREATE FUNCTION horsies_stored_key_candidate(p_text text) RETURNS boolean
    LANGUAGE sql IMMUTABLE STRICT
AS $$
    SELECT EXISTS (
        SELECT 1
        FROM (SELECT k.old_key FROM horsies_stored_engine_keys() AS k
              UNION ALL
              SELECT k.old_key FROM horsies_stored_error_keys() AS k) AS k
        WHERE strpos(p_text, to_json(k.old_key)::text) > 0
    ) OR EXISTS (
        SELECT 1
        FROM (SELECT DISTINCT f.code FROM horsies_stored_error_data_forms() AS f) AS f
        WHERE strpos(p_text, '{{"__builtin_task_code__":' || to_json(f.code)::text || '}}') > 0
    )
$$;

-- horsies_stored_data_renamed(p_code, p_data): the data object p_data of an error with the built-in code p_code (NULL
-- for a custom code) with the keys of horsies_stored_key_renames() and the values of
-- horsies_stored_key_value_renames() in their new text, when p_code and the members of p_data, in order, are a form
-- of horsies_stored_error_data_forms(). Any other data keeps its text. form_broken: the data must change and is not
-- in the compact form (then it keeps its text).
CREATE FUNCTION horsies_stored_data_renamed(p_code text, p_data json, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    v_kept text;
    v_rebuilt text;
BEGIN
    renamed := p_data::text;
    form_broken := FALSE;
    IF p_code IS NULL OR p_data IS NULL OR json_typeof(p_data) <> 'object' THEN
        RETURN;
    END IF;
    IF NOT EXISTS (
        SELECT 1
        FROM horsies_stored_error_data_forms() AS f
        WHERE f.code = p_code
          AND f.members = ARRAY(
              SELECT e.key FROM json_each(p_data) WITH ORDINALITY AS e(key, value, position) ORDER BY e.position
          )
    ) THEN
        RETURN;
    END IF;
    SELECT horsies_stored_object_text(p_data),
           '{{' || string_agg(
               to_json(coalesce(k.new_key, e.key))::text || ':' || coalesce(to_json(v.new_value)::text, e.value::text),
               ',' ORDER BY e.position
           ) || '}}'
    INTO v_kept, v_rebuilt
    FROM json_each(p_data) WITH ORDINALITY AS e(key, value, position)
    LEFT JOIN horsies_stored_key_renames() AS k ON k.old_key = e.key
    LEFT JOIN horsies_stored_key_value_renames() AS v
        ON v.data_key = e.key AND to_json(v.old_value)::text = e.value::text;
    IF v_rebuilt = v_kept THEN
        RETURN;
    END IF;
    IF v_kept <> p_data::text THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    renamed := v_rebuilt;
END;
$$;

-- horsies_stored_error_renamed(p_error): the error object p_error with each key of horsies_stored_error_keys() in
-- its new text and its data renamed by horsies_stored_data_renamed. Every other member keeps its text. form_broken:
-- the error or its data must change and is not in the compact form (then the error keeps its text).
CREATE FUNCTION horsies_stored_error_renamed(p_error json, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_code text;
    v_data record;
    v_kept text;
    v_rebuilt text;
BEGIN
    renamed := p_error::text;
    form_broken := FALSE;
    IF json_typeof(p_error) <> 'object' THEN
        RETURN;
    END IF;
    IF json_typeof(p_error -> 'error_code') = 'object' THEN
        v_code := p_error -> 'error_code' ->> '__builtin_task_code__';
    END IF;
    SELECT d.renamed, d.form_broken INTO v_data FROM horsies_stored_data_renamed(v_code, p_error -> 'data') AS d;
    SELECT horsies_stored_object_text(p_error),
           '{{' || string_agg(
               to_json(coalesce(k.new_key, e.key))::text || ':'
                   || CASE WHEN e.key = 'data' THEN coalesce(v_data.renamed, e.value::text) ELSE e.value::text END,
               ',' ORDER BY e.position
           ) || '}}'
    INTO v_kept, v_rebuilt
    FROM json_each(p_error) WITH ORDINALITY AS e(key, value, position)
    LEFT JOIN horsies_stored_error_keys() AS k ON k.old_key = e.key;
    IF v_data.form_broken THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    IF v_rebuilt = v_kept THEN
        RETURN;
    END IF;
    IF v_kept <> p_error::text THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    renamed := v_rebuilt;
END;
$$;

-- horsies_stored_envelope_renamed(p_envelope): the task result envelope p_envelope with its err renamed by
-- horsies_stored_error_renamed. Every other member keeps its text. form_broken: as horsies_stored_error_renamed, or
-- the envelope must change and is not in the compact form (then it keeps its text).
CREATE FUNCTION horsies_stored_envelope_renamed(p_envelope json, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_error record;
    v_kept text;
    v_rebuilt text;
BEGIN
    renamed := p_envelope::text;
    form_broken := FALSE;
    IF json_typeof(p_envelope -> 'err') IS DISTINCT FROM 'object' THEN
        RETURN;
    END IF;
    SELECT r.renamed, r.form_broken INTO v_error FROM horsies_stored_error_renamed(p_envelope -> 'err') AS r;
    form_broken := v_error.form_broken;
    IF v_error.renamed = (p_envelope -> 'err')::text THEN
        RETURN;
    END IF;
    SELECT horsies_stored_object_text(p_envelope),
           '{{' || string_agg(
               to_json(e.key)::text || ':' || CASE WHEN e.key = 'err' THEN v_error.renamed ELSE e.value::text END,
               ',' ORDER BY e.position
           ) || '}}'
    INTO v_kept, v_rebuilt
    FROM json_each(p_envelope) WITH ORDINALITY AS e(key, value, position);
    IF v_kept <> p_envelope::text THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    renamed := v_rebuilt;
END;
$$;

-- horsies_stored_engine_object_renamed(p_object): the value p_object of an engine key. An object takes each key of
-- horsies_stored_key_renames() at its top level in the new text; every value keeps its text. Another value keeps
-- its text. form_broken: the object must change and is not in the compact form (then it keeps its text).
CREATE FUNCTION horsies_stored_engine_object_renamed(p_object json, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_kept text;
    v_rebuilt text;
BEGIN
    renamed := p_object::text;
    form_broken := FALSE;
    IF json_typeof(p_object) <> 'object' THEN
        RETURN;
    END IF;
    SELECT horsies_stored_object_text(p_object),
           '{{' || coalesce(string_agg(
               to_json(coalesce(k.new_key, e.key))::text || ':' || e.value::text, ',' ORDER BY e.position
           ), '') || '}}'
    INTO v_kept, v_rebuilt
    FROM json_each(p_object) WITH ORDINALITY AS e(key, value, position)
    LEFT JOIN horsies_stored_key_renames() AS k ON k.old_key = e.key;
    IF v_rebuilt = v_kept THEN
        RETURN;
    END IF;
    IF v_kept <> p_object::text THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    renamed := v_rebuilt;
END;
$$;

-- horsies_stored_key_parts(p_value, p_depth): the parts of the JSON value p_value that the key rewrite reads, in text
-- order: each task result envelope (an object with the member __h_task_result__; ENVELOPE) and each member of an
-- object whose key is an old engine key (ENGINE_MEMBER, with the key). The walk reads into a value only when its text
-- holds "__h_, and it does not read into an envelope; it reads into an engine member. p_depth is the level of
-- p_value (1 for a document); a level above {MAX_DOCUMENT_DEPTH} raises 54000 (program_limit_exceeded): the strict
-- read rule of the writers bounds a stored value below it.
CREATE FUNCTION horsies_stored_key_parts(p_value json, p_depth integer)
    RETURNS TABLE(part_kind text, engine_key text, part_text text)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_member record;
BEGIN
    IF p_depth > {MAX_DOCUMENT_DEPTH} THEN
        RAISE EXCEPTION 'a stored JSON value is deeper than % levels at the key rewrite', {MAX_DOCUMENT_DEPTH}
            USING ERRCODE = 'program_limit_exceeded';
    END IF;
    CASE json_typeof(p_value)
        WHEN 'object' THEN
            IF (p_value -> '__h_task_result__') IS NOT NULL THEN
                RETURN QUERY SELECT 'ENVELOPE'::text, NULL::text, p_value::text;
                RETURN;
            END IF;
            FOR v_member IN SELECT e.key, e.value FROM json_each(p_value) AS e LOOP
                IF EXISTS (SELECT 1 FROM horsies_stored_engine_keys() AS k WHERE k.old_key = v_member.key) THEN
                    RETURN QUERY SELECT 'ENGINE_MEMBER'::text, v_member.key, v_member.value::text;
                END IF;
                IF strpos(v_member.value::text, '"__h_') > 0 THEN
                    RETURN QUERY SELECT * FROM horsies_stored_key_parts(v_member.value, p_depth + 1);
                END IF;
            END LOOP;
        WHEN 'array' THEN
            FOR v_member IN SELECT e.value FROM json_array_elements(p_value) AS e LOOP
                IF strpos(v_member.value::text, '"__h_') > 0 THEN
                    RETURN QUERY SELECT * FROM horsies_stored_key_parts(v_member.value, p_depth + 1);
                END IF;
            END LOOP;
        ELSE
            NULL;
    END CASE;
END;
$$;

-- horsies_stored_nul_free(p_text): p_text with each \\u0000 escape replaced by the escape of a private-use character
-- that p_text does not hold (marker), and the marker; marker is NULL when p_text holds no \\u0000. PostgreSQL does not
-- read \\u0000 into text, and the walk reads keys and values; the marker goes back to \\u0000 after the rewrite. The
-- marker has one backslash, at its start, so each marker in the result stands where a \\u0000 stood. form_broken: the
-- text holds \\u0000 and each of the {NUL_MARKER_COUNT} markers. NULL gives NULL.
CREATE FUNCTION horsies_stored_nul_free(p_text text, OUT nul_free text, OUT marker text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
BEGIN
    nul_free := p_text;
    form_broken := FALSE;
    IF strpos(p_text, '\\u0000') = 0 THEN
        RETURN;
    END IF;
    SELECT m.text INTO marker
    FROM generate_series(0, {NUL_MARKER_COUNT - 1}) AS g(n),
         LATERAL (SELECT '\\ue' || lpad(to_hex(g.n), 3, '0')) AS m(text)
    WHERE strpos(p_text, m.text) = 0
    ORDER BY g.n
    LIMIT 1;
    IF marker IS NULL THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    nul_free := replace(p_text, '\\u0000', marker);
END;
$$;

-- horsies_stored_parts_renamed(p_document): the document p_document, with no \\u0000 escape, with each engine member
-- renamed (its key, anchored at "{{" or ",", and the keys of its object) and each envelope renamed by
-- horsies_stored_envelope_renamed. The engine members go first: the rebuild of a member keeps the text of the
-- envelopes inside it. Every other byte stays. form_broken: a part must change and is not in the compact form.
-- Raises the error of the JSON read when p_document is not JSON, and 54000 above {MAX_DOCUMENT_DEPTH} levels.
CREATE FUNCTION horsies_stored_parts_renamed(p_document text, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_part record;
    v_new record;
    v_new_key text;
    v_before text;
BEGIN
    renamed := p_document;
    form_broken := FALSE;
    FOR v_part IN
        SELECT DISTINCT p.part_kind, p.engine_key, p.part_text,
               CASE p.part_kind WHEN 'ENGINE_MEMBER' THEN 1 WHEN 'ENVELOPE' THEN 2 END AS step
        FROM horsies_stored_key_parts(p_document::json, 1) AS p
        ORDER BY step, p.part_text
    LOOP
        v_before := renamed;
        CASE v_part.part_kind
            WHEN 'ENGINE_MEMBER' THEN
                SELECT r.renamed, r.form_broken INTO v_new
                FROM horsies_stored_engine_object_renamed(v_part.part_text::json) AS r;
                SELECT k.new_key INTO v_new_key FROM horsies_stored_engine_keys() AS k WHERE k.old_key = v_part.engine_key;
                renamed := replace(
                    renamed,
                    '{{' || to_json(v_part.engine_key)::text || ':' || v_part.part_text,
                    '{{' || to_json(v_new_key)::text || ':' || v_new.renamed
                );
                renamed := replace(
                    renamed,
                    ',' || to_json(v_part.engine_key)::text || ':' || v_part.part_text,
                    ',' || to_json(v_new_key)::text || ':' || v_new.renamed
                );
                -- The key always changes, so an unchanged text means that the member is not in the compact form: its
                -- key does not stand right after "{{" or "," or right before its value.
                form_broken := form_broken OR v_new.form_broken OR renamed = v_before;
            WHEN 'ENVELOPE' THEN
                SELECT r.renamed, r.form_broken INTO v_new
                FROM horsies_stored_envelope_renamed(v_part.part_text::json) AS r;
                renamed := replace(renamed, v_part.part_text, v_new.renamed);
                form_broken := form_broken OR v_new.form_broken
                    OR (v_new.renamed <> v_part.part_text AND renamed = v_before);
        END CASE;
    END LOOP;
END;
$$;

-- horsies_stored_document_keys_renamed(p_document): the stored document p_document (a task result or a task input)
-- renamed by horsies_stored_parts_renamed, read through horsies_stored_nul_free. form_broken: the text does not read
-- as JSON, is deeper than {MAX_DOCUMENT_DEPTH} levels, or a part must change and is not in the compact form; then the
-- text stays. NULL gives NULL.
CREATE FUNCTION horsies_stored_document_keys_renamed(p_document text, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_read record;
BEGIN
    renamed := p_document;
    form_broken := FALSE;
    IF NOT horsies_stored_key_candidate(p_document) THEN
        RETURN;
    END IF;
    SELECT f.nul_free, f.marker, f.form_broken INTO v_read FROM horsies_stored_nul_free(p_document) AS f;
    IF v_read.form_broken THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    BEGIN
        SELECT r.renamed, r.form_broken INTO renamed, form_broken
        FROM horsies_stored_parts_renamed(v_read.nul_free) AS r;
    EXCEPTION
        WHEN data_exception OR program_limit_exceeded THEN
            form_broken := TRUE;
    END;
    IF form_broken THEN
        renamed := p_document;
    ELSIF v_read.marker IS NOT NULL THEN
        renamed := replace(renamed, v_read.marker, '\\u0000');
    END IF;
END;
$$;

-- horsies_stored_error_keys_renamed(p_error): the stored error object p_error (a run error) renamed by
-- horsies_stored_error_renamed, read through horsies_stored_nul_free. form_broken: the text does not read as JSON,
-- or as there; then the text stays. NULL gives NULL.
CREATE FUNCTION horsies_stored_error_keys_renamed(p_error text, OUT renamed text, OUT form_broken boolean)
    LANGUAGE plpgsql IMMUTABLE STRICT
AS $$
DECLARE
    v_read record;
BEGIN
    renamed := p_error;
    form_broken := FALSE;
    IF NOT horsies_stored_key_candidate(p_error) THEN
        RETURN;
    END IF;
    SELECT f.nul_free, f.marker, f.form_broken INTO v_read FROM horsies_stored_nul_free(p_error) AS f;
    IF v_read.form_broken THEN
        form_broken := TRUE;
        RETURN;
    END IF;
    BEGIN
        SELECT r.renamed, r.form_broken INTO renamed, form_broken
        FROM horsies_stored_error_renamed(v_read.nul_free::json) AS r;
    EXCEPTION
        WHEN data_exception THEN
            form_broken := TRUE;
    END;
    IF form_broken THEN
        renamed := p_error;
    ELSIF v_read.marker IS NOT NULL THEN
        renamed := replace(renamed, v_read.marker, '\\u0000');
    END IF;
END;
$$;"""


def section_text(renames: edits.StoredKeyRenames) -> str:
    """The stored-key section: the map functions and the rewrite functions. Raises MapFailure on a broken map."""
    checked = checked_renames(renames)
    return f"""\
-- The stored keys and key values with a run word (tools/run-tables-migration/edits.py, KEY_RENAMES) take their new
-- text. The functions below hold the map and rewrite one stored text; the rewrite statements read them, and the
-- migration drops them at its end.
{map_functions(checked)}

{REWRITE_FUNCTIONS}"""


def drop_statements() -> str:
    """The DROP FUNCTION statements of every function of the section, in an order that no dependency blocks."""
    return "\n".join(f"DROP FUNCTION {signature};" for signature in DROPPED_FUNCTIONS)
