"""Compare the facts of a TypeScript or Rust projection with the API v10 model, and report every difference.

A language adapter reads its projection and gives one facts object (a dict of plain values, all names in MODEL names:
outcomes and reasons in PascalCase, codes in SCREAMING_SNAKE_CASE, record fields in snake_case, union variants by
their model `kind`):

- `forms`: one entry per member form that projects a model call:
  `{"call": <model call id>, "owner": <language type, "<module>" for a module function; "blocking::<T>" for a Rust
  blocking twin>, "member": <language member>, "form": <"" or the verb of a per-verb form>, "key": <true / false for
  the keyed / unkeyed form of a call whose LostReply follows a key input, else null>, "result": <Rust only: true
  when the member gives a `Result`>, "outcomes": {<outcome>:
  {"reasons": {<reason>: <code list for a coded reason, "untyped" when its type does not fix the codes, else null>},
  "lost_retry": [<retry values of its LostReply>]}}}`. A call that gives nothing has `"outcomes": {}`.
- `members`: `{<surface type>: [<every public member>]}`.
- `catalogs`, `enums`: `{<name>: [<members>]}`. `reason_types`: `{<reason>: {"retry": <value or "BY_CALL">, "code":
  <code or null>}}`. `outcome_types`: `[<outcome>]`. `records`: `{<record>: [<fields>]}`. `unions`: `{<union>:
  [<kinds>]}`. `held_answers`: `{<verb>: {"type": <held type>, "fields": [<fields>],
  "outcomes": <as a form's outcomes>}}`. `repeat`:
  `[{"maybe": <Maybe outcome>, "retry": <LostReply retry>, "repeatable": <bool>}]`.
- `found_values`: `{<model found_value key>: {<reason>: <code list for a coded reason, "untyped" when its type does not
  fix the codes, else null>}}`: the end reasons inside the Found value of `app.step`, per definition kind.
- `text_forms`: `{<variant record of a union with a text form>: <true when the language has its one text form there>}`.

The comparison reads the language forms of the model (`model/forms-<language>.toml`): a `feature` form has no member;
`rename`, `scope` and `namespace` give the member name; `split` gives two members whose reasons together equal the
model's; `input_method` adds members that carry one optional input; `owner` gives the types that carry the member.
`[[member]]` records a public member that is not a call (a value the language needs to name a definition);
`[[field]]` records a record field that the language carries as the variant of a union.
"""

from __future__ import annotations

from typing import Any, Protocol, cast

import model as model_module

CODED = ("TransientError", "DeployError", "InvalidCall", "BuiltInFailure", "Cancelled", "DeadlinePassed",
         "CallerTransactionFailed")
CATALOG_NAMES = ("TransientCode", "DeployCode", "CallerTransactionCode", "InvalidCallCode", "BuiltInCode",
                 "WorkflowFailureCause", "CancelCause", "DeadlineCause", "QuarantineReason", "CheckProblemCode",
                 "ReasonCode")
FLAT_REASON_CODE_PARTS = ("ReasonCode", "TransientCode", "DeployCode", "CallerTransactionCode", "InvalidCallCode",
                          "BuiltInCode", "WorkflowFailureCause", "CancelCause", "DeadlineCause")
NO_OUTCOME_FAMILIES = ("progress", "lifecycle")
PLAIN = "<plain>"
"""The outcome name that the Rust facts give an answer whose type is no outcome of the model (`plain_answer` of a call)."""
EXISTENCE_FAMILIES = ("value", "builder")
LOST_REPLY = "LostReply"


class Reporter(Protocol):
    def add(self, kind: str, subject: str, text: str) -> None: ...
    def count(self, kind: str) -> None: ...


def member_name(language: str, name: str) -> str:
    """The member name of a model call name in a language: camelCase in TypeScript, the model name in Rust."""
    match language:
        case "typescript":
            head, *rest = name.split("_")
            return head + "".join(part[:1].upper() + part[1:] for part in rest)
        case "rust":
            return name
        case _:
            raise ValueError(f"no member-name rule for {language}")


def blocking_surfaces(model: model_module.Model) -> set[str]:
    """The surfaces that have a blocking twin (their Python names list one)."""
    return {name for name, entry in model.surfaces.items() if "blocking" in entry.get("python", {})}


def _owners(model: model_module.Model, language: str, call: model_module.Call) -> list[str]:
    for form in model.forms_of(language, call.id):
        if form["kind"] == "owner":
            return list(form["owners"])
    owners: list[str] = []
    twins = blocking_surfaces(model)
    for surface in call.surfaces:
        if surface == "lost_call":
            continue
        for owner in model.surface_types(language, surface):
            owners.append(owner)
            if language == "rust" and call.blocking and surface in twins:
                owners.append(f"blocking::{owner}")
    return owners


def _members(model: model_module.Model, language: str, call: model_module.Call) -> tuple[list[str], list[str]]:
    """(the members that project the call, the extra members that carry one optional input)."""
    main = [member_name(language, call.name)]
    extra: list[str] = []
    for form in model.forms_of(language, call.id):
        match form["kind"]:
            case "rename" | "scope" | "namespace":
                main = [form["names"][0]]
                extra.extend(form["names"][1:])
            case "split":
                main = list(form["names"])
            case "input_method":
                extra.extend(form["names"])
            case "feature" | "owner":
                pass
            case other:
                raise ValueError(f"unknown form kind {other}")
    return main, extra


def _expected(call: model_module.Call, held: tuple[model_module.OutcomeUse, ...] = ()) -> dict[str, set[str]]:
    expected: dict[str, set[str]] = {}
    for use in call.outcomes:
        if use.name == "@held_answer":
            for held_use in held:
                expected.setdefault(held_use.name, set()).update(held_use.reasons)
            continue
        expected.setdefault(use.name, set()).update(use.reasons)
    return expected


def _expected_of_form(model: model_module.Model, call: model_module.Call, key: bool | None) -> dict[str, set[str]]:
    """The outcomes of one form of a call: the Maybe of a call with its key input is the keyed one."""
    of_the_form = {use.name for use in model_module.outcomes_of_form(call.outcomes, model.outcomes, key)}
    of_the_other_form = {use.name for use in call.outcomes} - of_the_form
    return {name: reasons for name, reasons in _expected(call).items() if name not in of_the_other_form}


def _merge(forms: list[dict[str, Any]]) -> dict[str, Any]:
    """One outcome table from several forms (the two members of a split form)."""
    merged: dict[str, Any] = {}
    for form in forms:
        for name, outcome in form["outcomes"].items():
            target = merged.setdefault(name, {"reasons": {}, "lost_retry": []})
            target["reasons"].update(outcome.get("reasons", {}))
            target["lost_retry"] = sorted(set(target["lost_retry"]) | set(outcome.get("lost_retry", [])))
    return merged


def _want_retry(call: model_module.Call, key: Any) -> set[str] | None:
    rule = call.lost_reply
    if rule is None:
        return None
    if rule.fixed is not None:
        return {rule.fixed}
    match key:
        case True:
            return {str(rule.with_key)}
        case False:
            return {str(rule.without_key)}
        case _:
            return None


def absent_codes(model: model_module.Model, language: str) -> frozenset[str]:
    """The client-only codes that a language cannot give (model catalog_client_only): they are in no code set of it.
    A code absent from any catalog of the reason profiles is absent from a reason code set."""
    absent: set[str] = set()
    for catalog_name, entries in model.client_only.items():
        if catalog_name == "CheckProblemCode":
            continue
        absent.update(code for code, languages in entries.items() if language not in languages)
    return frozenset(absent)


def compare_outcomes(call: model_module.Call, expected: dict[str, set[str]], outcomes: dict[str, Any], key: Any,
                     subject: str, report: Reporter, absent: frozenset[str] = frozenset()) -> None:
    """The outcome names, the reasons of each, the codes of each coded reason and the LostReply retry of one form."""
    for name in sorted(set(expected) - set(outcomes)):
        report.add("outcome", subject, f"missing outcome {name}")
    for name in sorted(set(outcomes) - set(expected)):
        report.add("outcome", subject, f"extra outcome {name}")
    for name in sorted(set(expected) & set(outcomes)):
        reasons: dict[str, Any] = outcomes[name].get("reasons", {})
        for reason in sorted(expected[name] - set(reasons)):
            report.add("reason", subject, f"{name} lacks reason {reason}")
        for reason in sorted(set(reasons) - expected[name]):
            report.add("reason", subject, f"{name} has extra reason {reason}")
        for reason in sorted(set(reasons) & set(CODED)):
            want = call.codes.get(reason)
            have = reasons[reason]
            if want is None:
                if isinstance(have, list) and have:
                    report.add("code", subject, f"{name}.{reason} has codes and the model gives the call none")
                continue
            if not isinstance(have, list):
                report.add("code", subject, f"{name}.{reason}: its type does not fix the codes ({have})")
                continue
            have_codes = {str(code) for code in cast(list[object], have)}
            want = [code for code in want if code not in absent]
            for code in sorted(set(want) - have_codes):
                report.add("code", subject, f"{name}.{reason} lacks code {code}")
            for code in sorted(have_codes - set(want)):
                report.add("code", subject, f"{name}.{reason} has extra code {code}")
            report.count("code set")
        if LOST_REPLY in expected[name] and LOST_REPLY in reasons:
            want_retry = _want_retry(call, key)
            have_retry = set(outcomes[name].get("lost_retry", []))
            if want_retry is None:
                report.add("retry", subject, f"{name}: the form does not say keyed or unkeyed (LostReply follows "
                                             f"{call.lost_reply.key_input if call.lost_reply else '?'})")
            elif have_retry != want_retry:
                report.add("retry", subject, f"{name}: LostReply retry {sorted(have_retry)}, model {sorted(want_retry)}")
            report.count("lost reply retry")
        report.count("outcome")


def compare_shape(model: model_module.Model, call: model_module.Call, form: dict[str, Any], subject: str,
                  report: Reporter) -> None:
    """A call whose model outcomes include a Maybe gives one flat outcome enum, never a `Result`: a `Result` would put
    the Maybe on `Err` (where `?` passes it on) or on `Ok` (where `is_ok()` calls it a success). A form that does not
    say (`result` absent: TypeScript) is not checked."""
    if "result" not in form:
        return
    maybes = sorted(use.name for use in call.outcomes if model.outcomes.get(use.name, {}).get("fact") == "maybe")
    if maybes and form["result"] is True:
        report.add("shape", subject, f"gives a Result; a call with {', '.join(maybes)} gives a flat outcome enum")
    report.count("shape")


def check_call(model: model_module.Model, language: str, call: model_module.Call, forms: list[dict[str, Any]],
               report: Reporter) -> None:
    kinds = {form["kind"] for form in model.forms_of(language, call.id)}
    if "feature" in kinds:
        report.count("call with a language feature form")
        return
    owners = _owners(model, language, call)
    if not owners:
        report.add("call", call.id, f"no {language} type for surfaces {list(call.surfaces)}")
        return
    main, extra = _members(model, language, call)
    for owner in owners:
        subject = f"{call.id} @ {owner}"
        mine = [f for f in forms if f["call"] == call.id and f["owner"] == owner]
        found = {f["member"] for f in mine}
        missing = [name for name in main if name not in found]
        if missing:
            report.add("call", subject, f"no member {' / '.join(missing)}")
            continue
        with_inputs = [f for f in mine if f["member"] in main + extra]
        mine = [f for f in mine if f["member"] in main]
        report.count("call form")
        if call.family in EXISTENCE_FAMILIES:
            continue
        if call.family in NO_OUTCOME_FAMILIES:
            for form in mine:
                # The TypeScript facts hold no plain answer: the type tests of the client compare it.
                wanted = {PLAIN} if call.plain_answer is not None and language == "rust" else set[str]()
                if set(form["outcomes"]) != wanted:
                    report.add("outcome", subject, f"gives {sorted(form['outcomes'])}; the model gives {call.plain_answer or 'nothing'}")
            continue
        if call.family == "durable_wait":
            # The answers of a durable wait over all its inputs: a member that carries an optional input (Rust
            # `wait_all_until`) brings the answer of that input (TimeReached).
            named = {use.name for use in call.outcomes if not use.name.startswith("@")}
            spelled = {name: entry.get("answers", {}) for entry in model.forms_of(language, call.id)
                       for name in entry.get("names", [])}
            have = {spelled.get(form["member"], {}).get(name, name) for form in with_inputs
                    for name in form["outcomes"]}
            have = {name for name in have if not name.startswith("@")}
            for name in sorted(named - have):
                report.add("outcome", subject, f"missing answer {name}")
            for name in sorted(have - named):
                report.add("outcome", subject, f"extra answer {name}")
            continue
        if call.per_verb:
            for verb, held in sorted(model.held_answers.items()):
                verb_forms = [f for f in mine if f.get("form") == verb]
                if not verb_forms:
                    report.add("call", subject, f"no form for the held verb {verb}")
                    continue
                for form in verb_forms:
                    compare_outcomes(call, _expected(call, held), form["outcomes"], form.get("key"),
                                     f"{subject} [{verb}]", report, absent_codes(model, language))
            continue
        expected = _expected(call)
        if "split" in kinds:
            compare_outcomes(call, expected, _merge(mine), None, f"{subject} (split)", report,
                             absent_codes(model, language))
            continue
        for form in mine:
            label = f"{subject} [{form['member']}{' keyed' if form.get('key') is True else ''}]"
            compare_shape(model, call, form, label, report)
            compare_outcomes(call, _expected_of_form(model, call, form.get("key")), form["outcomes"], form.get("key"), label, report,
                             absent_codes(model, language))


def check_members(model: model_module.Model, language: str, facts: dict[str, Any], report: Reporter) -> None:
    """Every public member of a surface type is a model call or a recorded form."""
    named: dict[str, set[str]] = {}
    inherits = {name: entry.get("inherits") for name, entry in model.surfaces.items()}
    for call in model.calls:
        if language not in call.languages:
            continue
        main, extra = _members(model, language, call)
        for owner in _owners(model, language, call):
            named.setdefault(owner, set()).update(main + extra)
    document = model.forms.get(language, {})
    for form in document.get("form", []):
        if form["kind"] != "owner":
            for owner in form.get("owners", []):
                named.setdefault(owner, set()).update(form.get("names", []))
    for entry in document.get("member", []):
        for owner in entry["owners"]:
            named.setdefault(owner, set()).update(entry["names"])
    for union_name, union in model.unions.items():
        named.setdefault(union.get(language, union_name), set()).update(member_name(language, name) for name in union.get("fields", []))
    for surface, parent in inherits.items():
        if parent is None:
            continue
        for owner in model.surface_types(language, surface):
            for parent_owner in model.surface_types(language, parent):
                named.setdefault(owner, set()).update(named.get(parent_owner, set()))
                twin = f"blocking::{owner}"
                if twin in facts["members"]:
                    named.setdefault(twin, set()).update(named.get(f"blocking::{parent_owner}", set()))
    for owner, members in sorted(facts["members"].items()):
        if owner == "<module>":
            # The functions of the package are checked against its calls only; definition and value
            # constructors (defineTask, Queue, ok, ...) are not calls (model definitions.toml, capability-forms.toml).
            continue
        for member in sorted(set(members) - named.get(owner, set())):
            report.add("surface", owner, f"member {member} is not in the model and not a recorded form")
        report.count("surface type")


def language_check_codes(model: model_module.Model, language: str) -> set[str]:
    """The CheckProblemCode members of one language: a client-only code is in the catalog of its clients only
    (model catalog_client_only, keyed per catalog): a catalog lists only the codes that its language can give."""
    entries = model.client_only.get("CheckProblemCode", {})
    return {code for code in model.catalogs["CheckProblemCode"]
            if language in entries.get(code, model_module.LANGUAGES)}


def check_types(model: model_module.Model, language: str, facts: dict[str, Any], report: Reporter) -> None:
    flat = "flat" in str(model.forms.get(language, {}).get("types", {}).get("ReasonCode", ""))
    for name in CATALOG_NAMES + ("RetryCondition",):
        have = facts["catalogs"].get(name)
        if name == "RetryCondition":
            want = set(model.retry)
        elif name == "ReasonCode" and flat:
            absent = absent_codes(model, language)
            want = {code for part in FLAT_REASON_CODE_PARTS for code in model.catalogs[part] if code not in absent}
        elif name == "CheckProblemCode":
            want = language_check_codes(model, language)
        else:
            entries = model.client_only.get(name, {})
            want = {code for code in model.catalogs[name]
                    if language in entries.get(code, model_module.LANGUAGES)}
        _compare_set(report, "catalog", name, want, have)
    enums = dict((name, set(entry["members"])) for name, entry in model.enums.items())
    enums["OutcomeKind"] = set(model.outcome_kinds())
    for name, want in sorted(enums.items()):
        _compare_set(report, "enum", name, want, facts["enums"].get(name))
    for name, reason in sorted(model.reasons.items()):
        have = facts["reason_types"].get(name)
        if have is None:
            report.add("reason", name, "no type")
            continue
        if have.get("retry") != reason["retry"]:
            report.add("retry", name, f"retry {have.get('retry')}, model {reason['retry']}")
        if reason.get("code") is not None and have.get("code") != reason["code"]:
            report.add("reason", name, f"code {have.get('code')}, model {reason['code']}")
        report.count("reason type")
    for name in sorted(set(facts["reason_types"]) - set(model.reasons)):
        report.add("reason", name, "a reason type that the model lacks")
    want_outcomes = {name for name in model.outcomes if language in model.outcome_languages(name)}
    _compare_set(report, "outcome type", "outcomes", want_outcomes, facts["outcome_types"])
    as_variant = {(entry["record"], entry["field"]) for entry in model.forms.get(language, {}).get("field", [])}
    for name, record in sorted(model.records.items()):
        want_fields = {field for field in record["fields"] if (name, field) not in as_variant}
        _compare_set(report, "record", name, want_fields, facts["records"].get(name))
    for name, union in sorted(model.unions.items()):
        _compare_set(report, "union", name, {v["kind"] for v in union["variants"]}, facts["unions"].get(name))
    want_discriminants = {
        (entry["record"], entry["field"]): entry["value"] for entry in model.forms.get(language, {}).get("discriminant", [])
    }
    have_discriminants = {
        (record, field): value for record, fields in facts.get("discriminants", {}).items() for field, value in fields.items()
    }
    for key in sorted(set(want_discriminants) | set(have_discriminants)):
        if want_discriminants.get(key) != have_discriminants.get(key):
            report.add("discriminant", f"{key[0]}.{key[1]}",
                       f"value {have_discriminants.get(key)}, recorded {want_discriminants.get(key)}")
        report.count("discriminant")
    for entry in model.forms.get(language, {}).get("accessor", []):
        have = facts.get("accessors", {}).get(entry["union"])
        _compare_set(report, "accessor", entry["union"], set(entry["fields"]) | set(entry.get("derived", {})), have)


def check_found_values(model: model_module.Model, facts: dict[str, Any], report: Reporter) -> None:
    """The end reasons inside the Found value of app.step: the reasons and the exact codes of each coded reason."""
    for key, value in sorted(model.found_values.items()):
        have: dict[str, Any] | None = facts["found_values"].get(key)
        subject = f"app.step({value.definition})"
        if have is None:
            report.add("found value", subject, "no fact")
            continue
        for reason in sorted(set(value.reasons) - set(have)):
            report.add("found value", subject, f"lacks the reason {reason}")
        for reason in sorted(set(have) - set(value.reasons)):
            report.add("found value", subject, f"has the reason {reason} that the model lacks")
        for reason in sorted(set(value.reasons) & set(have)):
            want = value.codes.get(reason)
            codes = have[reason]
            if want is None:
                continue
            if not isinstance(codes, list):
                report.add("found value", subject, f"{reason}: its type does not fix the codes ({codes})")
                continue
            have_codes = {str(code) for code in cast(list[object], codes)}
            for code in sorted(set(want) - have_codes):
                report.add("found value", subject, f"{reason} lacks the code {code}")
            for code in sorted(have_codes - set(want)):
                report.add("found value", subject, f"{reason} has the code {code} that the model lacks")
        report.count("found value")


def check_text_forms(model: model_module.Model, facts: dict[str, Any], report: Reporter) -> None:
    """Every variant of a union with a text form has the language's one text form."""
    for union_name, union in sorted(model.unions.items()):
        for variant in union["variants"]:
            if "text" not in variant:
                continue
            if not facts["text_forms"].get(variant["name"]):
                report.add("text form", f"{union_name}.{variant['name']}", "has no text form")
            report.count("text form")


def check_held(model: model_module.Model, facts: dict[str, Any], report: Reporter) -> None:
    for verb, uses in sorted(model.held_answers.items()):
        have = facts["held_answers"].get(verb)
        if have is None:
            report.add("held answer", verb, "no held call type")
            continue
        if have["type"] != model.held_calls[verb]:
            report.add("held answer", verb, f"type {have['type']}, model {model.held_calls[verb]}")
        _compare_set(report, "held call", have["type"], model_module.shared_fields(model, "HeldCall"), have["fields"])
        expected = {use.name: set(use.reasons) for use in uses}
        for name in sorted(set(expected) ^ set(have["outcomes"])):
            report.add("held answer", verb, f"outcome {name}: {'missing' if name in expected else 'extra'}")
        for name in sorted(set(expected) & set(have["outcomes"])):
            reasons = set(have["outcomes"][name].get("reasons", {}))
            if reasons != expected[name]:
                report.add("held answer", verb, f"{name} reasons {sorted(reasons)}, model {sorted(expected[name])}")
        report.count("held answer")


def expected_repeat(model: model_module.Model) -> dict[tuple[str, str], bool]:
    """(Maybe outcome, LostReply retry) -> whether app.repeat takes it."""
    repeatable = {
        (call.repeat_of, call.lost_reply.fixed)
        for call in model.calls if call.repeat_of is not None and call.lost_reply is not None
    }
    pairs: dict[tuple[str, str], bool] = {}
    for call in model.calls:
        if call.lost_reply is None:
            continue
        rule = call.lost_reply
        forms = [(None, rule.fixed)] if rule.fixed is not None else [(True, rule.with_key), (False, rule.without_key)]
        for keyed, retry in forms:
            for use in model_module.outcomes_of_form(call.outcomes, model.outcomes, keyed):
                if LOST_REPLY in use.reasons and retry is not None:
                    pairs[(use.name, retry)] = (use.name, retry) in repeatable
    return pairs


def check_repeat(model: model_module.Model, facts: dict[str, Any], report: Reporter) -> None:
    have = {(entry["maybe"], entry["retry"]): bool(entry["repeatable"]) for entry in facts["repeat"]}
    for pair, want in sorted(expected_repeat(model).items()):
        if pair not in have:
            report.add("repeat", f"{pair[0]} {pair[1]}", "no fact")
        elif have[pair] != want:
            report.add("repeat", f"{pair[0]} {pair[1]}", f"repeatable {have[pair]}, model {want}")
        report.count("repeat per Maybe kind")
    for pair in sorted(set(have) - set(expected_repeat(model))):
        report.add("repeat", f"{pair[0]} {pair[1]}", "a fact that the model lacks")


def _compare_set(report: Reporter, kind: str, name: str, want: set[str], have: Any) -> None:
    if have is None:
        report.add(kind, name, "missing")
        return
    have_set = set(have)
    for item in sorted(want - have_set):
        report.add(kind, name, f"lacks {item}")
    for item in sorted(have_set - want):
        report.add(kind, name, f"has extra {item}")
    report.count(kind)


def compare(model: model_module.Model, language: str, facts: dict[str, Any], report: Reporter) -> None:
    """Every comparison of one language's facts with the model."""
    forms: list[dict[str, Any]] = facts["forms"]
    for call in model.calls:
        if language not in call.languages:
            report.count("skipped (another language)")
            continue
        check_call(model, language, call, forms, report)
    known = {call.id for call in model.calls}
    for form in forms:
        if form["call"] not in known:
            report.add("call", form["call"], f"a form of {form['owner']}.{form['member']} names no model call")
    check_members(model, language, facts, report)
    check_types(model, language, facts, report)
    check_held(model, facts, report)
    check_found_values(model, facts, report)
    check_text_forms(model, facts, report)
    check_repeat(model, facts, report)
