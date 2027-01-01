"""Load the API v10 model (model/*.toml) into plain values for the generator and the parity checker.

The loader expands input groups (`"@send_options"`), reason groups (`"@READ"`) and code profiles (`from`, `drop`,
`add_<Class>`). It checks the model against itself and returns every problem it finds as text; it never raises for
a wrong model. Run it alone to see the problems: `python3 -I tools/model.py`.
"""

from __future__ import annotations

import sys
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

MODEL_DIR = Path(__file__).resolve().parent.parent / "model"
CALL_FILES = (
    "calls-sends.toml",
    "calls-transactions.toml",
    "calls-reads.toml",
    "calls-commands.toml",
    "calls-operations.toml",
    "calls-bodies.toml",
    "calls-config.toml",
)
# The reason classes whose code is one of several catalog members; the profile of a call gives the exact set.
CODED_REASONS = ("TransientError", "DeployError", "InvalidCall", "BuiltInFailure", "Cancelled", "DeadlinePassed")
# A coded reason that is a cause inside another reason: the key names the cause, not a reason of the call.
CAUSE_KEYS = ("CallerTransactionFailed",)
RUN_END_REASONS = ("BuiltInFailure", "Cancelled", "DeadlinePassed")
PROFILE_KEYS = CODED_REASONS + CAUSE_KEYS
PSEUDO_OUTCOMES = ("@declared", "@held_answer", "@member_answers", "@signal_answers")
LANGUAGES = ("python", "typescript", "rust")
# The kinds of a language form (model/forms-<language>.toml).
FORM_KINDS = ("rename", "split", "input_method", "feature", "scope", "owner", "namespace")


def kind_of(name: str) -> str:
    """The kind of an outcome name in SCREAMING_SNAKE_CASE (`MaybeSent` -> `MAYBE_SENT`)."""
    out = ""
    for index, char in enumerate(name):
        if char.isupper() and index > 0:
            out += "_"
        out += char.upper()
    return out


@dataclass(frozen=True)
class OutcomeUse:
    """One outcome of a call: its name and, for a failure outcome, its reasons."""

    name: str
    reasons: tuple[str, ...]


def outcomes_of_form(uses: tuple[OutcomeUse, ...], outcomes: dict[str, dict[str, Any]], keyed: bool | None) -> tuple[OutcomeUse, ...]:
    """The outcomes of one form of a call: with its key input (`True`), without it (`False`), or of a call with one form
    (`None`). A call that lists a Maybe and its keyed form gives the keyed one with the key and the other without it."""
    if keyed is None:
        return uses
    names = {use.name for use in uses}
    keyed_of = {outcomes[name]["keyed_form_of"]: name for name in names if "keyed_form_of" in outcomes.get(name, {})}
    left_out = {unkeyed if keyed else name for unkeyed, name in keyed_of.items() if unkeyed in names}
    return tuple(use for use in uses if use.name not in left_out)


@dataclass(frozen=True)
class LostReplyRule:
    """The retry value of LostReply for a call: fixed, or by a key input."""

    fixed: str | None
    key_input: str | None
    with_key: str | None
    without_key: str | None


@dataclass(frozen=True)
class Call:
    id: str
    capability: tuple[str, ...]
    surfaces: tuple[str, ...]
    name: str
    family: str
    targets: tuple[str, ...]
    blocking: bool
    inputs: tuple[dict[str, Any], ...]
    outcomes: tuple[OutcomeUse, ...]
    codes: dict[str, tuple[str, ...]]
    lost_reply: LostReplyRule | None
    held_answer: str | None
    repeat_of: str | None
    languages: tuple[str, ...]
    source_file: str
    per_verb: bool = False
    plain_answer: str | None = None
    """The type that a call with no outcome returns (`CloseOutcome` of `app.close`): a program may leave it unread, so it
    is no outcome of the model. `None`: such a call returns nothing."""


@dataclass(frozen=True)
class FoundValue:
    """The end reasons inside the Found value of a read: the `NotCompleted` of a step read, by definition kind."""

    key: str
    calls: tuple[str, ...]
    definition: str
    reasons: tuple[str, ...]
    profiles: tuple[str, ...]
    codes: dict[str, tuple[str, ...]]


@dataclass
class Model:
    retry: tuple[str, ...]
    catalogs: dict[str, tuple[str, ...]]
    remedies: dict[str, str]
    catalog_changes: dict[str, list[dict[str, str]]]
    client_only: dict[str, dict[str, tuple[str, ...]]]
    families: dict[str, dict[str, Any]]
    profiles: dict[str, dict[str, tuple[str, ...]]]
    reasons: dict[str, dict[str, Any]]
    outcomes: dict[str, dict[str, Any]]
    surfaces: dict[str, dict[str, Any]]
    calls: list[Call]
    held_answers: dict[str, tuple[OutcomeUse, ...]]
    definitions: dict[str, dict[str, Any]]
    records: dict[str, dict[str, Any]]
    enums: dict[str, dict[str, Any]]
    unions: dict[str, dict[str, Any]] = field(default_factory=lambda: {})
    found_values: dict[str, FoundValue] = field(default_factory=lambda: {})
    held_calls: dict[str, str] = field(default_factory=lambda: {})
    forms: dict[str, dict[str, Any]] = field(default_factory=lambda: {})
    problems: list[str] = field(default_factory=lambda: [])

    def forms_of(self, language: str, call_id: str) -> list[dict[str, Any]]:
        """The recorded language forms of one call in one language (model/forms-<language>.toml)."""
        return [form for form in self.forms.get(language, {}).get("form", []) if form["call"] == call_id]

    def surface_types(self, language: str, surface: str) -> tuple[str, ...]:
        """The type names of a surface in TypeScript or Rust (model/forms-<language>.toml [surface])."""
        value = self.forms.get(language, {}).get("surface", {}).get(surface)
        return tuple(str(value).split()) if value else ()

    def outcome_kinds(self) -> tuple[str, ...]:
        """The kind of every outcome (`Sent` -> `SENT`), the names a declared error code may not take."""
        return tuple(kind_of(name) for name in self.outcomes)

    def outcome_languages(self, name: str) -> tuple[str, ...]:
        return tuple(self.outcomes[name].get("languages", LANGUAGES))


def _read(name: str) -> dict[str, Any]:
    with (MODEL_DIR / name).open("rb") as handle:
        return tomllib.load(handle)


def _expand_profile(name: str, raw: dict[str, dict[str, Any]], families: dict[str, dict[str, Any]],
                    seen: tuple[str, ...], problems: list[str]) -> dict[str, tuple[str, ...]]:
    """The code set of each class of one profile, as family names expanded to codes, in catalog order later."""
    if name in seen:
        problems.append(f"profile {name}: a `from` cycle through {seen}")
        return {}
    entry = raw.get(name)
    if entry is None:
        problems.append(f"profile {name}: not defined")
        return {}
    classes: dict[str, list[str]] = {}
    base = entry.get("from")
    if isinstance(base, str):
        for key, inherited in _expand_profile(base, raw, families, seen + (name,), problems).items():
            classes[key] = list(inherited)
    for key in entry.get("drop", []):
        _ = classes.pop(key, None)
    for key, value in entry.items():
        if key in ("from", "drop"):
            continue
        add = key.startswith("add_")
        class_name = key[4:] if add else key
        if class_name not in PROFILE_KEYS:
            problems.append(f"profile {name}: unknown class key {key}")
            continue
        codes: list[str] = list(classes.get(class_name, [])) if add else []
        for family_name in value:
            family = families.get(family_name)
            if family is None:
                problems.append(f"profile {name}: unknown family {family_name}")
                continue
            for code in family["codes"]:
                if code not in codes:
                    codes.append(code)
        classes[class_name] = codes
    return {key: tuple(codes) for key, codes in classes.items()}


def _outcome_uses(items: list[Any], reason_groups: dict[str, list[str]], where: str,
                  problems: list[str]) -> tuple[OutcomeUse, ...]:
    uses: list[OutcomeUse] = []
    for item in items:
        if isinstance(item, str):
            uses.append(OutcomeUse(item, ()))
            continue
        reasons: list[str] = []
        for reason in item.get("reasons", []):
            if reason.startswith("@"):
                group = reason_groups.get(reason[1:])
                if group is None:
                    problems.append(f"{where}: unknown reason group {reason}")
                    continue
                reasons.extend(group)
            else:
                reasons.append(reason)
        uses.append(OutcomeUse(item["name"], tuple(reasons)))
    return tuple(uses)


def _lost_reply(value: Any) -> LostReplyRule | None:
    if value is None:
        return None
    if isinstance(value, str):
        return LostReplyRule(value, None, None, None)
    return LostReplyRule(None, value["key_input"], value["with_key"], value["without_key"])


def _merged_codes(subject: str, profile_names: list[str], profiles: dict[str, dict[str, tuple[str, ...]]],
                  problems: list[str]) -> dict[str, tuple[str, ...]]:
    """The code set of each coded reason class of the listed profiles, merged in order."""
    codes: dict[str, tuple[str, ...]] = {}
    for profile_name in profile_names:
        profile = profiles.get(profile_name)
        if profile is None:
            problems.append(f"{subject}: unknown profile {profile_name}")
            continue
        for key, values in profile.items():
            merged = list(codes.get(key, ()))
            merged.extend(code for code in values if code not in merged)
            codes[key] = tuple(merged)
    return codes


def load() -> Model:
    problems: list[str] = []
    catalog = _read("catalog.toml")
    families: dict[str, dict[str, Any]] = catalog["family"]
    catalogs = {name: tuple(entry["members"]) for name, entry in catalog["catalog"].items()}
    for family_name, family in families.items():
        members = catalogs.get(family["catalog"])
        if members is None:
            problems.append(f"family {family_name}: unknown catalog {family['catalog']}")
            continue
        for code in family["codes"]:
            if code not in members:
                problems.append(f"family {family_name}: {code} is not in {family['catalog']}")
    profiles = {
        name: _expand_profile(name, catalog["profile"], families, (), problems) for name in catalog["profile"]
    }
    reasons = _read("reasons.toml")["reason"]
    outcomes = _read("outcomes.toml")["outcome"]
    surfaces = _read("surfaces.toml")["surface"]
    definitions_file = _read("definitions.toml")
    definitions = dict(definitions_file["definition"]) | {f"config.{k}": v for k, v in definitions_file["config"].items()}
    records_file = _read("records.toml")
    calls: list[Call] = []
    held_answers: dict[str, tuple[OutcomeUse, ...]] = {}
    held_calls: dict[str, str] = {}
    found_values: dict[str, FoundValue] = {}
    for file_name in CALL_FILES:
        data = _read(file_name)
        for key, entry in data.get("found_value", {}).items():
            found_values[key] = FoundValue(
                key=key,
                calls=tuple(entry["calls"]),
                definition=entry["definition"],
                reasons=tuple(entry["reasons"]),
                profiles=tuple(entry["codes"]),
                codes=_merged_codes(key, entry["codes"], profiles, problems),
            )
        for verb, entry in data.get("held_call", {}).items():
            held_calls[verb] = entry["type"]
        reason_groups: dict[str, list[str]] = data.get("reason_group", {})
        input_groups: dict[str, list[dict[str, Any]]] = {
            name: entry["inputs"] for name, entry in data.get("input_group", {}).items()
        }
        for name, entry in data.get("held_answer", {}).items():
            held_answers[name] = _outcome_uses(entry["outcomes"], reason_groups, f"held_answer {name}", problems)
        for raw in data.get("call", []):
            inputs: list[dict[str, Any]] = []
            for item in raw.get("inputs", []):
                if isinstance(item, str):
                    group = input_groups.get(item[1:])
                    if group is None:
                        problems.append(f"{raw['id']}: unknown input group {item}")
                        continue
                    inputs.extend(group)
                else:
                    inputs.append(item)
            codes = _merged_codes(raw["id"], raw.get("codes", []), profiles, problems)
            calls.append(Call(
                id=raw["id"],
                capability=tuple(raw.get("capability", [])),
                surfaces=tuple(raw["surfaces"]),
                name=raw["name"],
                family=raw["family"],
                targets=tuple(raw.get("targets", [])),
                blocking=bool(raw.get("blocking", False)),
                inputs=tuple(inputs),
                outcomes=_outcome_uses(raw.get("outcomes", []), reason_groups, raw["id"], problems),
                codes=codes,
                lost_reply=_lost_reply(raw.get("lost_reply")),
                held_answer=raw.get("held_answer"),
                repeat_of=raw.get("repeat_of"),
                languages=tuple(raw.get("languages", LANGUAGES)),
                source_file=file_name,
                per_verb=bool(raw.get("per_verb", False)),
                plain_answer=raw.get("plain_answer"),
            ))
    remedy_table = catalog.get("remedy", {}).get("CheckProblemCode", {})
    model = Model(
        retry=tuple(catalog["retry"]["members"]),
        catalogs=catalogs,
        remedies=dict(remedy_table),
        catalog_changes=catalog["catalog_changes"],
        client_only={
            catalog_name: {code: tuple(clients) for code, clients in entries.items()}
            for catalog_name, entries in catalog["catalog_client_only"].items()
        },
        families=families,
        profiles=profiles,
        reasons=reasons,
        outcomes=outcomes,
        surfaces=surfaces,
        calls=calls,
        held_answers=held_answers,
        definitions=definitions,
        records=records_file.get("record", {}),
        enums=records_file.get("enum", {}),
        unions=records_file.get("union", {}),
        found_values=found_values,
        held_calls=held_calls,
        forms={language: _read(f"forms-{language}.toml") for language in LANGUAGES},
        problems=problems,
    )
    _check(model)
    return model


def _check(model: Model) -> None:
    """Checks the model against itself: names exist, ids are unique, codes match reasons."""
    problems = model.problems
    seen_ids: set[str] = set()
    for call in model.calls:
        if call.id in seen_ids:
            problems.append(f"{call.id}: the id is repeated")
        seen_ids.add(call.id)
        for surface in call.surfaces:
            if surface not in model.surfaces:
                problems.append(f"{call.id}: unknown surface {surface}")
        listed_reasons: set[str] = set()
        for use in call.outcomes:
            if use.name not in model.outcomes and use.name not in PSEUDO_OUTCOMES:
                problems.append(f"{call.id}: unknown outcome {use.name}")
            for reason in use.reasons:
                if reason not in model.reasons:
                    problems.append(f"{call.id}: unknown reason {reason} in {use.name}")
                listed_reasons.add(reason)
        for reason in listed_reasons:
            if reason in CODED_REASONS and not call.codes.get(reason):
                problems.append(f"{call.id}: {reason} is a reason but its profile gives no code")
        for key, codes in call.codes.items():
            if key in CAUSE_KEYS:
                if key not in listed_reasons:
                    problems.append(f"{call.id}: the profile gives {key} causes, and {key} is not a reason")
            elif codes and key not in listed_reasons:
                problems.append(f"{call.id}: the profile gives {key} codes, and {key} is not a reason")
        if call.lost_reply is not None:
            values = [v for v in (call.lost_reply.fixed, call.lost_reply.with_key, call.lost_reply.without_key) if v]
            for value in values:
                if value not in model.reasons["LostReply"]["retry_values"]:
                    problems.append(f"{call.id}: LostReply retry {value} is not allowed")
        if "LostReply" in listed_reasons and call.lost_reply is None:
            problems.append(f"{call.id}: LostReply is a reason and the call names no lost_reply rule")
        if call.held_answer is not None and call.held_answer not in model.held_answers:
            problems.append(f"{call.id}: unknown held answer {call.held_answer}")
    call_ids_for_values = {call.id for call in model.calls}
    for key, value in model.found_values.items():
        for call_id in value.calls:
            if call_id not in call_ids_for_values:
                problems.append(f"found_value {key}: unknown call {call_id}")
        for reason in value.reasons:
            if reason not in model.reasons:
                problems.append(f"found_value {key}: unknown reason {reason}")
            if reason in CODED_REASONS and not value.codes.get(reason):
                problems.append(f"found_value {key}: {reason} is a reason but its profile gives no code")
        for coded in value.codes:
            if coded not in value.reasons:
                problems.append(f"found_value {key}: the profile gives {coded} codes, and {coded} is not a reason")
    for name, reason in model.reasons.items():
        retry = reason["retry"]
        if retry != "BY_CALL" and retry not in model.retry:
            problems.append(f"reason {name}: unknown retry {retry}")
        code = reason.get("code")
        if code is not None and code not in model.catalogs["ReasonCode"]:
            problems.append(f"reason {name}: code {code} is not in ReasonCode")
    reason_codes = {reason.get("code") for reason in model.reasons.values()}
    for code in model.catalogs["ReasonCode"]:
        if code not in reason_codes:
            problems.append(f"ReasonCode {code}: no reason has it")
    reserved = set(model.outcome_kinds())
    for name, reason in model.reasons.items():
        if reason.get("code") in reserved:
            problems.append(f"reason {name}: its code {reason['code']} equals an outcome kind")
    for catalog_name, entries in model.client_only.items():
        if catalog_name not in model.catalogs:
            problems.append(f"client-only catalog {catalog_name} is not a catalog")
            continue
        for code, languages in entries.items():
            if code not in model.catalogs[catalog_name]:
                problems.append(f"client-only code {code} is not a member of {catalog_name}")
            for language in languages:
                if language not in LANGUAGES:
                    problems.append(f"client-only code {code}: unknown language {language}")
    _check_shapes(model)


def _check_shapes(model: Model) -> None:
    """Checks the unions, the per-verb held calls and the language forms against the rest of the model."""
    problems = model.problems
    for name, union in model.unions.items():
        kinds = [variant["kind"] for variant in union["variants"]]
        if len(set(kinds)) != len(kinds):
            problems.append(f"union {name}: a kind is repeated")
        texts = ["text" in variant for variant in union["variants"]]
        if any(texts) and not all(texts):
            problems.append(f"union {name}: some variants have a text and some have none")
        if any(texts) and "text_form" not in union:
            problems.append(f"union {name}: a text form needs a text_form example")
        if "fields" in union and any(variant["name"] in model.records for variant in union["variants"]):
            problems.append(f"union {name}: `fields` is for a union whose variants are no records")
        for variant in union["variants"]:
            if variant["name"] not in model.records and not variant["name"].startswith("Held"):
                problems.append(f"union {name}: variant {variant['name']} is not a record")
    if set(model.held_calls) != set(model.held_answers):
        problems.append(f"held calls {sorted(model.held_calls)} differ from held answers {sorted(model.held_answers)}")
    union_types = {variant["name"] for variant in model.unions.get("HeldCall", {}).get("variants", [])}
    if union_types != set(model.held_calls.values()):
        problems.append("union HeldCall: its variants differ from the [held_call] types")
    call_ids = {call.id for call in model.calls}
    for language, document in model.forms.items():
        for form in document.get("form", []):
            if form["call"] not in call_ids:
                problems.append(f"forms-{language}: unknown call {form['call']}")
            if form["kind"] not in FORM_KINDS:
                problems.append(f"forms-{language}: {form['call']} has unknown kind {form['kind']}")
        for surface in document.get("surface", {}):
            if surface not in model.surfaces:
                problems.append(f"forms-{language}: unknown surface {surface}")
        for entry in document.get("field", []):
            if entry["field"] not in model.records.get(entry["record"], {}).get("fields", []):
                problems.append(f"forms-{language}: [[field]] {entry['record']}.{entry['field']} is not a model field")
        for entry in document.get("discriminant", []):
            record = model.records.get(entry["record"])
            if record is None:
                problems.append(f"forms-{language}: [[discriminant]] {entry['record']} is not a model record")
            elif entry["field"] in record["fields"]:
                problems.append(f"forms-{language}: [[discriminant]] {entry['record']}.{entry['field']} is a model field")
        problems.extend(_accessor_problems(model, language, document))
        problems.extend(_outcome_enum_problems(model, language, document))
        for entry in document.get("member", []):
            if not entry.get("owners") or not entry.get("names"):
                problems.append(f"forms-{language}: a [[member]] needs owners and names")
    for call in model.calls:
        if call.per_verb and not any(use.name == "@held_answer" for use in call.outcomes):
            problems.append(f"{call.id}: per_verb without @held_answer")


def _outcome_enum_problems(model: Model, language: str, document: dict[str, Any]) -> list[str]:
    """Checks the `[[outcome_enum]]` entries of a language form file (Rust: the flat outcome enum of each write that can
    end in a Maybe). Each names calls of the model; every call listed has an outcome of the fact `maybe`; and a language
    that has any entry lists every call of its own that has one (no write with a Maybe is left to a `Result`)."""
    entries = document.get("outcome_enum", [])
    if not entries:
        return []
    problems: list[str] = []
    by_id = {call.id: call for call in model.calls}
    listed: dict[str, str] = {}
    for entry in entries:
        for call_id in entry["calls"]:
            call = by_id.get(call_id)
            if call is None:
                problems.append(f"forms-{language}: [[outcome_enum]] {entry['enum']}: unknown call {call_id}")
                continue
            if not any(model.outcomes.get(use.name, {}).get("fact") == "maybe" for use in call.outcomes):
                problems.append(f"forms-{language}: [[outcome_enum]] {entry['enum']}: {call_id} has no Maybe outcome")
            if call_id in listed:
                problems.append(f"forms-{language}: {call_id} is in {listed[call_id]} and {entry['enum']}")
            listed[call_id] = entry["enum"]
    for call in model.calls:
        if language in call.languages and call.id not in listed and any(
                model.outcomes.get(use.name, {}).get("fact") == "maybe" for use in call.outcomes):
            problems.append(f"forms-{language}: {call.id} has a Maybe outcome and no [[outcome_enum]] entry")
    return problems


def shared_fields(model: Model, union_name: str) -> set[str]:
    """The fields that every variant of a union has: the `fields` of a union whose variants are no records, else the
    fields that every variant record has."""
    if "fields" in model.unions[union_name]:
        return set(model.unions[union_name]["fields"])
    sets: list[set[str]] = [set(model.records[variant["name"]]["fields"]) for variant in model.unions[union_name]["variants"]
            if variant["name"] in model.records]
    return set(sets[0]).intersection(*sets[1:]) if sets else set()


def _accessor_problems(model: Model, language: str, document: dict[str, Any]) -> list[str]:
    """Checks the `[[accessor]]` entries of a language form file: each names a union, and `fields` with `left_out`
    are exactly the fields that every variant of the union carries. `derived` names a method that is no shared field
    (a fact that some variant states by another field) with the rule that makes it. A language that has any `[[accessor]]` entry has
    one for every union with a shared field."""
    problems: list[str] = []
    entries = document.get("accessor", [])
    named = {entry["union"] for entry in entries}
    for entry in entries:
        union = entry["union"]
        if union not in model.unions:
            problems.append(f"forms-{language}: [[accessor]] {union} is not a model union")
            continue
        want = shared_fields(model, union)
        derived = set(entry.get("derived", {}))
        if derived & want:
            problems.append(f"forms-{language}: [[accessor]] {union}: derived {sorted(derived & want)} is a shared field")
        have = set(entry["fields"]) | set(entry.get("left_out", {}))
        if set(entry["fields"]) & set(entry.get("left_out", {})):
            problems.append(f"forms-{language}: [[accessor]] {union}: a field is both an accessor and left out")
        if have != want:
            problems.append(f"forms-{language}: [[accessor]] {union}: fields {sorted(have)} differ from the shared "
                            f"fields {sorted(want)}")
    if entries:
        for union in model.unions:
            has_facts = "fields" in model.unions[union] \
                or model.records.keys() >= {v["name"] for v in model.unions[union]["variants"]}
            if union not in named and has_facts and shared_fields(model, union):
                problems.append(f"forms-{language}: union {union} has shared fields and no [[accessor]] entry")
    return problems


def main() -> int:
    model = load()
    for problem in model.problems:
        print(f"model problem: {problem}")
    print(f"calls {len(model.calls)}, outcomes {len(model.outcomes)}, reasons {len(model.reasons)}, "
          f"profiles {len(model.profiles)}, problems {len(model.problems)}")
    return 1 if model.problems else 0


if __name__ == "__main__":
    sys.exit(main())
