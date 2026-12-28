"""The facts of the Rust projection of API v10, for the parity checker (tools/check_parity.py --language rust).

`facts(model, crate_dir)` reads the crate at `crate_dir` (the folder with Cargo.toml and src/lib.rs) through its module
tree (rust_source.py: from src/lib.rs, `mod` declarations and `pub use` re-exports; no file is chosen by its name) and
gives the facts object that tools/parity_facts.py compares with the model. All names are model names.

How a Rust signature gives the outcomes of a call form:
- `Result<A, E>`: the outcomes of `A` are answers, the outcomes of `E` are failures; `WaitMember<X>` gives those of `X`.
- A flat outcome enum (`SendOutcome`, `CommandOutcome<N>`, `FeedReadOutcome`: a write that can end in a Maybe gives no
  `Result`): each variant that is named as a variant of `OutcomeKind` is one outcome, with the reasons of its payload.
- A struct or an enum variant named as a variant of the crate's `OutcomeKind` is that outcome. An enum variant with
  another name gives the outcomes of its payload (`HeldAnswer::Resolved(O)`: the outcomes of `O`); its payload of a
  bare type parameter is the declared errors (`@declared`); an enum with no variant (`NoError`) gives none.
- The reasons of a failure: the reason set enum in its payload (each variant a reason), or a reason struct, or the
  `reason` field of an outcome struct (`MaybeSent { reason: M }`). A coded reason gives the variants of its code type
  (`TransientError<SendTransient>`); `LostReply<RepairByRepeat>` gives ONLY_AS_REPEAT, `<RepairByReadingTheState>` SAME_CALL_READS_THE_STATE,
  `<RepairBySameCall>` SAME_CALL_AGAIN.
- A plain value on `Ok` (no outcome name) is the one answer of the call that no Rust name covers (`Found`,
  `Completed`, `Ok`); a reason set or a reason directly on `Err` is the one failure of the call that no Rust name
  covers (`NotRead`, `Err`). Where more than one is left, the form says `<plain>` or `<bare>`.
- A member that gives a `Result` has `"result": true`. A call with a Maybe outcome in the model (a write that can
  end in a Maybe) gives a flat outcome enum and no `Result`: the comparison reports a form with `"result": true`.
- Type parameters take the run refs of the call's targets (`R: RunRef` -> TaskRunRef, DurableRunRef, GraphRunRef),
  `S: StartCall` takes its `Run`, `M: Repeatable` the Maybe of `repeat_of`, `D: HeldCall` each held-call type
  (one form per verb), `K: SignalRepair` both repairs (the unkeyed and the keyed form of a call whose LostReply
  follows a key input).

Usage: python3 -I rust/tools/parity_facts.py [<crate dir>]   (prints the facts JSON)
"""

from __future__ import annotations

import itertools
import json
import re
import sys
from pathlib import Path
from typing import Any

RUST_TOOLS = Path(__file__).resolve().parent
API_DIR = RUST_TOOLS.parent.parent
DEFAULT_CRATE = RUST_TOOLS.parent / "perennial"
sys.path.insert(0, str(RUST_TOOLS))
sys.path.insert(0, str(API_DIR / "tools"))
import model as model_module  # noqa: E402
from rust_source import UNIT, Crate, Function, Ty, TypeItem, parse_type, read_crate  # noqa: E402

CODED = ("TransientError", "DeployError", "InvalidCall", "BuiltInFailure", "Cancelled", "DeadlinePassed",
         "CallerTransactionFailed")
SIGNAL_REPAIRS = ("RepairByRepeat", "RepairBySameCall")
"""The markers that implement `SignalRepair`: a signal with no dedup key, and one with it."""
REPAIR_RETRY = {"RepairByRepeat": "ONLY_AS_REPEAT", "RepairByReadingTheState": "SAME_CALL_READS_THE_STATE", "RepairBySameCall": "SAME_CALL_AGAIN"}
RUN_REFS = {
    "task": (Ty("TaskRunRef", (Ty("In"), Ty("T"), Ty("E"))),),
    "durable": (Ty("DurableRunRef", (Ty("In"), Ty("T"), Ty("E"))),),
    "graph": (Ty("GraphRunRef", (Ty("In"), Ty("T"))),),
}
RUN_REFS["workflow"] = RUN_REFS["durable"] + RUN_REFS["graph"]
CATALOGS = ("TransientCode", "DeployCode", "InvalidCallCode", "BuiltInCode", "WorkflowFailureCause", "CancelCause",
            "DeadlineCause", "CallerTransactionCode", "QuarantineReason", "CheckProblemCode", "ReasonCode",
            "RetryCondition")
ENUMS = ("RunForm", "CallName", "PauseReason", "OutcomeKind", "DefaultedOption", "NoSourceCause")
PLAIN = "<plain>"
BARE = "<bare>"
DECLARED = "@declared"
MAX_DEPTH = 12


def screaming(name: str) -> str:
    return model_module.kind_of(name)


def snake(name: str) -> str:
    return re.sub(r"(?<!^)([A-Z])", r"_\1", name).lower()


class Resolver:
    def __init__(self, crate: Crate, model: model_module.Model) -> None:
        self.crate = crate
        self.model = model
        kinds = self.crate.type("OutcomeKind")
        self.outcome_names = {v.name for v in kinds.variants} if kinds else set()
        self.reason_names = set(model.reasons)

    # --- types

    def item(self, ty: Ty, module: str = "") -> TypeItem | None:
        return self.crate.type(ty.head, module)

    def substitute(self, ty: Ty, env: dict[str, Ty]) -> Ty:
        if ty.head in env and not ty.args:
            return env[ty.head]
        return Ty(ty.head, tuple(self.substitute(a, env) for a in ty.args), ty.assoc)

    def resolve(self, ty: Ty, env: dict[str, Ty], depth: int = 0) -> Ty:
        """The type with its parameters bound, its aliases expanded and its associated types found."""
        if depth > MAX_DEPTH:
            return ty
        ty = self.substitute(ty, env)
        if ty.head == "::":
            base = self.resolve(ty.args[0], env, depth + 1)
            found = self.assoc_of(base, ty.assoc, ty.args[1:])
            return self.resolve(found, {}, depth + 1) if found is not None else Ty("::", (base, *ty.args[1:]), ty.assoc)
        item = self.item(ty)
        if item is not None and item.kind == "alias" and item.target is not None:
            alias_env = self.bind_generics(item.generics, ty.args)
            return self.resolve(item.target, alias_env, depth + 1)
        return Ty(ty.head, tuple(self.resolve(a, {}, depth + 1) for a in ty.args), ty.assoc)

    def bind_generics(self, generics: list[Any], args: tuple[Ty, ...]) -> dict[str, Ty]:
        env: dict[str, Ty] = {}
        for index, generic in enumerate(generics):
            if index < len(args):
                env[generic.name] = args[index]
            elif generic.default is not None:
                env[generic.name] = self.substitute(generic.default, env)
        return env

    def assoc_of(self, base: Ty, name: str, args: tuple[Ty, ...] = ()) -> Ty | None:
        """The associated type `name` of `base` with its own arguments `args`, from an impl whose self type matches it."""
        for impl in self.crate.impls:
            if name not in impl.assoc or impl.self_ty.head != base.head:
                continue
            env = self.match_args(impl, impl.self_ty, base)
            if env is None:
                continue
            own = dict(zip(impl.assoc_params.get(name, ()), args))
            return self.substitute(impl.assoc[name], {**env, **own})
        return None

    def match_args(self, impl: Any, pattern: Ty, ty: Ty) -> dict[str, Ty] | None:
        params = {g.name for g in impl.generics}
        env: dict[str, Ty] = {}
        if len(pattern.args) != len(ty.args):
            item = self.item(ty)
            if item is not None:
                full = self.bind_generics(item.generics, ty.args)
                ty = Ty(ty.head, tuple(full.get(g.name, Ty("?")) for g in item.generics))
            if len(pattern.args) != len(ty.args):
                return None
        for want, have in zip(pattern.args, ty.args):
            if want.head in params and not want.args:
                env[want.head] = have
            elif want.head != have.head:
                return None
        return env

    def full_args(self, ty: Ty) -> dict[str, Ty]:
        item = self.item(ty)
        return self.bind_generics(item.generics, ty.args) if item is not None else {}

    # --- outcomes

    def is_reason_set(self, item: TypeItem) -> bool:
        return item.kind == "enum" and bool(item.variants) and all(
            v.name in self.reason_names and len(v.payload) == 1 and v.payload[0].head == v.name
            for v in item.variants)

    def is_stand_in(self, ty: Ty) -> bool:
        """A type of one parameter that holds no value of it (only `PhantomData`): it stands for a later value."""
        item = self.item(ty)
        if len(ty.args) != 1 or item is None or item.kind != "struct" or len(item.generics) != 1:
            return False
        param = item.generics[0].name
        return all(param not in field.text() or field.head == "PhantomData" for field in item.fields.values())

    def declared(self, ty: Ty) -> bool:
        """A payload that is a type parameter (the declared errors of a definition)."""
        return not ty.args and ty.head != "::" and self.item(ty) is None and re.fullmatch(r"[A-Z]\w{0,2}", ty.head) \
            is not None

    def answers(self, ty: Ty, env: dict[str, Ty], depth: int = 0) -> list[dict[str, Any]]:
        ty = self.resolve(ty, env)
        if depth > MAX_DEPTH:
            return [{"side": "answer", "name": "?" + ty.text()}]
        if ty.head == "Result" and len(ty.args) == 2:
            return self.answers(ty.args[0], {}, depth + 1) + self.failures(ty.args[1], {}, depth + 1)
        if ty.head == "NodeOutcomeValue" and len(ty.args) in (2, 3):
            # The stand-in for one node outcome of Rust: the closed enum `NodeOutcome<T, E, N>` that it stands for.
            reason = ty.args[2] if len(ty.args) == 3 else Ty("NodeEndReason")
            return self.answers(Ty("NodeOutcome", (ty.args[0], ty.args[1], reason)), {}, depth + 1)
        if self.is_stand_in(ty) and self.resolve(ty.args[0], {}).head == "Result":
            # A stand-in for one outcome (`WaitMember<Result<..>>`, `NodeValue<Result<..>>`): the outcome it stands for.
            return self.answers(ty.args[0], {}, depth + 1)
        if ty == UNIT:
            return []
        item = self.item(ty)
        if item is not None and item.kind == "enum":
            if not item.variants:
                return []
            # An enum of outcomes can have the name of one of them (`FirstOfList`): its variants say what it answers.
            if any(v.name in self.outcome_names for v in item.variants):
                return self.enum_outcomes(item, ty, "answer", depth)
        if ty.head in self.outcome_names:
            return [{"side": "answer", "name": ty.head}]
        if self.declared(ty):
            return [{"side": "answer", "name": PLAIN}]
        return [{"side": "answer", "name": PLAIN}]

    def enum_outcomes(self, item: TypeItem, ty: Ty, side: str, depth: int) -> list[dict[str, Any]]:
        env = self.full_args(ty)
        result: list[dict[str, Any]] = []
        for variant in item.variants:
            payload = self.resolve(variant.payload[0], env) if variant.payload else None
            if variant.name in self.outcome_names:
                entry: dict[str, Any] = {"side": side, "name": variant.name}
                if payload is not None:
                    # A flat outcome enum (`SendOutcome`) holds its `Not…` and `Maybe…` facts on one level, so a
                    # variant of any side can carry the reasons of its payload.
                    reasons = self.reasons_of(payload)
                    if side == "failure" or reasons:
                        entry["reasons"] = reasons
                result.append(entry)
            elif payload is None:
                result.append({"side": side, "name": "?" + variant.name})
            elif self.declared(payload) or payload.head == "::":
                result.append({"side": side, "name": DECLARED})
            elif side == "answer":
                result.extend(self.answers(payload, {}, depth + 1))
            else:
                result.extend(self.failures(payload, {}, depth + 1))
        return result

    def failures(self, ty: Ty, env: dict[str, Ty], depth: int = 0) -> list[dict[str, Any]]:
        ty = self.resolve(ty, env)
        if depth > MAX_DEPTH:
            return [{"side": "failure", "name": "?" + ty.text()}]
        item = self.item(ty)
        if ty.head in self.reason_names or (item is not None and self.is_reason_set(item)):
            return [{"side": "failure", "name": BARE, "reasons": self.reasons_of(ty)}]
        if item is not None and item.kind == "enum":
            if not item.variants:
                return []
            return self.enum_outcomes(item, ty, "failure", depth)
        if ty.head in self.outcome_names:
            return [{"side": "failure", "name": ty.head, "reasons": self.reasons_of(ty)}]
        return [{"side": "failure", "name": "?" + ty.text()}]

    def reasons_of(self, ty: Ty, depth: int = 0) -> dict[str, Any]:
        """{reason: codes or None or "untyped"}, plus "@lost_retry" for a LostReply."""
        ty = self.resolve(ty, {})
        item = self.item(ty)
        if depth > MAX_DEPTH:
            return {}
        if ty.head in self.reason_names:
            return self.reason_entry(ty)
        if item is None:
            return {}
        if self.is_reason_set(item):
            env = self.full_args(ty)
            result: dict[str, Any] = {}
            for variant in item.variants:
                result.update(self.reason_entry(self.resolve(variant.payload[0], env)))
            return result
        if item.kind == "struct" and "reason" in item.fields:
            env = self.full_args(ty)
            return self.reasons_of(self.resolve(item.fields["reason"], env), depth + 1)
        return {}

    def reason_entry(self, ty: Ty) -> dict[str, Any]:
        name = ty.head
        if name == "LostReply":
            repair = ty.args[0] if ty.args else self.full_args(ty).get("K", Ty("RepairByRepeat"))
            retry = REPAIR_RETRY.get(repair.head)
            return {name: None, "@lost_retry": sorted({retry} if retry else set(REPAIR_RETRY.values()))}
        if name not in CODED:
            return {name: None}
        env = self.full_args(ty)
        code_type = ty.args[0] if ty.args else next(iter(env.values()), None) if env else None
        if code_type is None:
            return {name: "untyped"}
        codes = self.item(code_type)
        if codes is None or codes.kind != "enum":
            return {name: "untyped"}
        return {name: [screaming(v.name) for v in codes.variants]}


def outcome_table(entries: list[dict[str, Any]], call: model_module.Call) -> dict[str, Any]:
    """The outcomes of one form; a plain answer and a bare failure take the one name of the call left for them."""
    named = {e["name"] for e in entries}
    answers = [u.name for u in call.outcomes if not u.reasons and not u.name.startswith("@") and u.name not in named
               and call.family != "durable_wait"]
    failures = [u.name for u in call.outcomes if u.reasons and u.name not in named]
    table: dict[str, Any] = {}
    for entry in entries:
        name = entry["name"]
        if name == PLAIN and call.family == "durable_wait":
            name = "@member_answers"
        elif name == PLAIN:
            name = answers[0] if len(answers) == 1 else PLAIN
        elif name == BARE:
            name = failures[0] if len(failures) == 1 else BARE
        target = table.setdefault(name, {"reasons": {}})
        reasons = dict(entry.get("reasons", {}))
        retry = reasons.pop("@lost_retry", None)
        target["reasons"].update(reasons)
        if retry is not None:
            target["lost_retry"] = sorted(set(target.get("lost_retry", [])) | set(retry))
    return table


class Extractor:
    def __init__(self, model: model_module.Model, crate_dir: Path) -> None:
        self.model = model
        self.crate = read_crate(crate_dir)
        self.resolver = Resolver(self.crate, model)
        self.forms_doc = model.forms.get("rust", {})
        self.impl_of: dict[tuple[str, str], Any] = {}
        self.forms_cache: list[dict[str, Any]] = []

    # --- members

    def owner_module(self, owner: str) -> tuple[str, str]:
        if owner.endswith("::<module>"):
            return (owner[: -len("<module>")], "<module>")
        return ("blocking::", owner.split("::", 1)[1]) if owner.startswith("blocking::") else ("", owner)

    def methods_of(self, owner: str) -> dict[str, Function]:
        module, name = self.owner_module(owner)
        if name == "<module>":
            if module == "":
                return dict(self.crate.functions)
            return dict(self.crate.module_functions.get(module, {}))
        methods: dict[str, Function] = {}
        item = self.crate.type(name, module)
        if item is not None and item.kind == "trait" and item.module == module:
            # A method of an unsealed trait with no body is written by the program (the body, the spec): a
            # declaration, not a member. Every method of a sealed trait (RunRef, Node) is a member.
            sealed = re.search(r":[^{]*\bSealed\b", item.header) is not None
            methods.update({n: f for n, f in item.methods.items() if f.body or sealed})
        for impl in self.crate.impls:
            if impl.trait or impl.self_ty.head != name or impl.module != module:
                continue
            for method_name, function in impl.methods.items():
                if function.public:
                    methods[method_name] = function
                    self.impl_of[(owner, method_name)] = impl
        return methods

    def owner_env(self, owner: str, member: str, call: model_module.Call) -> dict[str, Ty]:
        """The type parameters of the impl of `member`, bound to the owner type: the `owner_type` of the call's
        recorded owner form (`WorkNode<T, NoError, GraphNodeEndReason>`), else the defaults of the owner type."""
        impl = self.impl_of.get((owner, member))
        if impl is None:
            return {}
        owner_type = Ty(impl.self_ty.head)
        for form in self.model.forms_of("rust", call.id):
            if form["kind"] == "owner" and "owner_type" in form:
                owner_type = parse_type(form["owner_type"])
        full = self.resolver.full_args(owner_type)
        item = self.resolver.item(owner_type)
        if item is None:
            return {}
        args = tuple(full.get(g.name, Ty(g.name)) for g in item.generics)
        return self.resolver.match_args(impl, impl.self_ty, Ty(impl.self_ty.head, args)) or {}

    def surface_owners(self) -> list[str]:
        owners: list[str] = []
        twins = {name for name, entry in self.model.surfaces.items() if "blocking" in entry.get("python", {})}
        for surface, value in self.forms_doc.get("surface", {}).items():
            for owner in str(value).split():
                owners.append(owner)
                if surface in twins:
                    owners.append(f"blocking::{owner}")
        return sorted(set(owners))

    def members(self) -> dict[str, list[str]]:
        return {owner: sorted(self.methods_of(owner)) for owner in self.surface_owners()}

    # --- forms

    def owners_of(self, call: model_module.Call) -> list[str]:
        for form in self.model.forms_of("rust", call.id):
            if form["kind"] == "owner":
                return list(form["owners"])
        twins = {name for name, entry in self.model.surfaces.items() if "blocking" in entry.get("python", {})}
        owners: list[str] = []
        for surface in call.surfaces:
            for owner in self.model.surface_types("rust", surface):
                owners.append(owner)
                if call.blocking and surface in twins:
                    owners.append(f"blocking::{owner}")
        return owners

    def member_names(self, call: model_module.Call) -> list[str]:
        names = [call.name]
        for form in self.model.forms_of("rust", call.id):
            match form["kind"]:
                case "rename" | "scope" | "namespace":
                    names = [form["names"][0]]
                case "split":
                    names = list(form["names"])
                case _:
                    pass
        return names

    def input_member_names(self, call: model_module.Call) -> list[str]:
        """The members that carry one optional input of the call (input_method forms): reported as forms of the
        call, so that a durable wait's answers over all its inputs are read (wait_all_until gives TimeReached)."""
        return [name for form in self.model.forms_of("rust", call.id) if form["kind"] == "input_method"
                for name in form["names"]]

    def targets(self, call: model_module.Call) -> tuple[Ty, ...]:
        refs: list[Ty] = [r for t in call.targets for r in RUN_REFS.get(t, ())]
        if not refs:
            parts = re.split(r"[._]", call.id)
            for target in ("task", "durable", "graph", "workflow"):
                if target in parts:
                    refs.extend(RUN_REFS[target])
        return tuple(refs) or RUN_REFS["task"] + RUN_REFS["workflow"]

    def lost_reply_of_repeat(self, call: model_module.Call) -> Ty:
        """The reason type of the Maybe that a repeat takes: the repair is the one of the lost call."""
        repair = {retry: name for name, retry in REPAIR_RETRY.items()}
        fixed = call.lost_reply.fixed if call.lost_reply is not None else None
        return Ty("LostReply", (Ty(repair[fixed]),) if fixed is not None else ())

    def bindings(self, call: model_module.Call, function: Function) -> list[tuple[dict[str, Ty], Any]]:
        """Each binding of the type parameters of `function` for `call`: (env, key) where key is True / False for the
        keyed / unkeyed form of a call whose LostReply follows a key input, else None."""
        choices: list[list[tuple[str, Ty, Any]]] = []
        for generic in function.generics:
            bounds = generic.bounds
            if re.search(r"\b(RunRef|WorkflowRef)\b", bounds):
                choices.append([(generic.name, ref, None) for ref in self.targets(call)])
            elif re.search(r"\b(?:StartCall|ChildCall)\b", bounds):
                refs = [r for r in self.targets(call) if r.head != "TaskRunRef"] or list(RUN_REFS["workflow"])
                choices.append([(generic.name, Ty("@start", (ref,)), None) for ref in refs])
            elif re.search(r"\b(NoWait)?Repeatable\b", bounds) and call.repeat_of:
                refs = self.targets(call)
                choices.append([(generic.name, Ty(call.repeat_of, (ref, self.lost_reply_of_repeat(call))), None) for ref in refs])
            elif (converted := re.search(r"\bFrom<(\w+)>", bounds)) is not None:
                # `E: From<TestRuntimeReason>`: the failure is that reason, converted into the caller's type.
                choices.append([(generic.name, Ty(converted.group(1)), None)])
            elif re.search(r"\bSignalRepair\b", bounds):
                keyed = call.lost_reply is not None and call.lost_reply.key_input is not None
                choices.append([(generic.name, Ty(repair), (repair == "RepairBySameCall") if keyed else None)
                                for repair in SIGNAL_REPAIRS])
        result: list[tuple[dict[str, Ty], Any]] = []
        for combination in itertools.product(*choices) if choices else [()]:
            env = {name: ty for name, ty, _ in combination}
            keys = [key for _, _, key in combination if key is not None]
            result.append((env, keys[0] if keys else None))
        return result

    def resolve_start(self, ty: Ty) -> Ty:
        """`<S as StartCall>::Run` with S bound to `@start(ref)`: the ref."""
        if ty.head == "::" and ty.args[0].head == "@start" and ty.assoc == "Run":
            return ty.args[0].args[0]
        return Ty(ty.head, tuple(self.resolve_start(a) for a in ty.args), ty.assoc)

    def form_entries(self, function: Function, env: dict[str, Ty], call: model_module.Call) -> list[dict[str, Any]]:
        returns = function.returns
        if returns.head == "::" and not returns.args[0].args and returns.args[0].head not in env:
            candidates = self.trait_assoc_candidates(function, returns.args[0].head, returns.assoc)
            if candidates:
                return [e for c in candidates for e in self.resolver.answers(c, {})]
        returns = self.resolve_start(self.resolver.substitute(returns, env))
        returns = self.resolve_start(self.resolver.resolve(returns, {}))
        if call.family == "work_or_fail" and returns.head == "Result" and len(returns.args) == 2:
            # A value-making call: its Ok is the value, whatever its type (a parsed MaybeSent too).
            return [{"side": "answer", "name": PLAIN}] + self.resolver.failures(returns.args[1], {})
        return self.resolver.answers(returns, {})

    def returns_result(self, function: Function, env: dict[str, Ty]) -> bool:
        """Whether the member gives a `Result` (a call with a certain answer), not a flat outcome enum. A trait
        associated type (`M::Outcome`) is read through the impls that give it."""
        returns = function.returns
        if returns.head == "::" and not returns.args[0].args and returns.args[0].head not in env:
            candidates = self.trait_assoc_candidates(function, returns.args[0].head, returns.assoc)
            if candidates:
                return any(self.resolver.resolve(c, {}).head == "Result" for c in candidates)
        returns = self.resolve_start(self.resolver.resolve(self.resolver.substitute(returns, env), {}))
        return returns.head == "Result"

    def trait_assoc_candidates(self, function: Function, param: str, assoc: str) -> list[Ty]:
        """The types that `param::assoc` can be, for a parameter bounded by a trait: the impls of the trait, and the
        `$name` of each invocation of a macro whose body implements the trait with `type assoc = $name<..>`."""
        generic = next((g for g in function.generics if g.name == param), None)
        if generic is None:
            return []
        traits = re.findall(r"\b([A-Z]\w*)\b", generic.bounds)
        found: list[Ty] = []
        for impl in self.crate.impls:
            if impl.trait in traits and assoc in impl.assoc and impl.assoc[assoc].head != "?":
                found.append(impl.assoc[assoc])
        for name, (_, body) in self.crate.macros.items():
            if any(f"{trait} for" in body for trait in traits) and re.search(rf"type {assoc} = \$name\b", body):
                for macro, args, _ in self.crate.invocations:
                    first = re.match(r"\s*(\w+)", args)
                    if macro == name and first:
                        found.append(Ty(first.group(1)))
        return found

    def forms(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        held = self.held_types()
        for call in self.model.calls:
            if "rust" not in call.languages:
                continue
            kinds = {form["kind"] for form in self.model.forms_of("rust", call.id)}
            if "feature" in kinds:
                continue
            for owner in self.owners_of(call):
                methods = self.methods_of(owner)
                for member in self.member_names(call) + self.input_member_names(call):
                    function = methods.get(member)
                    if function is None:
                        continue
                    if call.per_verb:
                        for verb, deferred in sorted(held.items()):
                            entries = self.form_entries(function, {"D": deferred}, call)
                            result.append({"call": call.id, "owner": owner, "member": member, "form": verb,
                                           "key": None, "result": self.returns_result(function, {"D": deferred}),
                                           "outcomes": outcome_table(entries, call)})
                        continue
                    merged: dict[Any, list[dict[str, Any]]] = {}
                    owner_env = self.owner_env(owner, member, call)
                    for env, key in self.bindings(call, function):
                        merged.setdefault(key, []).extend(self.form_entries(function, owner_env | env, call))
                    shapes = {key: self.returns_result(function, owner_env | env) for env, key in
                              self.bindings(call, function)}
                    for key, entries in merged.items():
                        result.append({"call": call.id, "owner": owner, "member": member, "form": "", "key": key,
                                       "result": shapes[key], "outcomes": outcome_table(entries, call)})
        return result

    # --- held answers

    def held_types(self) -> dict[str, Ty]:
        """verb of the model -> the held-call type, from the impls of HeldCall. A type that the model does not name has its
        own words as its verb, so the check reports the verb that it lacks."""
        verb_of = {type_name: verb for verb, type_name in self.model.held_calls.items()}
        verbs: dict[str, Ty] = {}
        for impl in self.crate.impls:
            if impl.trait == "HeldCall" and impl.self_ty.head.startswith("Held"):
                head = impl.self_ty.head
                verbs[verb_of.get(head, snake(head[len("Held"):]))] = Ty(head, tuple(
                    RUN_REFS["task"][0] if a.head == "R" else a for a in impl.self_ty.args))
        return verbs

    def held_answers(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for verb, deferred in sorted(self.held_types().items()):
            outcome = self.resolver.assoc_of(deferred, "ApplyOutcome")
            entries = self.resolver.answers(outcome, {}) if outcome else []
            table: dict[str, Any] = {}
            for entry in entries:
                reasons = dict(entry.get("reasons", {}))
                reasons.pop("@lost_retry", None)
                table.setdefault(entry["name"], {"reasons": {}})["reasons"].update(reasons)
            fields = {name for impl in self.crate.impls if not impl.trait and impl.self_ty.head == deferred.head
                      for name, method in impl.methods.items()
                      if method.public and method.params.replace(" ", "") == "&self"}
            result[verb] = {"type": deferred.head, "fields": sorted(fields), "outcomes": table}
        return result

    # --- types

    def enum_members(self, name: str) -> list[str] | None:
        item = self.crate.type(name)
        if item is None or item.kind != "enum":
            return None
        return [screaming(v.name) for v in item.variants]

    def reason_types(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for name in self.model.reasons:
            found = self.reason_retry_and_code(name)
            if found is None:
                continue
            result[name] = {"retry": found[0], "code": found[1]}
        return result

    def reason_retry_and_code(self, name: str) -> tuple[str | None, str | None] | None:
        """From the `Reason` impl of the type (a method body), or from the macro whose invocation declares the type
        (`Name { fields } => Retry;`, `Name => Retry`, or `Name<Code> { fields };` with the retry in the macro body).
        None: no type of that name."""
        for impl in self.crate.impls:
            if impl.trait == "Reason" and impl.self_ty.head == name:
                retry_body = impl.methods.get("retry").body if "retry" in impl.methods else ""
                code_body = impl.methods.get("code").body if "code" in impl.methods else ""
                return self.retry_text(retry_body), self.code_text(code_body, name)
        for macro, args, _ in self.crate.invocations:
            if macro not in self.crate.macros:
                continue
            _, body = self.crate.macros[macro]
            if "Reason for" not in body or "pub struct $name" not in body and "impl" not in body:
                continue
            with_retry = re.search(rf"(?:^|[;,{{(])\s*\b{name}\b(?:<\w+>)?\s*(?:\{{[^{{}}]*\}})?\s*=>\s*(\w+)", args)
            declared = re.search(rf"(?:^|[;{{])\s*\b{name}\b(?:<\w+>)?\s*\{{[^{{}}]*\}}\s*;", args)
            code_part = body.split("fn code", 1)[-1][:200]
            if with_retry is not None:
                return screaming(with_retry.group(1)), self.code_text(code_part, name)
            if declared is not None and "pub struct $name" in body:
                return self.retry_text(body.split("fn retry", 1)[-1][:200]), self.code_text(code_part, name)
        return None

    def retry_text(self, body: str) -> str | None:
        if "self.retry" in body:
            return "BY_CALL"
        found = re.search(r"RetryCondition::(\w+)", body)
        if found is None:
            return None
        return screaming(found.group(1)) if found.group(1) != "$retry" else None

    def code_text(self, body: str, name: str) -> str | None:
        if "self.code" in body:
            return None
        found = re.search(r"ReasonCode::(\$?\w+)", body)
        if found is None:
            return None
        return screaming(name) if found.group(1) == "$name" else screaming(found.group(1))

    def outcome_types(self) -> list[str]:
        kinds = self.crate.type("OutcomeKind")
        if kinds is None:
            return []
        names = set(self.crate.types)
        variants = {v.name for items in self.crate.types.values() for i in items if i.name != "OutcomeKind"
                    for v in i.variants}
        named = {name for form in self.forms_cache for name in form["outcomes"]}
        return sorted(v.name for v in kinds.variants if v.name in names or v.name in variants or v.name in named)

    def records(self) -> dict[str, list[str]]:
        result: dict[str, list[str]] = {}
        variants = {v.name: v for items in self.crate.types.values() for i in items if i.kind == "enum"
                    for v in i.variants}
        for name in self.model.records:
            item = self.crate.type(name)
            if item is not None and item.kind == "struct":
                result[name] = sorted(f for f in item.fields if not f.startswith("(private)"))
            elif name in variants and not variants[name].payload:
                result[name] = sorted(variants[name].fields)
        return result

    def unions(self) -> dict[str, list[str]]:
        result: dict[str, list[str]] = {}
        for name, union in self.model.unions.items():
            item = self.crate.type(union.get("rust", name))
            if item is None or item.kind != "enum":
                continue
            kind_of_type = {v["name"]: v["kind"] for v in union["variants"]}
            kinds: list[str] = []
            for variant in item.variants:
                payload = variant.payload[0].head if variant.payload else ""
                kinds.append(kind_of_type.get(payload) or kind_of_type.get(variant.name) or screaming(variant.name))
            result[name] = sorted(set(kinds))
        return result

    def accessors(self) -> dict[str, list[str]]:
        """The public inherent methods of each union enum that take only `&self`: the accessors of its shared fields."""
        result: dict[str, list[str]] = {}
        for name, union in self.model.unions.items():
            type_name = union.get("rust", name)
            item = self.crate.type(type_name)
            if item is None or item.kind != "enum":
                continue
            names: set[str] = set()
            for impl in self.crate.impls:
                if impl.trait or impl.self_ty.head != type_name:
                    continue
                names.update(n for n, f in impl.methods.items() if f.public and f.params.replace(" ", "") == "&self")
            result[name] = sorted(names)
        return result

    def found_values(self) -> dict[str, Any]:
        """The end reasons inside the Found value of app.step: the `NotCompleted` reasons of the `StepOutcome` that the
        run ref of the definition kind gives (`Task`: TaskRunRef, `DurableFunction`: DurableRunRef, `Graph`:
        GraphRunRef), and of the `Outcome` that a signal with no reply gives (`Signal`)."""
        task_step = (Ty("TaskRunRef"), "StepOutcome")
        step_outcomes = {
            "Task": task_step,
            "DatabaseStepTask": task_step,
            "DurableFunction": (Ty("DurableRunRef"), "StepOutcome"),
            "Graph": (Ty("GraphRunRef"), "StepOutcome"),
            "Signal": (Ty("Signal", (Ty("?"), Ty("Infallible"))), "Outcome"),
        }
        result: dict[str, Any] = {}
        for key, value in self.model.found_values.items():
            words = [word for word in re.split(r"\s+or\s+|,\s*", value.definition) if word]
            reasons: dict[str, Any] = {}
            for word in words:
                outcome = self.resolver.assoc_of(*step_outcomes[word])
                if outcome is None:
                    continue
                for entry in self.resolver.answers(outcome, {}):
                    if entry.get("name") == "NotCompleted":
                        reasons.update({r: c for r, c in entry.get("reasons", {}).items() if not r.startswith("@")})
            result[key] = reasons
        return result

    def text_forms(self) -> dict[str, bool]:
        """Every variant of a union with a text form: whether the union enum has `Display` (the one Rust spelling)."""
        displayed = {impl.self_ty.head for impl in self.crate.impls if impl.trait.split("::")[-1] == "Display"}
        return {variant["name"]: name in displayed for name, union in self.model.unions.items()
                for variant in union["variants"] if "text" in variant}

    def repeat(self, forms: list[dict[str, Any]]) -> list[dict[str, Any]]:
        pairs: set[tuple[str, str]] = set()
        for form in forms:
            for name, outcome in form["outcomes"].items():
                for retry in outcome.get("lost_retry", []):
                    pairs.add((name, retry))
        repeatable: set[tuple[str, str]] = set()
        for impl in self.crate.impls:
            if impl.trait != "Repeatable" or len(impl.self_ty.args) < 2:
                continue
            lost = impl.self_ty.args[-1]
            if lost.head != "LostReply":
                continue
            repair = lost.args[0].head if lost.args else "RepairByRepeat"
            repeatable.add((impl.self_ty.head, REPAIR_RETRY.get(repair, "?")))
        return [{"maybe": maybe, "retry": retry, "repeatable": (maybe, retry) in repeatable}
                for maybe, retry in sorted(pairs)]


def facts(model: model_module.Model, crate_dir: Path = DEFAULT_CRATE) -> dict[str, Any]:
    """The facts object of the Rust crate at `crate_dir`."""
    extractor = Extractor(model, crate_dir)
    forms = extractor.forms()
    extractor.forms_cache = forms
    return {
        "language": "rust",
        "forms": forms,
        "members": extractor.members(),
        "catalogs": {name: members for name in CATALOGS if (members := extractor.enum_members(name)) is not None},
        "enums": {name: members for name in ENUMS if (members := extractor.enum_members(name)) is not None},
        "reason_types": extractor.reason_types(),
        "outcome_types": extractor.outcome_types(),
        "records": extractor.records(),
        "unions": extractor.unions(),
        "accessors": extractor.accessors(),
        "held_answers": extractor.held_answers(),
        "found_values": extractor.found_values(),
        "text_forms": extractor.text_forms(),
        "repeat": extractor.repeat(forms),
    }


def main() -> int:
    crate_dir = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else DEFAULT_CRATE
    if not (crate_dir / "src" / "lib.rs").is_file():
        print(f"no src/lib.rs under {crate_dir}", file=sys.stderr)
        return 2
    model = model_module.load()
    print(json.dumps(facts(model, crate_dir), indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
