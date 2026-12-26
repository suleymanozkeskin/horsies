"""Read the public items of a Rust crate as text, through its module tree, for the parity facts of API v10.

The reader starts at `src/lib.rs`, follows `mod` declarations (`mod x;` is `x.rs` or `x/mod.rs`; an inline `mod x {
... }` is read in place) and records where each module's items are public: a `pub use m::*;` in a public module puts
the items of `m` there (the root, or `blocking::` for the `blocking` module), and a `pub use m::{A, B};` puts the named
items of `m` there. No file is chosen by its name.

It reads: structs (generics with defaults, fields), enums (variants and payloads), traits (methods, associated types),
impls (inherent and trait: methods, associated types), type aliases, `macro_rules!` definitions and their invocations.
A macro is expanded only in one simple form: a matcher whose first fragment is `$name:ident`; the body's `$name` takes
the first identifier of each invocation, `$($param),+` takes its type parameters (`$name<$($param:ident),+>`), and the
impls and methods of the body are read. Other fragments stay as written (`$variant`), so an item that a repetition builds is not read.

Usage: imported by rust/tools/parity_facts.py.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

MAX_MODULE_DEPTH = 8


# --- Types


@dataclass(frozen=True)
class Ty:
    """A Rust type: `head` (the last path segment, `"(tuple)"`, `"::"` for an associated type, `"?"` unknown)."""

    head: str
    args: tuple[Ty, ...] = ()
    assoc: str = ""  # for head "::": the associated type name; args[0] is the base, args[1:] the arguments of the type

    def text(self) -> str:
        match self.head:
            case "::":
                return f"{self.args[0].text()}::{self.assoc}"
            case "(tuple)":
                return "(" + ", ".join(a.text() for a in self.args) + ")"
            case _:
                return self.head + ("<" + ", ".join(a.text() for a in self.args) + ">" if self.args else "")


UNIT = Ty("(tuple)")


def split_top(text: str, sep: str = ",") -> list[str]:
    """The parts of `text` split at `sep` outside <>, (), [] and {}."""
    parts: list[str] = []
    depth = 0
    current: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if text.startswith("->", index):
            current.append("->")
            index += 2
            continue
        if char in "<([{":
            depth += 1
        elif char in ">)]}":
            depth -= 1
        if char == sep and depth == 0:
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(char)
        index += 1
    if "".join(current).strip():
        parts.append("".join(current).strip())
    return parts


def parse_type(text: str) -> Ty:
    text = text.strip()
    text = re.sub(r"^(&\s*('\w+\s+)?(mut\s+)?|dyn\s+)", "", text).strip()
    if not text:
        return UNIT
    if text.startswith("impl "):
        return Ty("impl " + text[5:].strip())
    if text.startswith("("):
        inner = text[1:text.rindex(")")]
        return Ty("(tuple)", tuple(parse_type(p) for p in split_top(inner)))
    if text.startswith("["):
        inner = text[1:text.rindex("]")]
        return Ty("Vec", (parse_type(split_top(inner, ";")[0]),))
    if text.startswith("<"):
        # <T as Trait>::Name (possibly nested)
        depth = 0
        for index, char in enumerate(text):
            depth += {"<": 1, ">": -1}.get(char, 0)
            if depth == 0:
                inner = text[1:index]
                rest = text[index + 1:]
                base = parse_type(re.split(r"\s+as\s+", inner)[0])
                for name in re.findall(r"::(\w+)", rest):
                    base = Ty("::", (base,), name)
                return base
        return Ty("?")
    match = re.match(r"((?:\w+::)*)(\w+)\s*(<(.*)>)?\s*((?:::\w+)*)$", text, re.S)
    if match is None:
        return Ty("?")
    path, name, _, inner, tail = match.groups()
    segments = [s for s in path.split("::") if s] + [name]
    args = tuple(parse_type(p) for p in split_top(inner)) if inner else ()
    tail_names = re.findall(r"::(\w+)", tail or "")
    if path and segments[0][:1].isupper() and len(segments) >= 2:
        # R::EndReason, K::Outcome<R, N>: an associated type of a type parameter, with its own arguments
        base = Ty(segments[0])
        for assoc in segments[1:-1]:
            base = Ty("::", (base,), assoc)
        return Ty("::", (base, *args), segments[-1])
    result = Ty(name, args)
    for assoc in tail_names:
        result = Ty("::", (result,), assoc)
    return result


# --- Items


@dataclass
class Generic:
    name: str
    bounds: str
    default: Ty | None


@dataclass
class Function:
    name: str
    generics: list[Generic]
    params: str
    returns: Ty
    where: str
    public: bool
    body: str = ""


@dataclass
class Variant:
    name: str
    payload: list[Ty]  # tuple payload types; empty for a unit variant
    fields: dict[str, Ty]  # struct-variant fields


@dataclass
class TypeItem:
    kind: str  # struct, enum, trait, alias
    name: str
    generics: list[Generic]
    module: str  # the public prefix of the item ("" or "blocking::"); None when not public
    fields: dict[str, Ty] = field(default_factory=lambda: {})
    variants: list[Variant] = field(default_factory=lambda: [])
    methods: dict[str, Function] = field(default_factory=lambda: {})
    assoc: dict[str, Ty] = field(default_factory=lambda: {})
    target: Ty | None = None  # alias target
    public: bool = True
    header: str = ""  # the item header (a trait's supertraits)


@dataclass
class Impl:
    generics: list[Generic]
    trait: str  # "" for an inherent impl
    trait_args: tuple[Ty, ...]
    self_ty: Ty
    methods: dict[str, Function]
    assoc: dict[str, Ty]
    assoc_params: dict[str, tuple[str, ...]]  # the own type parameters of an associated type
    module: str


@dataclass
class Crate:
    types: dict[str, list[TypeItem]] = field(default_factory=lambda: {})
    impls: list[Impl] = field(default_factory=lambda: [])
    functions: dict[str, Function] = field(default_factory=lambda: {})  # public free functions of the root
    module_functions: dict[str, dict[str, Function]] = field(default_factory=lambda: {})  # prefix -> public free fns
    macros: dict[str, tuple[str, str]] = field(default_factory=lambda: {})  # name -> (matcher, body)
    invocations: list[tuple[str, str, str]] = field(default_factory=lambda: [])  # (macro, args text, module)
    files: list[Path] = field(default_factory=lambda: [])

    def type(self, name: str, module: str = "") -> TypeItem | None:
        items = self.types.get(name, [])
        for item in items:
            if item.module == module:
                return item
        return items[0] if items else None


def strip_comments(text: str) -> str:
    """The text with `//` and `/* */` comments removed outside string literals (doc comments too)."""
    out: list[str] = []
    index = 0
    in_string = False
    while index < len(text):
        char = text[index]
        if in_string:
            out.append(char)
            if char == "\\":
                out.append(text[index + 1])
                index += 2
                continue
            if char == '"':
                in_string = False
            index += 1
            continue
        if char == '"':
            in_string = True
            out.append(char)
            index += 1
            continue
        if text.startswith("//", index):
            end = text.find("\n", index)
            index = len(text) if end < 0 else end
            continue
        if text.startswith("/*", index):
            end = text.find("*/", index)
            index = len(text) if end < 0 else end + 2
            continue
        out.append(char)
        index += 1
    return "".join(out)


def match_close(text: str, start: int) -> int:
    """The index after the bracket that closes the one at `start` ({, ( or [)."""
    pairs = {"{": "}", "(": ")", "[": "]"}
    opening = text[start]
    closing = pairs[opening]
    depth = 0
    index = start
    in_string = False
    while index < len(text):
        char = text[index]
        if in_string:
            if char == "\\":
                index += 2
                continue
            if char == '"':
                in_string = False
        elif char == '"':
            in_string = True
        elif char == opening:
            depth += 1
        elif char == closing:
            depth -= 1
            if depth == 0:
                return index + 1
        index += 1
    return len(text)


def header_end(text: str, start: int) -> int:
    """The index of the `{` or `;` that ends an item header (outside <> and ())."""
    depth = 0
    index = start
    while index < len(text):
        char = text[index]
        if text.startswith("->", index):
            index += 2
            continue
        if char in "<([":
            depth += 1
        elif char in ">)]":
            depth -= 1
        elif char in "{;" and depth <= 0:
            return index
        index += 1
    return len(text)


def parse_generics(text: str) -> list[Generic]:
    result: list[Generic] = []
    for part in split_top(text):
        part = part.strip()
        if not part or part.startswith("'"):
            continue
        part = re.sub(r"^const\s+", "", part)
        default = None
        if "=" in part:
            part, default_text = part.split("=", 1)
            default = parse_type(default_text)
        name, _, bounds = part.partition(":")
        result.append(Generic(name.strip(), bounds.strip(), default))
    return result


def generics_of(header: str, after: str) -> tuple[list[Generic], str]:
    """The `<...>` right after `after` in `header`, parsed, and the rest of the header."""
    index = header.find(after) + len(after)
    rest = header[index:].lstrip()
    if not rest.startswith("<"):
        return [], rest
    depth = 0
    for position, char in enumerate(rest):
        depth += {"<": 1, ">": -1}.get(char, 0)
        if depth == 0:
            return parse_generics(rest[1:position]), rest[position + 1:]
    return [], rest


def parse_function(header: str, public: bool) -> Function:
    name_match = re.search(r"\bfn\s+(\w+)", header)
    name = name_match.group(1) if name_match else "?"
    generics, rest = generics_of(header, f"fn {name}")
    params_start = rest.find("(")
    params_end = match_close(rest, params_start) if params_start >= 0 else 0
    params = rest[params_start + 1:params_end - 1] if params_start >= 0 else ""
    tail = rest[params_end:]
    where = ""
    returns = UNIT
    where_match = re.search(r"\bwhere\b", tail)
    if where_match:
        where = tail[where_match.end():]
        tail = tail[:where_match.start()]
    if "->" in tail:
        returns = parse_type(tail.split("->", 1)[1])
    for clause in split_top(where):
        if ":" in clause:
            param, bounds = clause.split(":", 1)
            for generic in generics:
                if generic.name == param.strip():
                    generic.bounds = (generic.bounds + " + " + bounds.strip()).strip(" +")
    return Function(name, generics, params, returns, where, public)


def parse_body_items(body: str, trait_body: bool) -> tuple[dict[str, Function], dict[str, Ty], dict[str, tuple[str, ...]]]:
    """The methods and the associated types of an impl or a trait body, and the own type parameters of each type."""
    methods: dict[str, Function] = {}
    assoc: dict[str, Ty] = {}
    params: dict[str, tuple[str, ...]] = {}
    index = 0
    while index < len(body):
        rest = body[index:]
        fn_match = re.match(r"\s*(#\[[^\]]*\]\s*)*(pub(\([^)]*\))?\s+)?((const|async|unsafe)\s+)*fn\s+\w+", rest)
        type_match = re.match(r"\s*type\s+(\w+)(<[^>]*>)?(\s*:[^=;]*)?\s*(=\s*([^;]*))?;", rest)
        if fn_match:
            end = header_end(body, index + fn_match.end())
            header = body[index:end]
            public = trait_body or "pub " in header.split("fn ")[0]
            function = parse_function(header, public)
            if end < len(body) and body[end] == "{":
                close = match_close(body, end)
                function.body = body[end + 1:close - 1]
                index = close
            else:
                index = end + 1
            methods[function.name] = function
            continue
        if type_match:
            params[type_match.group(1)] = tuple(re.findall(r"\w+", type_match.group(2) or ""))
            if type_match.group(5) is not None:
                assoc[type_match.group(1)] = parse_type(type_match.group(5))
            else:
                assoc.setdefault(type_match.group(1), Ty("?"))
            index += type_match.end()
            continue
        next_break = min([p for p in (body.find(";", index), body.find("{", index)) if p >= 0] or [len(body)])
        if next_break < len(body) and body[next_break] == "{":
            index = match_close(body, next_break)
        else:
            index = next_break + 1
    return methods, assoc, params


def parse_variants(body: str) -> list[Variant]:
    variants: list[Variant] = []
    for part in split_top(body):
        part = re.sub(r"#\[[^\]]*\]", "", part).strip()
        if not part:
            continue
        name_match = re.match(r"(\w+)\s*", part)
        if not name_match:
            continue
        name = name_match.group(1)
        rest = part[name_match.end():].strip()
        if rest.startswith("("):
            inner = rest[1:match_close(rest, 0) - 1]
            variants.append(Variant(name, [parse_type(p) for p in split_top(inner)], {}))
        elif rest.startswith("{"):
            inner = rest[1:match_close(rest, 0) - 1]
            variants.append(Variant(name, [], parse_fields(inner)))
        else:
            variants.append(Variant(name, [], {}))
    return variants


def parse_fields(body: str) -> dict[str, Ty]:
    fields: dict[str, Ty] = {}
    for part in split_top(body):
        part = re.sub(r"#\[[^\]]*\]", "", part).strip()
        match = re.match(r"(pub(\([^)]*\))?\s+)?(\w+)\s*:\s*(.*)$", part, re.S)
        if match and match.group(1) and not match.group(2):
            fields[match.group(3)] = parse_type(match.group(4))
        elif match and not match.group(1):
            fields.setdefault("(private) " + match.group(3), parse_type(match.group(4)))
    return fields


ITEM = re.compile(
    r"\s*(?P<attrs>(#\[[^\]]*\]\s*)*)(?P<vis>pub(\([^)]*\))?\s+)?"
    r"(?P<kind>macro_rules!|(struct|enum|trait|impl|type|mod|use|const|static|((const|async|unsafe)\s+)*fn)\b)"
)
INVOCATION = re.compile(r"\s*(?P<name>\w+)!\s*(?P<open>[({\[])")


@dataclass
class Module:
    path: str  # crate, crate::client, crate::blocking
    text: str
    public: bool
    parent: str
    globs: list[str]  # the module paths that a `pub use <path>::*;` of this module re-exports
    named: list[tuple[str, tuple[str, ...]]]  # the module path and the names of each `pub use <path>::{A, B};`


def collect_modules(file: Path, text: str, path: str, public: bool, parent: str, depth: int,
                    modules: list[Module]) -> None:
    """The module tree from one module body: `mod x;` (x.rs or x/mod.rs) and inline `mod x { ... }`."""
    if depth > MAX_MODULE_DEPTH:
        raise SystemExit(f"{file}: module depth above {MAX_MODULE_DEPTH}")
    module = Module(path, "", public, parent, [], [])
    modules.append(module)
    kept: list[str] = []
    index = 0
    directory = file.parent
    while index < len(text):
        mod = re.compile(r"(?P<attrs>(#\[[^\]]*\]\s*)*)(?P<vis>pub(\([^)]*\))?\s+)?mod\s+(?P<name>\w+)\s*(?P<end>[;{])")
        found = mod.search(text, index)
        if found is None:
            kept.append(text[index:])
            break
        line_start = text.rfind("\n", 0, found.start()) + 1
        if text[line_start:found.start()].strip():
            kept.append(text[index:found.end()])
            index = found.end()
            continue
        kept.append(text[index:found.start()])
        vis = found.group("vis") or ""
        child_public = bool(vis) and "(" not in vis
        name = found.group("name")
        if found.group("end") == "{":
            open_index = found.end() - 1
            close = match_close(text, open_index)
            collect_modules(file, text[open_index + 1:close - 1], f"{path}::{name}", child_public, path, depth + 1,
                            modules)
            index = close
        else:
            child = directory / f"{name}.rs" if file.name in ("lib.rs", "mod.rs") else directory / file.stem / f"{name}.rs"
            if not child.is_file():
                child = child.parent / name / "mod.rs"
            if child.is_file():
                collect_modules(child, strip_comments(child.read_text()), f"{path}::{name}", child_public, path,
                                depth + 1, modules)
            index = found.end()
    module.text = "".join(kept)
    for glob in re.finditer(r"(?m)^\s*pub\s+use\s+((?:crate|self|super)?(?:::)?(?:\w+::)*)\*\s*;", module.text):
        module.globs.append(module_path(glob.group(1).rstrip(":"), path, parent))
    for named in re.finditer(r"(?m)^\s*pub\s+use\s+((?:\w+::)+)\{([\w\s,]*)\}\s*;", module.text):
        names = tuple(name.strip() for name in named.group(2).split(",") if name.strip())
        module.named.append((module_path(named.group(1).rstrip(":"), path, parent), names))


def module_path(target: str, path: str, parent: str) -> str:
    """The path from the crate root of the module that a `use` in the module `path` names as `target`."""
    if target.startswith("crate"):
        return target
    if target == "super":
        return parent
    if target.startswith("self::"):
        return f"{path}::{target[6:]}"
    if target.startswith("super::"):
        return f"{parent}::{target[7:]}"
    return f"{path}::{target}"


def named_items(modules: list[Module], prefixes: dict[str, str]) -> dict[str, dict[str, str]]:
    """The named items that a public module re-exports, by their module, with the prefix where each is seen."""
    seen: dict[str, dict[str, str]] = {}
    for module in modules:
        prefix = prefixes.get(module.path)
        if prefix is None:
            continue
        for target, names in module.named:
            seen.setdefault(target, {}).update(dict.fromkeys(names, prefix))
    return seen


def module_prefixes(modules: list[Module]) -> dict[str, str]:
    """Where the public items of each module are seen: "" (the crate root), "blocking::", ...; a module that no
    public path reaches has no entry."""
    prefixes: dict[str, str] = {"crate": ""}
    by_path = {m.path: m for m in modules}
    for _ in range(MAX_MODULE_DEPTH * 2):
        changed = False
        for module in modules:
            if module.path in prefixes:
                continue
            parent_prefix = prefixes.get(module.parent)
            if module.public and parent_prefix is not None:
                prefixes[module.path] = parent_prefix + module.path.split("::")[-1] + "::"
                changed = True
        for module in modules:
            prefix = prefixes.get(module.path)
            if prefix is None:
                continue
            for glob in module.globs:
                if glob in by_path and glob not in prefixes:
                    prefixes[glob] = prefix
                    changed = True
        if not changed:
            break
    return prefixes


def read_items(crate: Crate, text: str, prefix: str, named: dict[str, str]) -> None:
    """The items of one module body (its child modules already cut out). `named`: the prefix of each type that another
    module re-exports by its name; `prefix` is the prefix of all other items."""
    index = 0
    while index < len(text):
        invocation = INVOCATION.match(text, index)
        item = ITEM.match(text, index)
        if item is None and invocation is not None and invocation.group("name") != "macro_rules":
            start = invocation.end() - 1
            end = match_close(text, start)
            crate.invocations.append((invocation.group("name"), text[start + 1:end - 1], prefix))
            index = end
            if index < len(text) and text[index] == ";":
                index += 1
            continue
        if item is None:
            next_index = text.find("\n", index + 1)
            if next_index < 0:
                break
            index = next_index
            continue
        kind = item.group("kind").split()[-1]
        if kind.startswith("macro_rules"):
            kind = "macro_rules!"
        vis = item.group("vis") or ""
        public = bool(vis) and "(" not in vis
        start = item.start("kind")
        if kind == "macro_rules!":
            name_match = re.match(r"macro_rules!\s*(\w+)\s*\{", text[start:])
            assert name_match is not None
            body_start = start + name_match.end() - 1
            end = match_close(text, body_start)
            body = text[body_start + 1:end - 1]
            arm = re.match(r"\s*\((.*?)\)\s*=>\s*\{", body, re.S)
            if arm:
                arm_end = match_close(body, arm.end() - 1)
                crate.macros[name_match.group(1)] = (arm.group(1), body[arm.end():arm_end - 1])
            index = end
            continue
        end = header_end(text, start)
        header = " ".join(text[start:end].split())
        body = ""
        if end < len(text) and text[end] == "{":
            close = match_close(text, end)
            body = text[end + 1:close - 1]
            index = close
        else:
            index = end + 1
        declared = re.match(r"(?:struct|enum|trait|type)\s+(\w+)", header)
        add_item(crate, kind, header, body, public, named.get(declared.group(1), prefix) if declared else prefix)


def add_item(crate: Crate, kind: str, header: str, body: str, public: bool, prefix: str) -> None:
    match kind:
        case "struct" | "enum" | "trait":
            name = re.match(rf"{kind}\s+(\w+)", header).group(1)
            generics, _ = generics_of(header, f"{kind} {name}")
            item = TypeItem(kind, name, generics, prefix, public=public, header=header)
            if kind == "struct":
                item.fields = parse_fields(body)
            elif kind == "enum":
                item.variants = parse_variants(body)
            else:
                item.methods, item.assoc, _ = parse_body_items(body, trait_body=True)
            if public:
                crate.types.setdefault(name, []).append(item)
        case "type":
            match = re.match(r"type\s+(\w+)", header)
            if match and "=" in header and public:
                name = match.group(1)
                generics, rest = generics_of(header, f"type {name}")
                target = parse_type(rest.split("=", 1)[1])
                crate.types.setdefault(name, []).append(TypeItem("alias", name, generics, prefix, target=target))
        case "impl":
            add_impl(crate, header, body, prefix)
        case "fn":
            if public:
                function = parse_function(header, True)
                if prefix == "":
                    crate.functions[function.name] = function
                else:
                    crate.module_functions.setdefault(prefix, {})[function.name] = function
        case _:
            pass


def add_impl(crate: Crate, header: str, body: str, prefix: str) -> None:
    generics, rest = generics_of(header, "impl")
    rest = rest.strip()
    where_match = re.search(r"\bwhere\b", rest)
    if where_match:
        rest = rest[:where_match.start()]
    trait = ""
    trait_args: tuple[Ty, ...] = ()
    parts = re.split(r"\s+for\s+", rest, maxsplit=1)
    if len(parts) == 2 and not parts[0].startswith("("):
        trait_ty = parse_type(parts[0])
        trait, trait_args = trait_ty.head, trait_ty.args
        self_ty = parse_type(parts[1])
    else:
        self_ty = parse_type(rest)
    methods, assoc, params = parse_body_items(body, trait_body=bool(trait))
    crate.impls.append(Impl(generics, trait, trait_args, self_ty, methods, assoc, params, prefix))


def expand_name_macros(crate: Crate) -> None:
    """Reads the impls of each `macro_rules!` whose matcher starts with `$name:ident`, once per invocation; the
    module of the invocation gives the prefix."""
    for name, (matcher, body) in crate.macros.items():
        if not re.match(r"\s*\$name:ident", matcher):
            continue
        for macro, args, prefix in crate.invocations:
            if macro != name:
                continue
            first = re.match(r"\s*(\w+)", args)
            if not first:
                continue
            text = body.replace("$name", first.group(1))
            parameters = re.match(r"\s*\w+\s*<([^<>]*)>", args)
            if parameters and "<$($param:ident),+>" in matcher.replace(" ", ""):
                text = text.replace("$($param),+", parameters.group(1))
            index = 0
            while True:
                impl = re.search(r"\bimpl\b", text[index:])
                if impl is None:
                    break
                start = index + impl.start()
                end = header_end(text, start)
                if end >= len(text) or text[end] != "{":
                    break
                close = match_close(text, end)
                header = " ".join(text[start:end].split())
                if "$" not in header.split(" for ")[-1]:
                    add_impl(crate, header, text[end + 1:close - 1], prefix)
                index = close


def read_crate(crate_dir: Path) -> Crate:
    """The public items of the crate at `crate_dir` (the folder with Cargo.toml and src/lib.rs)."""
    root = crate_dir / "src" / "lib.rs"
    modules: list[Module] = []
    collect_modules(root, strip_comments(root.read_text()), "crate", True, "", 0, modules)
    prefixes = module_prefixes(modules)
    named = named_items(modules, prefixes)
    crate = Crate()
    for module in modules:
        prefix = prefixes.get(module.path)
        # A module that no public path reaches still holds impls of public types and macros.
        read_items(crate, module.text, prefix if prefix is not None else "<private>", named.get(module.path, {}))
    for name, items in list(crate.types.items()):
        crate.types[name] = [item for item in items if item.module != "<private>"]
        if not crate.types[name]:
            del crate.types[name]
    expand_name_macros(crate)
    return crate
