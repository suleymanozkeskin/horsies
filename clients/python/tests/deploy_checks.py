"""The checks of the files in `deploy/` against the metric catalog (`core/telemetry/src/telemetry/catalog_snapshot.txt`).

A query is a PromQL text. A check names every series, every label and every label value of a query that the catalog
does not hold. A check reads text only: it does not run a query.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Final

REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[3]
CATALOG_SNAPSHOT: Final[Path] = REPOSITORY_ROOT / 'core/telemetry/src/telemetry/catalog_snapshot.txt'
DEPLOY_ROOT: Final[Path] = REPOSITORY_ROOT / 'deploy'
SCRAPE_LABELS: Final[frozenset[str]] = frozenset({'job', 'instance'})
_HISTOGRAM_SUFFIXES: Final[tuple[str, ...]] = ('_bucket', '_sum', '_count')

_NAME = re.compile(r'\bperennial_[a-z0-9_]+')
_GROUPING = re.compile(r'\b(?:by|without)\s*\(([^)]*)\)')
_MATCHER = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)\s*(=~|!~|!=|=)\s*"((?:[^"\\]|\\.)*)"')
_LEGEND_LABEL = re.compile(r'\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}')
_ANNOTATION_LABEL = re.compile(r'\$labels\.([A-Za-z_][A-Za-z0-9_]*)')
_QUOTED = re.compile(r'"((?:[^"\\]|\\.)*)"')
_LITERAL_ALTERNATION = re.compile(r'^[A-Za-z0-9_()./-]*(\|[A-Za-z0-9_()./-]*)*$')


@dataclass(frozen=True)
class ClosedValues:
    """A label that takes only the values that the catalog lists."""

    values: frozenset[str]


@dataclass(frozen=True)
class DeclaredNames:
    """A label whose values are names that the app declares (or the one value of the process): any text."""


type LabelValues = ClosedValues | DeclaredNames


@dataclass(frozen=True)
class Series:
    """One Prometheus series name of the catalog and its labels."""

    name: str
    labels: dict[str, LabelValues]


@dataclass(frozen=True)
class Selector:
    """A series name in a query with the matchers of its braces: `(label, operator, value)`."""

    name: str
    matchers: tuple[tuple[str, str, str], ...]


def _label_values(text: str) -> LabelValues:
    if not text.startswith('"'):
        return DeclaredNames()
    return ClosedValues(frozenset(_QUOTED.findall(text)))


def _parse_label_line(line: str) -> tuple[str, LabelValues]:
    head, _, values = line.strip()[len('label ') :].partition(': ')
    name = head.split(' ', 1)[0]
    return name, _label_values(values)


def load_catalog(path: Path = CATALOG_SNAPSHOT) -> dict[str, Series]:
    """The series of the catalog by Prometheus name. A histogram gives its `_bucket`, `_sum` and `_count` series."""
    series: dict[str, Series] = {}
    prometheus_name = ''
    kind = ''
    labels: dict[str, LabelValues] = {}

    def close() -> None:
        if not prometheus_name:
            return
        if kind == 'histogram':
            for suffix in _HISTOGRAM_SUFFIXES:
                with_le = {**labels, 'le': DeclaredNames()} if suffix == '_bucket' else dict(labels)
                series[prometheus_name + suffix] = Series(prometheus_name + suffix, with_le)
        else:
            series[prometheus_name] = Series(prometheus_name, dict(labels))

    for line in path.read_text().splitlines():
        if not line.startswith(' '):
            close()
            prometheus_name, kind, labels = '', '', {}
        elif line.startswith('  prometheus: '):
            prometheus_name = line[len('  prometheus: ') :].strip()
        elif line.startswith('  kind: '):
            kind = line[len('  kind: ') :].strip()
        elif line.startswith('  label '):
            label, values = _parse_label_line(line)
            labels[label] = values
    close()
    return series


def names_in(query: str) -> list[str]:
    """Every `perennial_*` name of a query, in order of appearance."""
    return _NAME.findall(query)


def selectors_in(query: str) -> list[Selector]:
    """Every series name of a query with the matchers of the braces that follow it (none when no braces follow)."""
    found: list[Selector] = []
    for match in _NAME.finditer(query):
        rest = query[match.end() :]
        if not rest.startswith('{'):
            found.append(Selector(match.group(0), ()))
            continue
        body = rest[1 : _end_of_braces(rest)]
        found.append(Selector(match.group(0), tuple(_MATCHER.findall(body))))
    return found


def _end_of_braces(text: str) -> int:
    inside_quotes = False
    for at, char in enumerate(text):
        if char == '"' and (at == 0 or text[at - 1] != '\\'):
            inside_quotes = not inside_quotes
        elif char == '}' and not inside_quotes:
            return at
    return len(text)


def grouping_labels_in(query: str) -> list[str]:
    """The labels of every `by (...)` and `without (...)` clause of a query."""
    labels: list[str] = []
    for clause in _GROUPING.findall(query):
        labels.extend(part.strip() for part in clause.split(',') if part.strip())
    return labels


def labels_of_query(query: str, catalog: dict[str, Series]) -> set[str]:
    """The labels of every series that a query names, with the scrape labels."""
    labels: set[str] = set(SCRAPE_LABELS)
    for name in names_in(query):
        if name in catalog:
            labels.update(catalog[name].labels)
    return labels


def _matcher_problems(selector: Selector, series: Series) -> list[str]:
    problems: list[str] = []
    for label, operator, value in selector.matchers:
        if label in SCRAPE_LABELS:
            continue
        values = series.labels.get(label)
        if values is None:
            problems.append(f'{selector.name}: {label} is not a label of the series')
            continue
        if value.startswith('$') or isinstance(values, DeclaredNames):
            continue
        problems.extend(_value_problems(selector.name, label, operator, value, values))
    return problems


def _value_problems(name: str, label: str, operator: str, value: str, values: ClosedValues) -> list[str]:
    if operator in ('=~', '!~'):
        if not _LITERAL_ALTERNATION.match(value):
            return [f'{name}: {label}{operator}"{value}" is not a list of values']
        listed = value.split('|')
    else:
        listed = [value]
    return [f'{name}: {label} has no value {item!r}' for item in listed if item not in values.values]


def query_problems(query: str, catalog: dict[str, Series]) -> list[str]:
    """What a query names that the catalog does not hold: a series, a label of a series, a value of a label (a value
    list in a regex is checked item by item), and a grouping label that no series of the query has."""
    problems: list[str] = []
    for selector in selectors_in(query):
        series = catalog.get(selector.name)
        if series is None:
            problems.append(f'{selector.name}: not a series of the catalog')
            continue
        problems.extend(_matcher_problems(selector, series))
    available = labels_of_query(query, catalog)
    problems.extend(f'by/without {label}: not a label of a series of the query' for label in grouping_labels_in(query) if label not in available)
    return problems


def legend_problems(legend: str, query: str, catalog: dict[str, Series]) -> list[str]:
    """The `{{label}}` names of a legend that no series of its query has."""
    available = labels_of_query(query, catalog)
    return [f'legend {{{{{label}}}}}: not a label of the query' for label in _LEGEND_LABEL.findall(legend) if label not in available]


def annotation_problems(annotation: str, query: str, catalog: dict[str, Series]) -> list[str]:
    """The `$labels.name` references of an alert annotation that no series of its expression has."""
    available = labels_of_query(query, catalog)
    return [f'annotation $labels.{label}: not a label of the expression' for label in _ANNOTATION_LABEL.findall(annotation) if label not in available]
