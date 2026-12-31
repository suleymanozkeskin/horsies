# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The dashboard, the alert rules and the promtool cases of `deploy/` against the metric catalog: every series, label,
label value, legend, variable and annotation that a query names is in the catalog, every promtool input series and
expected alert label holds values of the catalog, and every alert has a case that fires and a case that stays quiet.

The core test `deploy_names_tests.rs` checks the names and the labels and leaves the values to these tests.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
import yaml

from tests.deploy_checks import (
    DEPLOY_ROOT,
    ClosedValues,
    annotation_problems,
    legend_problems,
    grouping_labels_in,
    load_catalog,
    names_in,
    query_problems,
)

CATALOG = load_catalog()
DASHBOARD: dict[str, Any] = json.loads((DEPLOY_ROOT / 'grafana' / 'perennial-dashboard.json').read_text())  # SAFETY: the file is parsed JSON or YAML: a mapping with text keys and values of different types, read by key
ALERTS: dict[str, Any] = yaml.safe_load((DEPLOY_ROOT / 'prometheus' / 'perennial-alerts.yaml').read_text())  # SAFETY: the file is parsed JSON or YAML: a mapping with text keys and values of different types, read by key
PROMTOOL: dict[str, Any] = yaml.safe_load((DEPLOY_ROOT / 'prometheus' / 'perennial-alerts.test.yaml').read_text())  # SAFETY: the file is parsed JSON or YAML: a mapping with text keys and values of different types, read by key

ALERT_NAMES = (
    'PerennialOldestWaitingTaskTooOld',
    'PerennialOldestWaitingWakeUpTooOld',
    'PerennialClaimLatencyHigh',
    'PerennialTaskFailureRatioHigh',
    'PerennialNoLiveWorker',
    'PerennialWorkerDeclaredDead',
    'PerennialUnservedClass',
    'PerennialEventsDropped',
    'PerennialTelemetryDown',
    'PerennialFleetSeriesAbsent',
    'PerennialFleetQueryFailed',
    'PerennialWorkflowRunQuarantined',
    'PerennialScheduleFireRefused',
    'PerennialScheduleFireDeferred',
    'PerennialHeldCallRefused',
    'PerennialHeldEndsRefused',
    'PerennialReaperPassFailing',
    'PerennialPinnedRangesHigh',
    'PerennialBeginsRefused',
    'PerennialRunsWaitForPartition',
    'PerennialChildrenCrashLoop',
    'PerennialTaskRunsAlone',
    'PerennialFeedSequencerStalled',
    'PerennialSeriesDropped',
    'PerennialWorkerBeatsFailing',
    'PerennialListenerStopped',
)
DATASOURCE = {'type': 'prometheus', 'uid': '${datasource}'}


def _targets() -> list[tuple[int, dict[str, Any]]]:  # SAFETY: the file is parsed JSON or YAML: a mapping with text keys and values of different types, read by key
    return [(panel['id'], target) for panel in DASHBOARD['panels'] for target in panel.get('targets', [])]


def _rules() -> list[dict[str, Any]]:  # SAFETY: the file is parsed JSON or YAML: a mapping with text keys and values of different types, read by key
    return [rule for group in ALERTS['groups'] for rule in group['rules']]


# --- the dashboard -----------------------------------------------------------------------------------------------


def test_every_dashboard_query_names_catalog_series_labels_and_values() -> None:
    queries = _targets()
    assert queries, 'the dashboard has queries'
    problems = [(panel, problem) for panel, target in queries for problem in query_problems(target['expr'], CATALOG)]
    assert problems == []


def test_every_dashboard_legend_names_a_label_of_its_query() -> None:
    legends = [(panel, target) for panel, target in _targets() if target.get('legendFormat') not in (None, '', '__auto')]
    assert legends, 'the dashboard has legends'
    problems = [
        (panel, problem)
        for panel, target in legends
        for problem in legend_problems(target['legendFormat'], target['expr'], CATALOG)
    ]
    assert problems == []


def test_every_dashboard_variable_names_a_catalog_series_and_its_label_and_the_labels_are_queue_and_task() -> None:
    queried = [variable for variable in DASHBOARD['templating']['list'] if variable['type'] == 'query']
    labels: list[str] = []
    for variable in queried:
        text = variable['query']
        assert text.startswith('label_values(') and text.endswith(')'), text
        name, label = (part.strip() for part in text[len('label_values(') : -1].split(','))
        assert name in CATALOG, f'{name} is not a series of the catalog'
        assert label in CATALOG[name].labels, f'{label} is not a label of {name}'
        assert variable['definition'] == text
        labels.append(label)
    assert labels == ['queue', 'task']


def test_the_dashboard_has_the_pinned_schema_version_the_uid_unique_panel_ids_and_the_datasource_variable() -> None:
    panels = DASHBOARD['panels']
    ids = [panel['id'] for panel in panels]
    queried = [panel for panel in panels if panel.get('targets')]
    assert DASHBOARD['schemaVersion'] == 42
    assert DASHBOARD['uid'] == 'perennial-overview'
    assert len(ids) == len(set(ids))
    assert queried
    assert [panel['id'] for panel in queried if panel.get('datasource') != DATASOURCE] == []
    assert [
        panel['id'] for panel in queried for target in panel['targets'] if target.get('datasource', DATASOURCE) != DATASOURCE
    ] == []


# --- the alert rules and their promtool cases -------------------------------------------------------------------


def test_every_alert_expression_names_catalog_series_labels_and_values_and_the_alerts_are_the_named_set() -> None:
    rules = _rules()
    problems = [(rule['alert'], problem) for rule in rules for problem in query_problems(rule['expr'], CATALOG)]
    assert [rule['alert'] for rule in rules] == list(ALERT_NAMES)
    assert problems == []


def test_every_alert_annotation_names_a_label_of_its_expression() -> None:
    problems = [
        (rule['alert'], key, problem)
        for rule in _rules()
        for key, text in rule['annotations'].items()
        for problem in annotation_problems(text, rule['expr'], CATALOG)
    ]
    assert problems == []


def _cases_of(alert: str) -> tuple[int, int]:
    """`(cases that fire, cases that stay quiet)` of one alert in the promtool file. A check with alerts listed
    fires. A check with no alert listed stays quiet, and so does a case whose name says it stays quiet (the file header:
    "a series or a case that stays quiet": the case holds a series that must not alert)."""
    firing = quiet = 0
    for case in PROMTOOL['tests']:
        for check in case.get('alert_rule_test', []):
            if check['alertname'] != alert:
                continue
            if check['exp_alerts']:
                firing += 1
                quiet += 1 if 'quiet' in case['name'] else 0
            else:
                quiet += 1
    return firing, quiet


def test_every_alert_has_a_promtool_case_that_fires_and_one_that_stays_quiet() -> None:
    lacking = {alert: _cases_of(alert) for alert in ALERT_NAMES if min(_cases_of(alert)) == 0}
    assert lacking == {}


def test_every_alert_of_the_promtool_file_is_a_rule_of_the_alert_file() -> None:
    tested = {check['alertname'] for case in PROMTOOL['tests'] for check in case.get('alert_rule_test', [])}
    assert tested <= set(ALERT_NAMES)


def test_every_promtool_input_series_names_catalog_series_labels_and_values() -> None:
    inputs = [(case['name'], series['series']) for case in PROMTOOL['tests'] for series in case['input_series']]
    assert inputs, 'the promtool file has input series'
    problems = [(case, problem) for case, series in inputs for problem in query_problems(series, CATALOG)]
    assert problems == []


def _expected_label_problems(expression: str, labels: dict[str, str]) -> list[str]:
    """The expected alert labels whose value the closed set of that label refuses, for each catalog series of the
    alert expression. A rule label (`severity`), a scrape label and a label with declared names are not checked."""
    problems: list[str] = []
    for name in names_in(expression):
        series = CATALOG.get(name)
        if series is None:
            continue
        for label, value in labels.items():
            values = series.labels.get(label)
            if isinstance(values, ClosedValues) and str(value) not in values.values:
                problems.append(f'{name}: {label} has no value {value!r}')
    return problems


def test_every_expected_alert_label_of_the_promtool_file_holds_a_catalog_value() -> None:
    expressions = {rule['alert']: rule['expr'] for rule in _rules()}
    expected = [
        (check['alertname'], alert.get('exp_labels', {}))
        for case in PROMTOOL['tests']
        for check in case.get('alert_rule_test', [])
        for alert in check['exp_alerts']
    ]
    assert expected, 'the promtool file has expected alerts'
    problems = [
        (alert, problem) for alert, labels in expected for problem in _expected_label_problems(expressions[alert], labels)
    ]
    assert problems == []


def test_the_expected_label_check_refuses_a_value_outside_the_catalog_and_skips_rule_and_scrape_labels() -> None:
    expression = 'sum by (schedule, cause) (increase(perennial_schedule_fires_refused_total[10m])) > 0'
    accepted = {'severity': 'warning', 'instance': 'worker-1:9464', 'schedule': 'nightly', 'cause': 'RUN_LIMIT_FULL'}
    refused = {**accepted, 'cause': 'TARGET_NOT_REGISTERED'}
    assert _expected_label_problems(expression, accepted) == []
    assert _expected_label_problems(expression, refused) == [
        "perennial_schedule_fires_refused_total: cause has no value 'TARGET_NOT_REGISTERED'"
    ]


# --- the check itself --------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('query', 'expected'),
    [
        pytest.param('perennial_no_such_series', 'not a series of the catalog', id='unknown-series'),
        pytest.param(
            'perennial_task_attempts_total{outcome="DONE"}', "outcome has no value 'DONE'", id='value-not-in-the-catalog'
        ),
        pytest.param(
            'perennial_task_attempts_total{queue="reports"}', 'queue is not a label of the series', id='label-the-series-lacks'
        ),
        pytest.param(
            'perennial_task_attempts_total{outcome=~"FAILED|.*"}', 'is not a list of values', id='regex-that-is-no-value-list'
        ),
        pytest.param(
            'sum by (queue) (perennial_task_attempts_total)', 'by/without queue: not a label', id='grouping-label-of-no-series'
        ),
        pytest.param(
            'perennial_task_attempts_total{outcome=~"FAILED|DONE"}', "outcome has no value 'DONE'", id='bad-value-in-a-list'
        ),
        pytest.param(
            'perennial_recovery_pass_failures_total{job="perennial-worker", instance="worker-1:9464", step="lost_attempts"}',
            "step has no value 'lost_attempts'",
            id='promtool-input-series-value-not-in-the-catalog',
        ),
    ],
)
def test_the_check_refuses_a_query_that_names_a_series_a_value_a_label_or_a_regex_outside_the_catalog(
    query: str, expected: str
) -> None:
    problems = query_problems(query, CATALOG)
    assert len(problems) == 1 and expected in problems[0], problems


def test_the_check_accepts_the_values_of_the_catalog_a_declared_name_a_variable_and_the_scrape_labels() -> None:
    query = (
        'sum by (task, instance) (rate(perennial_task_attempts_total{outcome=~"FAILED|WORKER_FAILURE", '
        'task="send_email", queue=~"$queue", job="perennial-worker"}[10m]))'
    )
    assert names_in(query) == ['perennial_task_attempts_total']
    problems = query_problems(query, CATALOG)
    assert [problem for problem in problems if 'queue' not in problem] == []


def test_the_check_refuses_a_legend_and_an_annotation_that_name_a_label_that_the_query_lacks() -> None:
    query = 'max by (queue, execution) (perennial_queue_oldest_waiting_age_seconds)'
    assert legend_problems('{{queue}} {{execution}}', query, CATALOG) == []
    assert len(legend_problems('{{queue}} {{task}}', query, CATALOG)) == 1
    assert annotation_problems('{{ $labels.queue }}', query, CATALOG) == []
    assert len(annotation_problems('{{ $labels.task }}', query, CATALOG)) == 1


def test_the_labels_of_by_and_without_clauses_are_the_grouping_labels_of_a_query() -> None:
    query = 'sum by (a, b) (x) / max without (c) (y) + sum by (d) (z)'
    assert grouping_labels_in(query) == ['a', 'b', 'c', 'd']


def test_the_otel_collector_kubernetes_receiver_has_no_worker_scrape_job() -> None:
    collector = yaml.safe_load((DEPLOY_ROOT / 'otel-collector' / 'collector.yaml').read_text())
    receiver = collector['receivers']['prometheus/kubernetes']['config']
    assert [job['job_name'] for job in receiver['scrape_configs']] == ['perennial-fleet']
