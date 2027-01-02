#!/usr/bin/env python3
"""Write the seed corpora of the core fuzz targets from the existing test
vectors and fixtures.

Usage: python3 seed_corpora.py

The script reads only files inside the core folder. It is deterministic: the
same inputs give the same corpus files.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CORPUS = ROOT / "fuzz" / "corpus"
FIXTURES = ROOT / "tests" / "fixtures"


def write(target: str, name: str, data: bytes) -> None:
    folder = CORPUS / target
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_bytes(data)


def write_text(target: str, name: str, text: str) -> None:
    write(target, name, text.encode("utf-8"))


def frame_bytes(meta: bytes, body: bytes = b"") -> bytes:
    """The two-byte length prefix, metadata and body that the frame targets read."""
    return len(meta).to_bytes(2, "big") + meta + body


def framed_wire(meta: bytes, body: bytes = b"") -> bytes:
    """A full frame header, metadata and body as the frame stream target reads."""
    return len(meta).to_bytes(4, "big") + len(body).to_bytes(8, "big") + meta + body


def split_wire_frame(raw: bytes) -> tuple[bytes, bytes]:
    meta_len = int.from_bytes(raw[:4], "big")
    body_len = int.from_bytes(raw[4:12], "big")
    meta = raw[12 : 12 + meta_len]
    body = raw[12 + meta_len : 12 + meta_len + body_len]
    return meta, body


def python_frame_vectors() -> dict[str, bytes]:
    source = (ROOT / "worker/src/worker/executor/protocol/tests/python_vectors.rs").read_text()
    frames: dict[str, bytes] = {}
    for match in re.finditer(r"const (PY_[A-Z0-9_]+): &str = (.*?);", source, re.S):
        name, value = match.groups()
        pieces = re.findall(r'"([0-9a-fA-F]*)"', value)
        frames[name] = bytes.fromhex("".join(pieces))
    return frames


def seed_schedule_patterns() -> None:
    fixture = json.loads((FIXTURES / "schedule_pattern/pattern_texts.json").read_text())
    for index, pattern in enumerate(fixture["patterns"]):
        write_text("cron", f"fixture_{index:02d}_{pattern['name']}", pattern["text"])
    extra = [
        "* * * * *",
        "*/15 9-17 * * mon-fri",
        "0 0 1 1 *",
        "15 */4 * * *",
        "0 12 * * 0",
        "0 12 13 * 5",
        "*/0 * * * *",
        "0-59/60 * * * *",
        "60 * * * *",
        "0 24 * * *",
        "0 0 30 2 *",
        "0 0 29 2 *",
        "0 0 31 4 *",
        "0 0 1,15 * *",
        "0-5 0-5 1-15 jan-mar mon-fri",
        "5-5/1 * * * *",
        "5/2 * * * *",
        "* * * * 7",
        "* * * * mon,mon",
        "{\"kind\":\"interval\",\"every\":\"PT0S\"}",
        "{\"kind\":\"interval\",\"every\":\"PT1.5S\"}",
        "{\"kind\":\"interval\",\"every\":\"P1Y\"}",
        "{\"kind\":\"daily\",\"time\":\"09:00:00\"}",
        "{\"kind\":\"daily\",\"time\":\"09:00:00.5\"}",
        "{\"kind\":\"cron\",\"minute\":[{\"kind\":\"step\",\"step\":4294967295}],\"hour\":[{\"kind\":\"every\"}],\"month\":[{\"kind\":\"every\"}],\"day\":{\"kind\":\"every_day\"}}",
        "{\"kind\":\"cron\",\"minute\":[{\"kind\":\"range\",\"start\":-9223372036854775808,\"end\":9223372036854775807,\"step\":4294967295}],\"hour\":[{\"kind\":\"every\"}],\"month\":[{\"kind\":\"every\"}],\"day\":{\"kind\":\"every_day\"}}",
        "{\"kind\":\"cron\",\"minute\":[{\"kind\":\"values\",\"values\":[0]}],\"hour\":[{\"kind\":\"values\",\"values\":[0]}],\"month\":[{\"kind\":\"enum_values\",\"values\":[\"january\"]}],\"day\":{\"kind\":\"by_month_day\",\"day_of_month\":[{\"kind\":\"values\",\"values\":[1]}]}}",
    ]
    for index, text in enumerate(extra):
        write_text("cron", f"vector_{index:02d}", text)


def seed_stored_forms() -> None:
    texts: list[tuple[str, str]] = []
    for path in sorted((FIXTURES / "stored_forms").glob("*.json")):
        document = json.loads(path.read_text())
        form = path.stem
        for index, vector in enumerate(document.get("vectors", [])):
            if isinstance(vector.get("text"), str):
                texts.append((f"{form}_vector_{index:03d}", vector["text"]))
        for index, vector in enumerate(document.get("refused_texts", [])):
            if isinstance(vector.get("text"), str):
                texts.append((f"{form}_refused_{index:03d}", vector["text"]))
        for index, vector in enumerate(document.get("typed_refused_texts", [])):
            if isinstance(vector.get("text"), str):
                texts.append((f"{form}_typed_{index:03d}", vector["text"]))
        if "stored_data" in document:
            texts.append((f"{form}_stored_data", json.dumps(document["stored_data"], separators=(",", ":"))))
    for name, text in texts:
        encoded = text.encode("utf-8")
        for selector, suffix in ((0, "json"), (1, "error"), (2, "summary")):
            write("stored_form", f"{name}_{suffix}.bin", bytes([selector]) + encoded)

    event_fixture = json.loads((FIXTURES / "event_wire/vectors.json").read_text())
    for index, vector in enumerate(event_fixture["vectors"]):
        wire = json.dumps(vector["wire"], separators=(",", ":"), ensure_ascii=False)
        write_text("stored_form", f"event_vector_{index:03d}_wire.bin", "\x05" + wire)

    extra_texts = [
        "{}",
        "[]",
        "null",
        "\"\"",
        "-0",
        "1e400",
        "NaN",
        "Infinity",
        "{\"value\":1,\"value\":2}",
        "{\"error_code\":\"MY_CODE\",\"data\":{\"a\":1},\"message\":\"m\",\"exception\":null}",
        "{\"error_code\":{\"__builtin_task_code__\":\"TASK_FAILED\"},\"data\":null,\"exception\":null,\"message\":\"failed\"}",
        "{\"status\":\"COMPLETED\",\"output\":null,\"total_nodes\":1,\"completed_nodes\":1,\"failed_nodes\":0,\"skipped_nodes\":0,\"error_summary\":null}",
        "{\"status\":\"COMPLETED\",\"output\":{\"n\":340282366920938463463374607431768211455},\"total_nodes\":1,\"completed_nodes\":1,\"failed_nodes\":0,\"skipped_nodes\":0,\"error_summary\":null}",
        "tr_",
        "wr_",
        "ou_",
        "ou_A",
        "ou_AA",
        "ou_AAA",
        "ou_AAAA",
    ]
    for index, text in enumerate(extra_texts):
        encoded = text.encode("utf-8")
        for selector in range(10):
            write("stored_form", f"extra_{index:02d}_reader_{selector}.bin", bytes([selector]) + encoded)


def seed_frames() -> None:
    child = {
        "ready": (b'{"kind":"ready","protocol":22,"pid":4242,"rss_mb":27.25}', b""),
        "ready_bad_protocol": (b'{"kind":"ready","protocol":4,"pid":4242,"rss_mb":27.25}', b""),
        "boot_failed": (
            b'{"kind":"boot_failed","cause":{"kind":"resource_shortage","errno":"EMFILE"},"error_name":"OSError","detail":"[Errno 24] Too many open files"}',
            b"",
        ),
        "left_work_ended": (
            b'{"kind":"left_work_ended","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000001","end":"cancelled","rss_mb":41.5}',
            b"",
        ),
        "left_work_stuck": (
            b'{"kind":"left_work_stuck","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000001","still":{"count":12,"names":["job_0","job_1","job_2","job_3","job_4","job_5","job_6","job_7","job_8","job_9"]}}',
            b"",
        ),
        "deadline_fired": (
            b'{"kind":"deadline_fired","dispatch":7,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000002"}',
            b"",
        ),
        "run_stuck": (
            b'{"kind":"run_stuck","dispatch":3,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000003","tasks":2,"executor_items":1,"names":["main","helper"]}',
            b"",
        ),
        "loop_blocked": (
            b'{"kind":"loop_blocked","culprit":{"kind":"run","dispatch":4,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000004"},"blocked_micros":5012000,"where":"app.py:12 in spin"}',
            b"",
        ),
        "loop_blocked_unknown": (
            b'{"kind":"loop_blocked","culprit":{"kind":"unknown"},"blocked_micros":0,"where":""}',
            b"",
        ),
        "handler_stats": (b'{"kind":"handler_stats","handlers":[],"rss_mb":null}', b""),
        "result_worker_failure": (
            b'{"kind":"result","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","end":{"kind":"worker_failure","detail":"core stopped"},"started_at":{"kind":"not_reported"},"rss_mb":null,"task_loop":{"kind":"none"},"child":"ends_itself"}',
            b"",
        ),
        "body_returned": (
            b'{"kind":"body_returned","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","returned":{"kind":"result"},"started_at":"2026-11-16T09:30:01.250Z","left":{"count":1,"names":["poll"]}}',
            b'{"ok":null}',
        ),
        "leftover_cancel": (
            b'{"kind":"leftover_cancel","dispatch":2,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","returned":{"kind":"result"},"started_at":"2026-11-16T09:30:01.250Z"}',
            b'{"ok":null}',
        ),
        "leftover_stuck": (
            b'{"kind":"leftover_stuck","dispatch":2,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","tasks":0,"executor_items":2,"names":[],"returned":{"kind":"worker_failure","detail":"x"},"started_at":"2026-11-16T09:30:01.250Z"}',
            b"",
        ),
        "notice_events": (b'{"kind":"notice_events","count":1}', b"\x00"),
        "unknown_kind": (b'{"kind":"dance"}', b""),
        "not_json": (b"{", b""),
    }
    for name, (meta, body) in child.items():
        write("child_frame", f"{name}.bin", frame_bytes(meta, body))
        write("frame_stream", f"child_{name}.bin", framed_wire(meta, body))

    parent = {
        "stop": (b'{"kind":"stop"}', b""),
        "events": (b'{"kind":"events"}', b'[["FeedNotice"]]'),
        "cancel_run_isolated": (
            b'{"kind":"cancel_run","target":{"kind":"isolated","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000001"},"cause":"operator"}',
            b"",
        ),
        "cancel_run_missing_cause": (
            b'{"kind":"cancel_run","target":{"kind":"isolated","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000001"}}',
            b"",
        ),
        "init_host": (
            b'{"kind":"init","protocol":26,"program":{"kind":"host"},"log_level":"info","database":{"database_url":"postgresql://u@h/db","connection":{"tcp_keepalives":{"kind":"on","idle_seconds":30,"interval_seconds":10,"probes":3},"tcp_user_timeout":{"kind":"after","microseconds":30000000},"pool_idle_close":{"kind":"after","microseconds":600000000},"server_sessions":{"kind":"kept"},"statement_log":"off"}},"process_name":"perennial-child","child_kind":{"kind":"isolated","pool":{"min_size":0,"max_size":1,"check":true}},"start_hook":{"kind":"no_start_hook"},"stored_value_limit_bytes":1048576,"sends_and_starts":"allowed","notice_forwarding":"not_forwarded","ended_spans":{"kind":"no_spans"},"served_app":{"kind":"no_client"}}',
            b"",
        ),
        "run_isolated": (
            b'{"kind":"run","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","task_name":"app.tasks.add","queue_name":"default","attempt":1,"max_retries":0,"worker_id":1,"claim_generation":7,"begun_at":"2026-11-16T09:30:00.123456Z","retention_class_id":1,"tree_root":"00000000-0000-0000-0000-000000007007","operation_chain_root":"00000000-0000-0000-0000-000000007008","origin":1,"workflow":{"kind":"not_in_workflow"},"lineage":{"rerun_epoch":null,"origin":{"kind":"sent_by_caller"},"root_origin":{"kind":"sent_by_caller"}},"work":{"kind":"run","cancel_grace_micros":5000000},"trace":{"kind":"no_carrier"},"run_lease":{"kind":"not_enforced"}}',
            b'{"a":1,"b":2}',
        ),
        "shared_run_task": (
            b'{"kind":"shared_run","dispatch":9,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","task_name":"app.tasks.fetch","queue_name":"default","attempt":1,"max_retries":0,"worker_id":1,"claim_generation":7,"begun_at":"2026-11-16T09:30:00Z","retention_class_id":1,"tree_root":"00000000-0000-0000-0000-000000007007","operation_chain_root":"00000000-0000-0000-0000-000000007007","origin":1,"workflow":{"kind":"not_in_workflow"},"lineage":{"rerun_epoch":null,"origin":{"kind":"sent_by_caller"},"root_origin":{"kind":"sent_by_caller"}},"work":{"kind":"task","timeout_micros":30000000,"cancel_grace_micros":1000000},"trace":{"kind":"no_carrier"},"run_lease":{"kind":"not_enforced"}}',
            b"{}",
        ),
        "attempt_reply": (
            b'{"kind":"attempt_reply","call_id":4,"reply":{"kind":"answered","meta_bytes":13}}',
            b"",
        ),
        "unknown_kind": (b'{"kind":"ready","protocol":22,"pid":1}', b""),
    }
    for name, (meta, body) in parent.items():
        write("parent_frame", f"{name}.bin", frame_bytes(meta, body))
        write("frame_stream", f"parent_{name}.bin", framed_wire(meta, body))

    preload = {
        "preload_ready": (b'{"kind":"preload_ready","pid":4242}', b""),
        "child_forked": (b'{"kind":"child_forked","pid":4243}', b""),
        "fork_failed": (b'{"kind":"fork_failed","reason":"fork: EAGAIN"}', b""),
        "preload_refused": (b'{"kind":"preload_refused","reason":"threads running: 2"}', b""),
    }
    for name, (meta, body) in preload.items():
        write("preload_frame", f"{name}.bin", frame_bytes(meta, body))

    for name, raw in python_frame_vectors().items():
        meta, body = split_wire_frame(raw)
        if name == "PY_STOP":
            write("parent_frame", f"{name.lower()}.bin", frame_bytes(meta, body))
            write("frame_stream", f"{name.lower()}.bin", raw)
        elif name in {"PY_PRELOAD_READY", "PY_CHILD_FORKED", "PY_FORK_FAILED", "PY_PRELOAD_REFUSED"}:
            write("preload_frame", f"{name.lower()}.bin", frame_bytes(meta, body))
        elif name == "PY_V1_INIT":
            write("parent_frame", f"{name.lower()}.bin", frame_bytes(meta, body))
            write("frame_stream", f"{name.lower()}.bin", raw)
        else:
            write("child_frame", f"{name.lower()}.bin", frame_bytes(meta, body))
            write("frame_stream", f"{name.lower()}.bin", raw)


def seed_connection_url() -> None:
    urls = [
        "postgresql://localhost/db",
        "postgresql://user:secret@localhost:5432/db",
        "postgres://a:5433,b,[::1]:5435/d",
        "postgresql:///d?host=%2Fvar%2Frun%2Fpostgresql&port=5433",
        "postgresql://%2Ftmp/d",
        "postgresql:///d?host=a,b&port=7000",
        "postgresql://u:%FF%00@h/d",
        "postgresql://u:secret@h:5432/d?sslmode=disable",
        "postgres://h/d?user=u&password=secret&application_name=a",
        "postgresql://h/d?connect_timeout=3",
        "postgresql://u@h/d?password=",
        "postgresql://h/d?sslmode=require",
        "postgresql://h/d?sslmode=verify-ca",
        "postgresql://h/d?sslmode=verify-full",
        "postgresql://h/d?target_session_attrs=read-write",
        "postgresql://h/d?target_session_attrs=read-only",
        "postgresql://h/d?target_session_attrs=any",
        "postgresql://h/d?channel_binding=require",
        "postgresql://h/d?channel_binding=disable",
        "postgresql://h/d?load_balance_hosts=random",
        "postgresql://h/d?sslnegotiation=direct",
        "postgresql://u@h/d?sslcert=%2Fc.crt",
        "postgresql://h:0/d",
        "postgresql://h:65536/d",
        "postgresql://h/d?connect_timeout=0",
        "postgresql://h/d?connect_timeout=-1",
        "postgresql://h/d?connect_timeout=2147483647",
        "postgresql://h/d?host=x",
        "postgresql://h/d?a=b",
        "host=h password=se://cret",
        "not a url",
        "mysql://h/d",
        "postgresql://[::1/d",
        "postgresql://::1/d",
        "postgresql://h:1/h:2/d",
        "postgresql://u:p@h/d?password=q",
        "postgresql://u:p@h/d?sslmode=disable&sslmode=disable",
        "postgresql://u%3Ap:p%40ss@h/d",
    ]
    for index, text in enumerate(urls):
        write_text("connection_url", f"vector_{index:02d}", text)


def seed_password_file() -> None:
    files = [
        "*:*:*:*:one\n*:*:*:*:two\n",
        "h\\:x:5432:d:u:pa\\:ss\\\\word\n",
        "\\*:5432:d:u:p\n",
        "h:5432:d:u:pass:rest\n",
        "h:5432:d:u\n",
        "# comment\n\nlocalhost:5432:db:user:secret\n",
        "localhost:5432:db:user:secret\n",
        "\\\\:\\\\:\\\\:\\\\:\\\\",
        "::::::::",
        "a:b:c:d:e\n",
    ]
    for index, text in enumerate(files):
        write_text("password_file", f"vector_{index:02d}", text)


def seed_value_codec() -> None:
    for header in (0x00, 0x01, 0x02, 0xFF):
        for payload in (b"", b"x", b"{}", b"{\"amount\":12345}", "Ünïcode ✓ 🐎".encode()):
            write("value_codec", f"row_{header:02x}_{len(payload):02d}.bin", bytes([header]) + payload)
    for index, (role, data) in enumerate(
        [
            (0, b"{}"),
            (1, b'{"ok":1}'),
            (9, b"key"),
            (10, b"match-key"),
            (8, b'{"a":1}'),
        ]
    ):
        write("value_codec", f"encode_{index:02d}.bin", bytes([role]) + data)


def seed_graph_blueprint() -> None:
    blueprint = {
        "data_version": 6,
        "nodes": [
            {
                "step_seq": 1,
                "node_id": "fetch",
                "waits_for": None,
                "body": {
                    "TASK": {
                        "task_name": "fetch",
                        "queue_override": "bulk",
                        "priority_override": 7,
                        "static_input_json": "{\"day\":\"mon\"}",
                        "input_bindings": [],
                        "publish_as": "fetched",
                        "end_hooks": [
                            {"TASK": {"task_name": "after", "deadline": {"AFTER_END": {"micros": 5000000}}}},
                            {"TASK": {"task_name": "after_forever", "deadline": "NO_DEADLINE"}},
                            {"WORKFLOW_VERSION": {"workflow_name": "audit", "version": 2}},
                        ],
                        "run_limit_key_field": "tenant",
                        "limit_key_json": "\"acme\"",
                        "deadline": {"AFTER_DUE": {"micros": 12000000, "scope": "BEFORE_EVERY_ATTEMPT"}},
                        "among": ["fetch", "fetch_all"],
                    }
                },
            },
            {
                "step_seq": 2,
                "node_id": "nap",
                "waits_for": {"rule": "ALL_OF", "members": [{"STEP": {"from_step_seq": 1, "allow_failure": False}}]},
                "body": {"SLEEP": {"target": {"AFTER_DURATION": {"duration_micros": 1500000}}}},
            },
            {
                "step_seq": 3,
                "node_id": "wait",
                "waits_for": {"rule": "ANY_OF", "members": [{"STEP": {"from_step_seq": 2, "allow_failure": True}}]},
                "body": {
                    "SIGNAL_WAIT": {
                        "signal_name": "approved",
                        "match_key": {"declared": "REQUIRED", "key": "order-7"},
                        "until": {"UNTIL": {"instant": "2030-01-02T03:04:05Z"}},
                        "publish_as": "approval",
                    }
                },
            },
            {
                "step_seq": 4,
                "node_id": "report",
                "waits_for": {
                    "rule": "ALL_OF",
                    "members": [
                        {"STEP": {"from_step_seq": 1, "allow_failure": False}},
                        {"STEP": {"from_step_seq": 3, "allow_failure": True}},
                    ],
                },
                "body": {
                    "CHILD_WORKFLOW": {
                        "workflow_name": "report",
                        "version": None,
                        "priority_override": None,
                        "static_input_json": None,
                        "input_bindings": [
                            {"NODE_VALUE": {"field": "rows", "source_step_seq": 1}},
                            {"VALUES_OF": {"field": "all", "source_step_seqs": [1]}},
                        ],
                        "publish_as": None,
                        "end_hooks": [],
                        "when_parent_ends": "KEEP_RUNNING",
                        "run_limit_key_field": None,
                        "limit_key_json": None,
                        "deadline": {"AFTER_DUE": {"micros": 60000000}},
                        "among": None,
                    }
                },
            },
            {
                "step_seq": 5,
                "node_id": "done",
                "waits_for": {
                    "rule": {"QUORUM_OF": {"min_met": 1}},
                    "members": [
                        {"STEP": {"from_step_seq": 4, "allow_failure": False}},
                        {"STEP": {"from_step_seq": 3, "allow_failure": False}},
                    ],
                },
                "body": "JOIN",
            },
        ],
        "end": {
            "output_step_seq": 4,
            "completes_when": {
                "rule": "ALL_OF",
                "members": [
                    {"STEP": {"from_step_seq": 4, "allow_failure": False}},
                    {"STEP": {"from_step_seq": 5, "allow_failure": False}},
                ],
            },
        },
    }
    write_text("graph_blueprint", "every_kind.json", json.dumps(blueprint, separators=(",", ":")))
    invalid = [
        "{}",
        "{\"data_version\":1,\"nodes\":[],\"end\":{}}",
        "{\"data_version\":1,\"nodes\":[],\"end\":{\"output_step_seq\":null,\"completes_when\":{\"rule\":\"ALL_OF\",\"members\":[]}}}",
        "{\"data_version\":1,\"nodes\":[{\"step_seq\":1,\"node_id\":\"a\",\"waits_for\":null,\"body\":{\"TASK\":{\"task_name\":\"t\"}}}],\"end\":{}}",
        "[1,2,3]",
    ]
    for index, text in enumerate(invalid):
        write_text("graph_blueprint", f"invalid_{index}.json", text)


def seed_manifests() -> None:
    producer = {
        "manifest_version": 1,
        "database": {
            "database_url": "postgresql://user:secret@localhost:5432/db",
            "session_database": {"kind": "SAME_AS_DATABASE_URL"},
            "pool_pre_ping": True,
            "pool_size": 30,
            "max_overflow": 30,
            "pool_timeout_micros": 30000000,
            "pool_recycle": {"kind": "AFTER_MICROSECONDS", "microseconds": 1800000000},
            "pool_idle_close": {"kind": "AFTER_MICROSECONDS", "microseconds": 600000000},
            "echo": False,
            "tcp_keepalives": {"kind": "ON", "idle_seconds": 30, "interval_seconds": 10, "probes": 3},
            "tcp_user_timeout": {"kind": "AFTER", "microseconds": 30000000},
        },
        "send": {"retain_rerun_input_default": False},
        "app_databases": {"core": {"kind": "SAME_AS_ENGINE_DATABASE"}},
    }
    write_text("manifests", "producer.json", json.dumps(producer, separators=(",", ":")))
    producer_session = json.loads(json.dumps(producer))
    producer_session["database"]["session_database"] = {
        "kind": "SEPARATE",
        "url": "postgresql://user:secret@direct:5432/db",
    }
    write_text("manifests", "producer_separate.json", json.dumps(producer_session, separators=(",", ":")))

    scheduler = {
        "manifest_version": 1,
        "enabled": True,
        "check_interval_seconds": 5,
        "schedules": [
            {
                "name": "nightly",
                "activation": {
                    "kind": "ENABLED",
                    "pattern_json": "{\"kind\":\"interval\",\"every\":\"PT1M\"}",
                    "timezone": "Europe/Berlin",
                    "catch_up_missed": True,
                    "max_catch_up_runs": 7,
                    "send": {
                        "task_name": "reports.nightly",
                        "queue": "default",
                        "priority": 100,
                        "input_json": "{\"day\":\"monday\",\"limit\":5}",
                        "task_options": {"kind": "ENCODED", "json": "{\"task_name\":\"reports.nightly\"}"},
                        "retention_class_key": "standard_30d",
                        "retain_rerun_input": False,
                    },
                },
            },
            {"name": "paused", "activation": {"kind": "DISABLED"}},
        ],
    }
    write_text("manifests", "scheduler.json", json.dumps(scheduler, separators=(",", ":")))

    profile = {
        "isolated": {
            "kind": "CHILDREN",
            "count": 2,
            "recycle": {"after": {"kind": "TASKS", "tasks": 50}, "above": {"kind": "BYTES", "bytes": 536870912}},
            "pool": {"min_size": 0, "max_size": 3, "pre_ping": True},
        },
        "shared_async": {
            "kind": "CHILDREN",
            "count": 1,
            "seats": 20,
            "recycle": {"after": {"kind": "NO_LIMIT"}, "above": {"kind": "NO_LIMIT"}},
            "pool": {"min_size": 1, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": False},
            "executor": {"kind": "THREADS", "threads": 4},
            "max_drain_time_micros": 15000000,
            "database_step_connections": 0,
        },
        "shared_thread": {"kind": "NO_CHILDREN"},
        "pool": {"max_size": {"kind": "FROM_SEATS"}},
        "claim": {
            "per_queue_per_pass": {"kind": "TASKS", "tasks": 5},
            "claimed_per_worker": {"kind": "NO_LIMIT"},
        },
        "drain_timeout_micros": 1500000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED",
    }
    write_text("manifests", "worker_profiles.json", json.dumps({"batch": profile}, separators=(",", ":")))
    worker = {
        "manifest_version": 1,
        "database": {
            "database_url": "postgresql://user:secret@localhost:5432/db",
            "session_database": {"kind": "SAME_AS_DATABASE_URL"},
            "pool_pre_ping": True,
            "worker_pool_pre_ping": False,
            "pool_timeout_micros": 30000000,
            "pool_recycle": {"kind": "AFTER_MICROSECONDS", "microseconds": 1800000000},
            "pool_idle_close": {"kind": "AFTER_MICROSECONDS", "microseconds": 600000000},
            "echo": False,
            "tcp_keepalives": {"kind": "ON", "idle_seconds": 30, "interval_seconds": 10, "probes": 3},
            "tcp_user_timeout": {"kind": "AFTER", "microseconds": 30000000},
        },
        "send": {"retain_rerun_input_default": True},
        "profiles": {"batch": profile},
        "profile": {"kind": "NAMED", "name": "batch"},
        "metrics_endpoint": {"kind": "NO_METRICS_ENDPOINT"},
        "claim": {
            "queues": {
                "kind": "CUSTOM",
                "queues": [
                    {"name": "high", "priority": 1, "max_concurrency": {"kind": "TASKS", "tasks": 3}},
                    {"name": "low", "priority": 100, "max_concurrency": {"kind": "NO_LIMIT"}},
                ],
            },
            "prefetch_buffer": 0,
            "claim_lease": {"kind": "WORKER_DEFAULT"},
            "max_claim_renew_age_micros": 180000000,
            "cluster_wide_cap": {"kind": "TASKS", "tasks": 20},
        },
        "recovery": {
            "beat_interval_micros": 20000000,
            "self_stop_after_micros": 120000000,
            "liveness_margin_micros": 30000000,
            "claim_lease_micros": 60000000,
            "shutdown_wait_limit_micros": 300000000,
            "wake_up_crash_limit": {"kind": "LIMIT", "limit": 5},
            "wake_up_time_limit_micros": 60000000,
            "wake_up_time_slice_micros": 10000000,
            "wake_up_linger_micros": 2000000,
            "check_interval_micros": 30000000,
            "worker_state_snapshot_interval_micros": 15000000,
        },
        "retention": {
            "worker_snapshot_days": 7,
            "incident_record_days": 30,
            "request_record_days": 1,
            "retention_periods": [7, 90],
            "queue_retention": {"high": {"kind": "DAYS", "days": 14}, "low": {"kind": "FOREVER"}},
        },
        "payload": {
            "warn_bytes": {"kind": "BYTES", "bytes": 1048576},
            "reject_bytes": {"kind": "NO_LIMIT"},
        },
        "idempotency_key_horizon": 86400000000,
        "handlers": {"kind": "NO_HANDLERS"},
        "worker_ended_spans": {"kind": "NO_SPANS"},
        "child_launch": {
            "command": {
                "program": "/usr/bin/python3",
                "args": ["-X", "dev", "-m", "perennial.core.worker.child_main"],
            },
            "preload": {
                "kind": "COMMAND",
                "command": {
                    "program": "/usr/bin/python3",
                    "args": ["-X", "dev", "-m", "perennial.core.worker.preload_main"],
                },
            },
            "program": {
                "kind": "PYTHON",
                "app_locator": "app.main:app",
                "imports": ["app.tasks"],
                "sys_path_roots": ["/srv/app"],
                "parent_sys_path": ["/srv/app", "/usr/lib/python3.13"],
                "parent_argv": ["perennial", "worker", "app.main:app", "--profile", "batch"],
            },
            "log_level": "INFO",
            "start_hook": {"kind": "NO_START_HOOK"},
        },
        "app_databases": {},
        "scheduler": {"kind": "NO_SCHEDULER"},
    }
    write_text("manifests", "worker.json", json.dumps(worker, separators=(",", ":")))
    for index, text in enumerate(["{}", "[]", "null", "{\"manifest_version\":2}", "{\"manifest_version\":1}"]):
        write_text("manifests", f"invalid_{index}.json", text)


def seed_new_targets() -> None:
    for index, text in enumerate(
        [
            '{"root":0,"nodes":[{"kind":"str"}]}',
            '{"root":0,"nodes":[{"kind":"list","item":1},{"kind":"int"}]}',
            '{"root":0,"nodes":[]}',
            '{}',
        ]
    ):
        write_text("type_plan", f"seed_{index}.json", text)

    for index, (header, payload) in enumerate(
        [
            (0x09, b'{"args":[],"kwargs":{},"options":null}'),
            (0x0D, b'{"input":{"key":"a"},"options":null}'),
            (0x01, b'{"args":[],"kwargs":{},"options":null}'),
            (0x05, b'not-json'),
        ]
    ):
        write("input_envelope", f"seed_{index}.bin", bytes([header]) + payload)

    for index, text in enumerate(
        [
            '{"reason":"WAKE_UP_CRASH_LIMIT_REACHED","crash_count":3,"crash_limit":3}',
            '{"reason":"WAKE_UP_END_NOT_RECORDED","wake_up_generation":7}',
            '{}',
        ]
    ):
        write_text("quarantine_detail", f"seed_{index}.json", text)

    write("feed_packed", "seed_0.bin", b"\x00\x00")
    write("feed_packed", "seed_1.bin", b"\x00\x01\x01\x00\x00")

    write("step_error_envelope", "seed_0.bin", b"HSTE\x01\x00\x00\x00\x04BOOM\x00\x00")
    write("step_error_envelope", "seed_1.bin", b"HSTE\x01\x00\x00\x00\x10END_JOIN_NOT_MET\x00\x01\x00\x00\x00\x03\x00{}")
    write("step_error_envelope", "seed_2.bin", b"bad")

    write("end_hook_reference", "seed_run_end.bin", b"\x01\x01" + b"\x00" * 16 + b"\x00\x01")
    write("end_hook_reference", "seed_step_end.bin", b"\x01\x02" + b"\x00" * 16 + b"\x00\x01\x00\x00\x00\x03")
    write("end_hook_reference", "seed_short.bin", b"\x01")

    write(
        "refused_step_end",
        "seed_no_input.bin",
        b"\x01" + b"\x00" * 32 + b"\x00\x01" + b"\x00\x00\x00\x02" + (1_700_000_000_000_000).to_bytes(8, "big") + b"\x00\x00\x00\x00\x00",
    )
    write("refused_step_end", "seed_short.bin", b"\x01\x02")

    nodes = b"[]"
    edges = b"[]"
    policy = b"{}"
    write("graph_shape", "seed_empty.bin", len(nodes).to_bytes(2, "big") + len(edges).to_bytes(2, "big") + nodes + edges + policy)
    write("graph_shape", "seed_short.bin", b"\x00")

    for index, text in enumerate(
        [
            "0192f6a1-7b3c-7d4e-8f00-0123456789ab 1",
            "0192f6a1-7b3c-7d4e-8f00-0123456789ab 42 3",
            "0192f6a1-7b3c-7d4e-8f00-0123456789ab 0",
            "bad 1",
        ]
    ):
        write_text("cancel_notice", f"seed_{index}.txt", text)


def main() -> None:
    seed_schedule_patterns()
    seed_stored_forms()
    seed_frames()
    seed_connection_url()
    seed_password_file()
    seed_value_codec()
    seed_graph_blueprint()
    seed_manifests()
    seed_new_targets()


if __name__ == "__main__":
    main()
