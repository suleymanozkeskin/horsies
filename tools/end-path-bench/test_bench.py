"""Unit tests of the task run ids, the terminal rows and the deadline reading of tools/end-path-bench/bench.py."""

from __future__ import annotations

import json
import os
import sys
import unittest
from datetime import timezone
from pathlib import Path
from unittest import mock

BENCH_DIR = Path(__file__).resolve().parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

import bench  # noqa: E402

RUN_UUID = "01900000-0000-7000-8000-000000000002"


class DeadlineReadingTests(unittest.TestCase):
    def test_deadline_message_is_the_core_timeout_micros_text(self) -> None:
        self.assertEqual(bench.DEADLINE_MESSAGE, "a task reached its timeout_micros")

    def test_task_run_text_is_the_canonical_id_text_of_the_uuid(self) -> None:
        text = bench.task_run_text(RUN_UUID)
        self.assertTrue(text.startswith("tr_"))
        self.assertEqual(bench.task_run_uuid(text), RUN_UUID)
        self.assertEqual(bench.task_run_uuid(RUN_UUID), RUN_UUID)
        with self.assertRaises(ValueError):
            bench.task_run_uuid(text[:-1] + ("A" if text[-1] != "A" else "B"))
        with self.assertRaises(ValueError):
            bench.task_run_uuid("tr_" + text[3:-1] + ("A" if text[-1] != "A" else "B"))

    def test_analyze_reads_a_short_task_deadline_from_the_worker_log(self) -> None:
        cell_dir = BENCH_DIR / f".bench-test-{os.getpid()}"
        cell_dir.mkdir(parents=True, exist_ok=True)
        try:
            task_id = bench.task_run_text(RUN_UUID)
            cell = {
                "client": "rs",
                "mode": "async",
                "load": "idle",
                "scenario": "base1",
                "bigs": [{"kind": "str", "size": 1024, "offset_s": 0.0}],
                "shorts": True,
            }
            meta = {
                "cell": cell,
                "name": "rs-async-idle-base1",
                "ready": True,
                "stopped": 200.0,
                "caps": {"worker": "4g", "postgres": "2816m"},
                "memory": {},
                "global_oom_kills": 0,
                "worker_state": "{}",
                "worker_oom_kills": 0,
                "pg_oom_kills": 0,
                "pg_running": True,
            }
            (cell_dir / "meta.json").write_text(json.dumps(meta))
            (cell_dir / "sent.json").write_text(json.dumps([
                {"task_id": "big-task", "role": "big"},
                {"task_id": task_id, "role": "short"},
            ]))
            (cell_dir / "outcomes.json").write_text(json.dumps({
                "big-task": {"status": "COMPLETED", "error_code": "", "payload_bytes": 1024, "terminal_at": 105.0},
                task_id: {"status": "DEADLINE_PASSED", "error_code": "TASK_TIMEOUT", "payload_bytes": -1, "terminal_at": 92.0},
            }))
            (cell_dir / "events.jsonl").write_text("")
            (cell_dir / "child-1.jsonl").write_text("\n".join([
                json.dumps({"ev": "return", "t": 100.0, "task_id": "big-task", "rss_kb": 1000, "cpu_s": 0.1, "hwm_kb": 1000, "v_kb": 0}),
                json.dumps({"ev": "short", "t": 90.0, "task_id": task_id}),
            ]) + "\n")
            deadline_at = 90.0 + bench.SHORT_TIMEOUT_S + 0.05
            stamp = bench.datetime.fromtimestamp(deadline_at, timezone.utc).isoformat()
            (cell_dir / "worker.log").write_text(json.dumps({
                "ts": stamp,
                "level": "INFO",
                "logger": "horsies_core::worker::executor::slots::shared_slot",
                "message": "a task reached its timeout_micros",
                "task_run_id": RUN_UUID,
            }) + "\n")
            result = bench.analyze(cell_dir)
        finally:
            for name in ("meta.json", "sent.json", "outcomes.json", "events.jsonl", "child-1.jsonl", "worker.log"):
                target = cell_dir / name
                if target.exists():
                    target.unlink()
            cell_dir.rmdir()
        self.assertTrue(result["observed"])
        self.assertEqual(result["shorts"], {"started": 1, "with_deadline_line": 1})
        self.assertAlmostEqual(result["latency_ms"], 50.0, places=3)

    def test_terminal_rows_reads_the_task_run_end_and_error_code_tables(self) -> None:
        task_id = bench.task_run_text(RUN_UUID)
        calls: list[tuple[str, str]] = []

        def fake_psql(sql: str, database: str = "postgres") -> str:
            calls.append((sql, database))
            return f"{RUN_UUID}\tCOMPLETED\t\t4096\t1700000000.5\n"

        with mock.patch.object(bench, "psql", fake_psql):
            rows = bench.terminal_rows([task_id])
        self.assertEqual(rows, {
            task_id: {
                "status": "COMPLETED",
                "error_code": "",
                "payload_bytes": 4096,
                "terminal_at": 1700000000.5,
            },
        })
        sql, database = calls[0]
        self.assertEqual(database, bench.CELL_DB)
        self.assertIn("horsies.horsies_task_runs", sql)
        self.assertIn("horsies.horsies_task_run_ends", sql)
        self.assertIn("horsies.horsies_error_codes", sql)
        self.assertNotIn("horsies_task_history", sql)
        self.assertIn(f"'{RUN_UUID}'", sql)


if __name__ == "__main__":
    unittest.main()
