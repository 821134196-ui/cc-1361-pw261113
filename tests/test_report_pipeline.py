"""Integration test for the benchmark/report pipeline."""

import json
import tempfile
import unittest
from pathlib import Path

from broker.report import build_markdown, write_reports
from broker.runner import ScenarioConfig, run_scenario
from broker.workload import build_workload


class ReportPipelineTests(unittest.TestCase):
    def test_two_strategy_runs_and_report_files(self):
        wl = build_workload(seed=7, n_keys=6, per_key=6, late_count=2,
                            fail_pairs=1, late_range_ms=(0.5, 2.0),
                            handle_range_ms=(0, 0))
        results = []
        for strategy in ("drain", "keyseg"):
            tmp = tempfile.mkdtemp(prefix=f"broker-report-{strategy}-")
            cfg = ScenarioConfig(strategy=strategy, workdir=tmp, workload=wl,
                                 partitions=3, producer_shards=2,
                                 trigger_fraction=0.35, pace_s=0.0,
                                 backoff_s=0.001, consume_timeout_s=20,
                                 migration_timeout_s=20)
            r = run_scenario(cfg)
            self.assertTrue(r.ok, msg=r.error)
            results.append(r)

        out = Path(tempfile.mkdtemp(prefix="broker-reports-"))
        meta = {"seed": 7, "n_keys": 6, "per_key": 6, "events": 36,
                "partitions": 3, "prefetch": 8, "fail_before": 1,
                "fail_after": 1, "late_ack": 2, "crash_after": "~28%"}
        json_path, md_path = write_reports(results, meta, out_dir=str(out))
        self.assertTrue(json_path.exists() and md_path.exists())
        payload = json.loads(json_path.read_text(encoding="utf-8"))
        self.assertEqual({r["strategy"] for r in payload["results"]},
                         {"drain", "keyseg"})
        md = md_path.read_text(encoding="utf-8")
        self.assertIn("drain", md)
        self.assertIn("keyseg", md)
        self.assertIn("阻塞时间", md)
        # Direct markdown builder must not raise and must include both tables.
        self.assertIn("核心指标对比", build_markdown(results, meta))


if __name__ == "__main__":
    unittest.main(verbosity=2)
