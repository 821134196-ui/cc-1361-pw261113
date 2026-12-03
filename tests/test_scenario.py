"""End-to-end scenario tests for both migration strategies."""

import tempfile
import unittest
from pathlib import Path

from broker.runner import ScenarioConfig, run_scenario
from broker.workload import build_workload


def tiny_workload(seed=42):
    return build_workload(
        seed=seed, n_keys=8, per_key=8, late_count=4, fail_pairs=2,
        late_range_ms=(1.0, 6.0), handle_range_ms=(0.0, 0.2))


class ScenarioTests(unittest.TestCase):
    def _run(self, strategy):
        tmp = tempfile.mkdtemp(prefix=f"broker-scn-{strategy}-")
        wl = tiny_workload()
        cfg = ScenarioConfig(strategy=strategy, workdir=tmp, workload=wl,
                             partitions=4, producer_shards=2,
                             trigger_fraction=0.3, pace_s=0.0,
                             backoff_s=0.001, consume_timeout_s=30,
                             migration_timeout_s=30)
        return run_scenario(cfg)

    def test_drain_scenario_order_and_reconcile(self):
        r = self._run("drain")
        self.assertTrue(r.ok, msg=f"{r.error}\n{r.reconcile}")
        self.assertEqual(r.audit["missing_events"], [])
        self.assertEqual(r.audit["order_violations"], [])
        self.assertEqual(r.audit["boundary_violations"], [])
        self.assertTrue(r.reconcile["ok"])
        # Drain must impose a real global producer block.
        self.assertGreater(r.metrics["produce_wait_total_ms"], 0)
        self.assertGreater(r.metrics["produce_wait_max_ms"], 0)
        self.assertGreater(r.timeline_ms["migration_wall_ms"], 0)
        # Producer retry + dedup path exercised.
        self.assertGreaterEqual(r.delivery["producer_retries"], 4)
        self.assertGreaterEqual(r.delivery["produce_dedup_hits"], 2)
        # Crash/takeover redelivered the prefetched batch.
        self.assertEqual(r.delivery["consumer_crashed"], 1)
        self.assertGreaterEqual(r.delivery["redeliveries"], 1)
        self.assertGreaterEqual(r.delivery["duplicate_processed"], 1)

    def test_keyseg_scenario_order_and_zero_producer_block(self):
        r = self._run("keyseg")
        self.assertTrue(r.ok, msg=f"{r.error}\n{r.reconcile}")
        self.assertEqual(r.audit["missing_events"], [])
        self.assertEqual(r.audit["order_violations"], [])
        self.assertEqual(r.audit["boundary_violations"], [])
        self.assertTrue(r.reconcile["ok"])
        # Key-segment routing never blocks producers.
        self.assertEqual(r.metrics["produce_wait_total_ms"], 0.0)
        self.assertEqual(r.metrics["produce_wait_max_ms"], 0.0)
        # Per-key gate waits were recorded for the migrated keys.
        self.assertGreater(r.metrics["key_gate_count"], 0)
        self.assertGreaterEqual(r.delivery["redeliveries"], 1)
        self.assertGreaterEqual(r.delivery["duplicate_processed"], 1)
        # Cross-boundary continuity is asserted deterministically in
        # test_restart (events of one key produced on both sides of a seal)
        # and at scale in the benchmark report; here the audit must be clean.
        self.assertEqual(r.audit["boundary_violations"], [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
