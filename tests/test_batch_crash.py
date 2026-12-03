"""Deterministic batch-start crash + takeover redelivery (bench fault mode)."""

import time
import unittest

from broker.broker import Broker
from broker.consumer import Consumer
from broker.metrics import Metrics


class BatchCrashTests(unittest.TestCase):
    def test_crash_at_batch_start_leases_whole_batch_and_takeover_redelivers(self):
        broker = Broker.open(":memory:", Metrics("batch-crash-test"))
        try:
            broker.create_topic("orders", partitions=4)
            for i in range(20):
                broker.produce("orders", f"key-{i % 5:04d}", i + 1, "{}",
                               idem_key=f"evt-{i}")

            c1 = Consumer(broker, "orders", "grp", "consumer-1",
                          handler=lambda d: None, prefetch=8,
                          lease_ms=60_000, metrics=broker.rec,
                          crash_batch=2)
            c1.start()
            deadline = time.time() + 10
            while not c1.crashed and time.time() < deadline:
                time.sleep(0.01)
            self.assertTrue(c1.crashed, "C1 did not hit the batch-start crash")
            c1.join(timeout=5)
            # Batch 1 (offsets 0..7) was processed and acked; batch 2
            # (offsets 8..15) was leased in full and never handled.
            self.assertEqual(c1.batches, 2)
            self.assertEqual(c1.delivered, 16)
            self.assertIsNotNone(c1.crash_delivery)
            self.assertEqual(c1.crash_delivery.offset, 8)

            takeover = broker.takeover("grp", "orders")
            self.assertEqual(takeover.epoch, 2)
            self.assertEqual(takeover.reclaimed, 8)

            c2 = Consumer(broker, "orders", "grp", "consumer-2",
                          handler=lambda d: None, prefetch=8,
                          lease_ms=60_000, metrics=broker.rec)
            c2.start()
            try:
                deadline = time.time() + 10
                drained = False
                while time.time() < deadline:
                    backlog = broker.backlog("grp", "orders")
                    unacked = sum(int(v["unacked"]) for v in backlog.values())
                    if unacked == 0:
                        drained = True
                        break
                    time.sleep(0.02)
                self.assertTrue(drained, "C2 did not drain the backlog")
                self.assertEqual(c2.acks, 12)  # 8 reclaimed + 4 never leased
            finally:
                c2.stop(timeout=10)

            # The reclaimed batch is re-leased exactly once with attempt=2.
            redelivered = [e for e in broker.rec.events
                           if e["kind"] == "lease"
                           and int(e["data"].get("attempt", 1)) > 1]
            self.assertEqual(len(redelivered), 8)
            c1.stop(timeout=5)
        finally:
            broker.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
