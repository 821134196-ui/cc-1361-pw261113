"""Tests for storage/routing primitives and broker delivery semantics."""

import os
import tempfile
import threading
import time
import unittest
from pathlib import Path

from broker.broker import Broker
from broker.hashing import LEGACY_LOG, fnv1a32, partition_log_id
from broker.workload import build_workload


class HashingTests(unittest.TestCase):
    def test_fnv_stable_and_partition(self):
        self.assertEqual(fnv1a32("order-42"), fnv1a32("order-42"))
        self.assertEqual(partition_log_id("k", 8), f"p{fnv1a32('k') % 8}")
        seen = {partition_log_id(f"key-{i}", 8) for i in range(200)}
        self.assertGreater(len(seen), 4)  # spreads across partitions

    def test_partition_count_validation(self):
        with self.assertRaises(ValueError):
            partition_log_id("k", 0)


class BrokerCoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="broker-test-")
        self.db = str(Path(self.tmp) / "broker.db")
        self.broker = Broker.open(self.db)
        self.broker.create_topic("orders", partitions=4)

    def tearDown(self):
        self.broker.close()
        for root, _dirs, files in os.walk(self.tmp):
            for f in files:
                try:
                    os.remove(os.path.join(root, f))
                except OSError:
                    pass

    def test_produce_offsets_contiguous_and_idempotent(self):
        r1 = self.broker.produce("orders", "k1", 1, "p1", idem_key="idem-1")
        r2 = self.broker.produce("orders", "k1", 2, "p2", idem_key="idem-2")
        self.assertEqual((r1.log_id, r1.offset), (LEGACY_LOG, 0))
        self.assertEqual((r2.log_id, r2.offset), (LEGACY_LOG, 1))
        # Retry with the same idempotency key returns the original record.
        r1b = self.broker.produce("orders", "k1", 1, "p1-retry", idem_key="idem-1")
        self.assertTrue(r1b.deduplicated)
        self.assertEqual(r1b.message.id, r1.message.id)
        self.assertEqual(r1b.offset, 0)
        self.assertEqual(r1b.message.payload, "p1")  # original payload kept

    def test_fetch_lease_ack_cursor(self):
        for i in range(5):
            self.broker.produce("orders", f"k{i % 2}", i, "{}",
                                idem_key=f"e{i}")
        batch = self.broker.fetch("orders", "g1", "c1", max_messages=3)
        self.assertEqual([d.offset for d in batch], [0, 1, 2])
        self.assertTrue(all(d.attempt == 1 for d in batch))
        # Leased messages are not re-delivered to the same generation.
        again = self.broker.fetch("orders", "g1", "c1", max_messages=10)
        self.assertEqual([d.offset for d in again], [3, 4])
        for d in batch:
            res = self.broker.ack("g1", d.log_id, d.offset,
                                  delivery_id=d.delivery_id, epoch=d.epoch)
            self.assertTrue(res.acked)
        cursor = self.broker.cursor("g1", "orders")
        self.assertEqual(cursor[LEGACY_LOG], 3)  # contiguous acked prefix

    def test_takeover_reclaims_leases_and_redelivers(self):
        for i in range(4):
            self.broker.produce("orders", "k", i, "{}", idem_key=f"e{i}")
        old = self.broker.fetch("orders", "g", "old-c", max_messages=4)
        self.assertEqual(len(old), 4)
        # Old consumer dies without acking; new consumer takes over.
        to = self.broker.takeover("g", "orders")
        self.assertEqual(to.epoch, 2)
        self.assertEqual(to.reclaimed, 4)
        new = self.broker.fetch("orders", "g", "new-c", max_messages=4)
        self.assertEqual(len(new), 4)
        self.assertTrue(all(d.attempt == 2 for d in new))
        self.assertEqual({d.delivery_id for d in new}.isdisjoint(
            {d.delivery_id for d in old}), True)

    def test_late_ack_from_superseded_epoch_is_idempotent(self):
        self.broker.produce("orders", "k", 1, "{}", idem_key="e1")
        old = self.broker.fetch("orders", "g", "old", max_messages=1)[0]
        self.broker.takeover("g", "orders")
        new = self.broker.fetch("orders", "g", "new", max_messages=1)[0]
        self.assertEqual(new.epoch, 2)
        # Old generation's late ack arrives after the new lease.
        late = self.broker.ack("g", old.log_id, old.offset,
                                delivery_id=old.delivery_id, epoch=old.epoch)
        self.assertTrue(late.acked)
        self.assertTrue(late.late_stale_epoch)
        # New consumer's ack for the same message is a duplicate no-op.
        dup = self.broker.ack("g", new.log_id, new.offset,
                               delivery_id=new.delivery_id, epoch=new.epoch)
        self.assertTrue(dup.already_acked)
        # Cursor still advances correctly.
        self.assertEqual(self.broker.cursor("g", "orders")[LEGACY_LOG], 1)

    def test_gate_hides_new_segment_until_old_key_drained(self):
        wl = build_workload(seed=1, n_keys=2, per_key=4,
                            late_count=0, fail_pairs=0,
                            handle_range_ms=(0, 0))
        for ev in wl.events:
            self.broker.produce("orders", ev.key, ev.seq, ev.payload,
                                idem_key=ev.idem_key)
        mid = self.broker.start_migration("orders", "keyseg",
                                          group_id="g", partitions=4)
        seal = None
        deadline = time.time() + 10
        while time.time() < deadline:
            evs = [e for e in self.broker.rec.events if e["kind"] == "key_seal"]
            if evs:
                # The sweep seals keys in sorted order; the first seal is
                # key-0000 (the seal pass may have advanced further by the
                # time the polling thread observes it).
                seal = evs[0]["data"]
                break
            time.sleep(0.01)
        self.assertIsNotNone(seal)
        self.assertEqual(seal["key"], "key-0000")
        new_log = seal["new_log"]
        # A post-seal event for the migrating key routes to the new partition.
        extra = self.broker.produce("orders", "key-0000", 99, "late",
                                    idem_key="extra-k0-99")
        self.assertEqual(extra.log_id, new_log)
        # Gate closed: the new-log message must not be delivered yet.
        batch = self.broker.fetch("orders", "g", "c", max_messages=100)
        self.assertFalse(any(d.log_id == new_log and d.offset == extra.offset
                             for d in batch))
        # Drain every legacy message the consumer received.
        for d in batch:
            self.broker.ack("g", d.log_id, d.offset,
                            delivery_id=d.delivery_id, epoch=d.epoch)
        mig = self.broker.wait_migration(mid, timeout=10)
        self.assertEqual(mig["status"], "done")
        # Gate open after the key's old segment is acked.
        batch2 = self.broker.fetch("orders", "g", "c2", max_messages=100)
        self.assertTrue(any(d.log_id == new_log and d.offset == extra.offset
                             for d in batch2))


if __name__ == "__main__":
    unittest.main(verbosity=2)
