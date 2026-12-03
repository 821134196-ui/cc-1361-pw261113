"""Restartability tests: broker close/reopen in the middle of a migration.

Covers both strategies, cursor takeover on the reopened broker and events
produced after the restart landing on the correct side of the boundary.
"""

import tempfile
import time
import unittest

from broker.broker import Broker
from broker.consumer import Consumer
from broker.reconcile import reconcile
from broker.workload import OrderTracker, audit_order, build_workload


def _wait_event(broker, kind, timeout=10.0, predicate=None):
    deadline = time.time() + timeout
    seen = 0
    while time.time() < deadline:
        evs = [e for e in broker.rec.events if e["kind"] == kind]
        if len(evs) > seen:
            for ev in evs[seen:]:
                if predicate is None or predicate(ev):
                    return ev
            seen = len(evs)
        time.sleep(0.01)
    return None


def _start_drainer(broker, group="g"):
    tracker = OrderTracker()
    consumer = Consumer(broker, "orders", group, "c-restart",
                        handler=lambda d: tracker.record(d),
                        prefetch=8, lease_ms=60_000, metrics=broker.rec)
    consumer.start()
    return consumer, tracker


def _wait_distinct(tracker, total, timeout=60.0):
    deadline = time.time() + timeout
    while tracker.distinct_count() < total and time.time() < deadline:
        time.sleep(0.02)
    return tracker.distinct_count() >= total


class RestartMigrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="broker-restart-")
        self.wl = build_workload(seed=99, n_keys=6, per_key=6,
                                 late_count=0, fail_pairs=0,
                                 handle_range_ms=(0, 0),
                                 crash_enabled=False)

    def _produce(self, broker, events, routed):
        for ev in events:
            res = broker.produce("orders", ev.key, ev.seq, ev.payload,
                                 idem_key=ev.idem_key, producer_id="t")
            routed[(ev.key, ev.seq)] = (res.log_id, res.offset,
                                        res.deduplicated, 1)

    def test_keyseg_survives_restart_with_mixed_routing(self):
        routed = {}
        b1 = Broker.open(self.tmp)
        b1.create_topic("orders", partitions=4)
        first_half = self.wl.events[:18]
        second_half = self.wl.events[18:]
        self._produce(b1, first_half, routed)
        mid = b1.start_migration("orders", "keyseg", group_id="g",
                                 partitions=4)
        seal = _wait_event(b1, "key_seal")
        self.assertIsNotNone(seal)
        sealed_key = seal["data"]["key"]
        b1.close()

        b2 = Broker.open(self.tmp)
        mig = b2.store.get_migration(mid)
        self.assertEqual(mig["status"], "running")
        self.assertEqual(mig["strategy"], "keyseg")
        bounds = b2.store.list_bounds(mid)
        self.assertTrue(any(b["key"] == sealed_key and b["state"] == "sealed"
                            for b in bounds))
        self.assertIsNotNone(_wait_event(b2, "migration_resumed"))

        # Produce the second half AFTER restart: sealed key's events go NEW,
        # the rest still route to OLD until their segment is sealed.
        self._produce(b2, second_half, routed)

        consumer, tracker = _start_drainer(b2)
        try:
            mig_final = b2.wait_migration(mid, timeout=30)
            self.assertEqual(mig_final["status"], "done")
            self.assertTrue(_wait_distinct(tracker, self.wl.total))
            report = reconcile(b2, "g", "orders", mid)
            audit = audit_order(tracker, self.wl, routed)
        finally:
            consumer.stop(timeout=10)
            b2.close()

        self.assertTrue(report["ok"],
                        msg=[c for c in report["checks"] if not c["ok"]])
        self.assertTrue(audit["ok"],
                        msg=f"missing={audit['missing_events']} "
                            f"order={audit['order_violations']} "
                            f"boundary={audit['boundary_violations']}")
        self.assertEqual(tracker.distinct_count(), self.wl.total)
        logs_for_sealed = {routed[(e.key, e.seq)][0]
                           for e in self.wl.events if e.key == sealed_key}
        self.assertIn("legacy", logs_for_sealed)

    def test_drain_survives_restart_then_cutover(self):
        routed = {}
        b1 = Broker.open(self.tmp)
        b1.create_topic("orders", partitions=4)
        first_half = self.wl.events[:18]
        second_half = self.wl.events[18:]
        self._produce(b1, first_half, routed)
        mid = b1.start_migration("orders", "drain", group_id="g",
                                 partitions=4)
        freeze = _wait_event(b1, "drain_freeze")
        self.assertIsNotNone(freeze)
        old_tail = freeze["data"]["old_tail"]
        b1.close()

        b2 = Broker.open(self.tmp)
        mig = b2.store.get_migration(mid)
        self.assertEqual(mig["status"], "running")
        self.assertEqual(mig["phase"], "draining")
        self.assertEqual(mig["old_tail"], old_tail)
        self.assertIsNotNone(_wait_event(b2, "migration_resumed"))

        # Consumer drains the frozen old prefix after restart; keep it running
        # so events produced after cutover are consumed too.
        consumer, tracker = _start_drainer(b2)
        try:
            mig_final = b2.wait_migration(mid, timeout=30)
            self.assertEqual(mig_final["status"], "done")

            # Post-cutover events route to the new key-hash partitions.
            self._produce(b2, second_half, routed)
            self.assertTrue(_wait_distinct(tracker, self.wl.total))

            report = reconcile(b2, "g", "orders", mid)
            audit = audit_order(tracker, self.wl, routed)
        finally:
            consumer.stop(timeout=10)
            b2.close()

        self.assertTrue(report["ok"],
                        msg=[c for c in report["checks"] if not c["ok"]])
        self.assertTrue(audit["ok"],
                        msg=f"missing={audit['missing_events']} "
                            f"order={audit['order_violations']} "
                            f"boundary={audit['boundary_violations']}")
        self.assertEqual(tracker.distinct_count(), self.wl.total)
        new_logs = {routed[(e.key, e.seq)][0] for e in second_half}
        self.assertTrue(all(l != "legacy" for l in new_logs), new_logs)


if __name__ == "__main__":
    unittest.main(verbosity=2)
