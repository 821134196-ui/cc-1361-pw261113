"""Restartable route migration state machines.

Two strategies are implemented against the same durable tables:

``drain`` (wait for the old partition to drain)
    A global write freeze is installed at ``freezing``; the old log tail is
    sealed at ``old_tail``; the worker waits until the migration group has
    acknowledged *every* old message below that tail (including prefetched,
    late-acked and redelivered ones); then the generation-1 key-hash route is
    activated and producers are released.  Correctness is a global barrier: no
    new-partition message exists before the whole old log is acked.

``keyseg`` (key-by-key segmented migration)
    The worker first installs a durable per-key boundary for every planned key
    (``params.key_order``) and every key already present in the old log, one
    boundary per critical section.  Each seal is atomic with the route switch:
    after a key's boundary exists, all subsequent writes for that key go
    straight to ``new_log`` while producers are never blocked.  The worker then
    opens boundaries as each key's OLD segment is fully acknowledged; the
    consumer-side fetch gate hides that key's new-partition messages until the
    boundary opens, so per-key order is ``legacy prefix -> partition segment``.
    Sealing and draining overlap: while one key's gate is waiting, other keys
    are already routed to their partitions and their gates can open.  Every
    transition is persisted in ``key_bounds`` / ``migrations``, so a broker
    restart resumes the sweep exactly where it stopped (missing bounds are
    sealed, sealed-but-drained bounds are opened).
"""

from __future__ import annotations

import json
import threading
import time
from typing import Any, Callable

from .hashing import LEGACY_LOG, partition_log_id
from .store import now_ns


class MigrationManager:
    def __init__(self, broker: "Broker", migration_id: str,
                 recovered: bool = False):
        self.broker = broker
        self.mid = migration_id
        self.recovered = recovered
        self._stop = threading.Event()
        self.thread: threading.Thread | None = None

    def start(self) -> None:
        self.thread = threading.Thread(
            target=self._run_safe, name=f"migration-{self.mid[4:12]}",
            daemon=True)
        self.thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self.thread is not None:
            self.thread.join(timeout=timeout)

    # ------------------------------------------------------------- driver
    def _run_safe(self) -> None:
        try:
            m = self.broker.store.get_migration(self.mid)
            if m is None:
                return
            if self.recovered:
                self.broker.rec.event("migration_resumed", migration=self.mid,
                                      strategy=m["strategy"], phase=m["phase"])
            if m["strategy"] == "drain":
                self._run_drain(m)
            elif m["strategy"] == "keyseg":
                self._run_keyseg(m)
            else:
                raise ValueError(f"unknown strategy {m['strategy']!r}")
        except Exception as exc:  # noqa: BLE001 - record and surface via wait
            if self._stop.is_set():
                return
            self.broker.fail_migration(self.mid, f"{type(exc).__name__}: {exc}")
            self.broker.cond.notify_all()

    def _wait_until(self, predicate: Callable[[], bool],
                    deadline_s: float = 180.0,
                    poll_s: float = 0.2) -> None:
        """Poll *predicate* while holding the broker condition lock.

        The lock is an RLock so predicate SQL shares the single SQLite
        connection safely with broker operations; ``cond.wait`` releases it
        while waiting for acks to arrive.
        """
        deadline = time.perf_counter() + deadline_s
        while True:
            with self.broker.cond:
                if predicate():
                    return
                if self._stop.is_set():
                    raise RuntimeError("migration stopped by broker close")
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    phase = self.broker.store.get_migration(self.mid)
                    raise TimeoutError(
                        f"migration {self.mid} barrier timeout "
                        f"(phase={phase['phase'] if phase else '?'})")
                self.broker.cond.wait(timeout=min(poll_s, remaining))

    # ------------------------------------------------------------- drain
    def _run_drain(self, m: dict[str, Any]) -> None:
        topic = m["topic"]
        gid = json.loads(m["params"]).get("group_id", "grp")
        partitions = int(m["partitions"])
        store = self.broker.store

        # 1) Seal the old tail. The freeze already blocks producers via the
        #    'freezing' phase inserted with the migration row.
        with self.broker.cond:
            cur = store.get_migration(self.mid)
            old_tail = cur["old_tail"]
            if old_tail is None:
                old_tail = store.tail_offset(topic, LEGACY_LOG)
                store.set_old_tail(self.mid, old_tail)
                store.update_phase(self.mid, "draining")
                self.broker.rec.event("drain_freeze", migration=self.mid,
                                      old_tail=old_tail, group=gid)
                self.broker.cond.notify_all()

        # 2) Wait for the whole old log prefix to be acked (leases included).
        self._wait_until(
            lambda: store.count_unacked_before(
                topic, gid, LEGACY_LOG, int(old_tail)) == 0)

        # 3) Cut over: activate generation-1 routing and persist per-key
        #    bookkeeping bounds (all keys are already fully drained).
        with self.broker.cond:
            store.update_phase(self.mid, "cutover")
            self.broker.cond.notify_all()
            rv = store.candidate_gen1(topic)
            if rv is not None and rv["status"] != "active":
                store.activate_route(int(rv["version"]))
            ts = now_ns()
            for key in store.distinct_keys(topic, LEGACY_LOG):
                store.insert_bound_open_if_absent(
                    self.mid, topic, key, LEGACY_LOG, int(old_tail),
                    partition_log_id(key, partitions), ts, 0.0)
            store.finish_migration(self.mid)
            self.broker.rec.event(
                "migration_done", migration=self.mid, strategy="drain",
                old_tail=int(old_tail),
                keys=len(store.list_bounds(self.mid)))
            self.broker.cond.notify_all()

    # ------------------------------------------------------------- keyseg
    def _run_keyseg(self, m: dict[str, Any]) -> None:
        store = self.broker.store
        with self.broker.cond:
            store.update_phase(self.mid, "sweeping")
        while not self._stop.is_set():
            outcome = self._keyseg_step(m)
            if outcome == "done":
                return
            # 'advanced' -> a persisted transition happened, loop immediately;
            # 'waiting'  -> the step itself blocked briefly on cond.

    def _keyseg_step(self, m: dict[str, Any]) -> str:
        """One persisted state transition.

        Returns ``'done'`` when the migration finished, ``'advanced'`` after
        one seal/open transition, or ``'waiting'`` when all bounds are sealed
        and the worker slept until an ack (or the poll timeout).
        """
        store = self.broker.store
        topic = m["topic"]
        params = json.loads(m["params"])
        gid = params.get("group_id", "grp")
        planned = [str(k) for k in (params.get("key_order") or [])]
        partitions = int(m["partitions"])

        with self.broker.cond:
            if self._stop.is_set():
                raise RuntimeError("migration stopped by broker close")

            bounds = store.list_bounds(self.mid)  # ORDER BY sealed_ns, key
            bound_keys = {b["key"] for b in bounds}

            # Priority 1: open the oldest sealed key whose old segment is
            # fully acknowledged (leases and late acks included).
            due = None
            for b in bounds:
                if b["state"] != "sealed":
                    continue
                if store.count_unacked_before(
                        topic, gid, LEGACY_LOG, int(b["old_cut"]),
                        key=b["key"]) == 0:
                    due = b
                    break
            if due is not None:
                wait_ms = max(0.0,
                              (now_ns() - int(due["sealed_ns"])) / 1_000_000.0)
                store.mark_bound_open(self.mid, due["key"], wait_ms, now_ns())
                self.broker.rec.record_key_gate_wait(due["key"], wait_ms)
                self.broker.rec.event("key_open", migration=self.mid,
                                     key=due["key"], old_cut=due["old_cut"],
                                     new_log=due["new_log"],
                                     wait_ms=round(wait_ms, 3))
                self.broker.cond.notify_all()
                return "advanced"

            # Priority 2: install the next missing boundary.  Planned keys
            # (supplied by the workload) come first so keys that have not
            # produced yet still switch routing at migration start; keys
            # discovered only in the old log are appended afterwards.
            candidates = list(planned)
            for k in store.distinct_keys(topic, LEGACY_LOG):
                if k not in candidates:
                    candidates.append(k)
            nxt = next((k for k in candidates if k not in bound_keys), None)
            if nxt is not None:
                # tail capture + boundary insert happen in this same critical
                # section as the route decision in Broker.produce, so no write
                # for this key can land on either side of the cut incorrectly.
                cut = store.tail_offset(topic, LEGACY_LOG)
                new_log = partition_log_id(nxt, partitions)
                store.insert_bound(self.mid, topic, nxt, LEGACY_LOG, cut,
                                   new_log, "sealed", now_ns())
                self.broker.rec.event("key_seal", migration=self.mid, key=nxt,
                                      old_cut=cut, new_log=new_log)
                self.broker.cond.notify_all()
                return "advanced"

            # Priority 3: every candidate key has a boundary and all are open.
            if not any(b["state"] == "sealed" for b in bounds):
                rv = store.candidate_gen1(topic)
                if rv is not None and rv["status"] != "active":
                    store.activate_route(int(rv["version"]))
                store.finish_migration(self.mid)
                self.broker.rec.event(
                    "migration_done", migration=self.mid, strategy="keyseg",
                    keys=len(bounds),
                    total_gate_wait_ms=round(
                        sum(float(b["wait_ms"] or 0.0) for b in bounds), 3))
                self.broker.cond.notify_all()
                return "done"

            # All boundaries are sealed; nothing is drainable yet.  Sleep until
            # an ack's notify_all wakes us or the short poll elapses.
            self.broker.cond.wait(timeout=0.2)
            return "waiting"
