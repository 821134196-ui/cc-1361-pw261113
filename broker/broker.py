"""The local message broker core.

A :class:`Broker` owns a durable :class:`~broker.store.Store` and a single
reentrant condition lock that serializes composite route/offset transitions.
All public methods are thread-safe and blocking-aware:

* ``produce`` blocks (and times its wait) while a ``drain`` migration holds the
  global write freeze; ``keyseg`` routing switches atomically per key and never
  blocks producers.
* ``fetch`` applies the per-key ordering gate of an in-flight key-segment
  migration.
* ``ack`` is idempotent per (group, log, offset) and tolerates late acks from
  superseded consumer epochs.
* ``takeover`` bumps the group epoch and reclaims every outstanding lease so a
  restarted consumer resumes from the durable cursor.
"""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any, Callable

from .errors import BrokerError
from .hashing import LEGACY_LOG, partition_log_id
from .metrics import Metrics
from .model import (AckResult, Delivery, Message, ProduceResult,
                    TakeoverResult)
from .store import Store, now_ns


class RouteDecision:
    __slots__ = ("log_id", "block")

    def __init__(self, log_id: str, block: bool = False):
        self.log_id = log_id
        self.block = block

    def __repr__(self) -> str:  # pragma: no cover
        return f"RouteDecision({self.log_id!r}, block={self.block})"


class Broker:
    def __init__(self, store: Store, recorder: Metrics | None = None):
        self.store = store
        self.rec = recorder or Metrics("broker")
        self.cond = threading.Condition(threading.RLock())
        self.closing = False
        self._managers: dict[str, Any] = {}
        self._manager_threads: list[threading.Thread] = []

    # ------------------------------------------------------------- lifecycle
    @classmethod
    def open(cls, path: str | Path, recorder: Metrics | None = None) -> "Broker":
        """Open (or create) a broker data directory and recover migrations.

        *path* may be a directory (the database lives at ``<path>/broker.db``)
        or an explicit ``*.db`` file path.  ``:memory:`` is also supported.
        """
        raw = str(path)
        if raw == ":memory:":
            db_path: str | Path = ":memory:"
        else:
            p = Path(raw)
            if p.suffix != ".db":
                p = p / "broker.db"
            p.parent.mkdir(parents=True, exist_ok=True)
            db_path = p
        store = Store(db_path)
        broker = cls(store, recorder)
        broker._recover()
        return broker

    def close(self, timeout: float = 5.0) -> None:
        with self.cond:
            self.closing = True
            managers = list(self._managers.values())
            self.cond.notify_all()
        for mgr in managers:
            try:
                mgr.stop(timeout=timeout)
            except Exception:
                pass
        self.store.close()

    def _recover(self) -> None:
        """Resume every migration left in 'running' by a previous process."""
        from .migration import MigrationManager  # avoid import cycle
        for m in self.store.running_migrations():
            mgr = MigrationManager(self, m["migration_id"], recovered=True)
            self._managers[m["migration_id"]] = mgr
            mgr.start()
        if self._managers:
            self.rec.event("broker_recovered",
                           migrations=list(self._managers.keys()))

    # ---------------------------------------------------------------- topics
    def create_topic(self, topic: str, partitions: int = 8) -> list[str]:
        with self.cond:
            return self.store.ensure_topic(topic, partitions)

    def split_topic(self, topic: str, partitions: int) -> dict[str, Any]:
        """Create the split partition logs and a generation-1 route version."""
        with self.cond:
            self.store.ensure_topic(topic, partitions)
            rv = self.store.candidate_gen1(topic)
            if rv is None or int(rv["partitions"] or 0) != partitions:
                vid = self.store.insert_route_version(
                    topic, 1, "key_hash", "candidate", partitions,
                    {"hash": "fnv1a32", "mapping": "key % partitions"})
                rv = self.store.active_route(topic)
                # active_route prefers active rows; fetch the candidate we made
                row = self.store.candidate_gen1(topic)
                return dict(row) if row else {"version": vid}
            return dict(rv)

    # -------------------------------------------------------------- routing
    def _route_locked(self, topic: str, key: str) -> RouteDecision:
        """Decision for a new produce; caller holds ``self.cond``."""
        mig = self.store.running_migration(topic)
        if mig is not None:
            if mig["strategy"] == "drain":
                # Global write freeze from 'freezing' until the barrier cuts over.
                if mig["phase"] in ("freezing", "draining", "cutover"):
                    return RouteDecision(LEGACY_LOG, block=True)
                return RouteDecision(LEGACY_LOG, block=False)
            # keyseg: a persisted per-key bound is the atomic handoff point.
            bound = self.store.get_bound(mig["migration_id"], topic, key)
            if bound is not None:
                return RouteDecision(bound["new_log"], block=False)
            return RouteDecision(LEGACY_LOG, block=False)
        route = self.store.active_route(topic)
        if route is not None and int(route["generation"]) >= 1:
            return RouteDecision(partition_log_id(key, int(route["partitions"])),
                                 block=False)
        return RouteDecision(LEGACY_LOG, block=False)

    # -------------------------------------------------------------- produce
    def produce(self, topic: str, key: str, seq: int, payload: str,
                idem_key: str | None = None,
                producer_id: str = "producer") -> ProduceResult:
        """Append one business event.

        Retries with the same ``idem_key`` return the original message
        (broker-side dedup) instead of appending a duplicate.
        """
        if idem_key is None:
            idem_key = f"{producer_id}|{topic}|{key}|{seq}"
        waited_ms = 0.0
        with self.cond:
            while True:
                if self.closing:
                    raise BrokerError("broker is closing")
                decision = self._route_locked(topic, key)
                if not decision.block:
                    break
                t0 = time.perf_counter()
                self.cond.wait(timeout=1.0)
                waited_ms += (time.perf_counter() - t0) * 1000.0

            existing = self.store.find_idem(topic, idem_key)
            if existing is not None:
                self.rec.event("produce_dedup", idem_key=idem_key,
                               key=key, seq=seq, log=existing["log_id"],
                               offset=existing["offset"], wait_ms=round(waited_ms, 3))
                if waited_ms > 0:
                    self.rec.record_produce_wait(waited_ms)
                return ProduceResult(Message.from_row(existing),
                                     deduplicated=True, wait_ms=waited_ms)

            msg_id = self.store.append_message(
                topic, decision.log_id, key, seq, idem_key, payload, now_ns())
            row = self.store.get_message_by_id(msg_id)
            assert row is not None
            self.rec.event("produce", key=key, seq=seq,
                           log=decision.log_id, offset=row["offset"],
                           wait_ms=round(waited_ms, 3), deduplicated=False)
            if waited_ms > 0:
                self.rec.record_produce_wait(waited_ms)
            return ProduceResult(Message.from_row(row),
                                 deduplicated=False, wait_ms=waited_ms)

    # ---------------------------------------------------------------- fetch
    def fetch(self, topic: str, group_id: str, consumer_id: str,
              max_messages: int = 8, lease_ms: int = 60_000) -> list[Delivery]:
        """Lease up to *max_messages* eligible messages for a consumer."""
        del consumer_id  # identity is carried by group epoch + delivery tokens
        with self.cond:
            self.store.ensure_group(group_id, topic)
            epoch = self._group_epoch(group_id)
            candidates = self.store.fetch_candidates(
                topic, group_id, now_ns(), max_messages, lease_ms)
            deliveries: list[Delivery] = []
            for row in candidates:
                leased = self.store.lease(group_id, topic, row, epoch,
                                          lease_ms, now_ns())
                cons = leased["consumption"]
                msg = Message.from_row(row)
                d = Delivery(message=msg, delivery_id=int(cons["delivery_id"]),
                             epoch=int(cons["epoch"]),
                             attempt=int(cons["attempt"]))
                self.rec.event("lease", group=group_id, key=msg.key, seq=msg.seq,
                               log=msg.log_id, offset=msg.offset,
                               delivery=d.delivery_id, epoch=d.epoch,
                               attempt=d.attempt)
                deliveries.append(d)
            return deliveries

    def _group_epoch(self, group_id: str) -> int:
        row = self.store.conn.execute(
            "SELECT epoch FROM groups WHERE group_id=?", (group_id,)).fetchone()
        return int(row["epoch"]) if row else 1

    # ------------------------------------------------------------------ ack
    def ack(self, group_id: str, log_id: str, offset: int,
            delivery_id: int | None = None, epoch: int | None = None) -> AckResult:
        """Acknowledge one message. Idempotent and tolerant of stale epochs."""
        with self.cond:
            topic = self._topic_from_consumption(group_id, log_id, offset)
            if topic is None:
                topic = self._topic_of_log(log_id)
            if topic is None:
                return AckResult(acked=False)
            cons = self.store.get_consumption(group_id, topic, log_id, offset)
            ts = now_ns()
            if cons is None:
                self.store.add_event(group_id, topic, log_id, offset,
                                     "duplicate_ack", ts, delivery_id, epoch)
                return AckResult(acked=False, already_acked=True)
            if cons["state"] == "acked":
                self.store.add_event(group_id, topic, log_id, offset,
                                     "duplicate_ack", ts, delivery_id, epoch,
                                     detail="already acked")
                self.rec.event("ack_duplicate", group=group_id, log=log_id,
                               offset=offset)
                return AckResult(acked=True, already_acked=True,
                                 cursor_offset=self._cursor_after_ack(
                                     group_id, topic, log_id))
            stale = epoch is not None and int(epoch) != int(cons["epoch"])
            self.store.mark_acked(group_id, topic, log_id, offset, ts)
            self.store.add_event(group_id, topic, log_id, offset, "acked", ts,
                                 delivery_id=delivery_id or cons["delivery_id"],
                                 epoch=epoch or cons["epoch"],
                                 attempt=cons["attempt"])
            if stale:
                # A late ack from a consumer generation superseded by takeover.
                self.store.add_event(group_id, topic, log_id, offset,
                                     "late_ack", ts, delivery_id, epoch,
                                     detail=f"current_epoch={cons['epoch']}")
                self.rec.event("late_ack", group=group_id, log=log_id,
                               offset=offset, old_epoch=epoch,
                               current_epoch=cons["epoch"])
            cursor = self._cursor_after_ack(group_id, topic, log_id)
            self.rec.event("ack", group=group_id, log=log_id, offset=offset,
                           attempt=cons["attempt"], late=stale)
            self.cond.notify_all()  # release migration drain waiters
            return AckResult(acked=True, late_stale_epoch=stale,
                             cursor_offset=cursor)

    def _topic_of_log(self, log_id: str) -> str | None:
        row = self.store.conn.execute(
            "SELECT topic FROM logs WHERE log_id=? LIMIT 1", (log_id,)).fetchone()
        return row["topic"] if row else None

    def _topic_from_consumption(self, group_id: str, log_id: str,
                                offset: int) -> str | None:
        row = self.store.conn.execute(
            "SELECT topic FROM consumption WHERE group_id=? AND log_id=? "
            "AND offset=?", (group_id, log_id, offset)).fetchone()
        return row["topic"] if row else None

    def _cursor_after_ack(self, group_id: str, topic: str,
                          log_id: str) -> int:
        first = self.store.first_unacked_offset(topic, group_id, log_id)
        tail = self.store.tail_offset(topic, log_id)
        committed = first if first is not None else tail
        self.store.update_cursor(group_id, topic, log_id, committed, now_ns())
        return committed

    # ------------------------------------------------------------- takeover
    def takeover(self, group_id: str, topic: str | None = None) -> TakeoverResult:
        """Bump the consumer epoch and reclaim all leased messages."""
        with self.cond:
            if topic is None:
                row = self.store.conn.execute(
                    "SELECT topic FROM groups WHERE group_id=?",
                    (group_id,)).fetchone()
                topic = row["topic"] if row else "orders"
            self.store.ensure_group(group_id, topic)
            epoch = self.store.bump_epoch(group_id)
            reclaimed = self.store.reclaim_leased(group_id)
            self.rec.event("takeover", group=group_id, epoch=epoch,
                           reclaimed=len(reclaimed))
            self.cond.notify_all()
            return TakeoverResult(group_id=group_id, epoch=epoch,
                                 reclaimed=len(reclaimed))

    def cursor(self, group_id: str, topic: str) -> dict[str, int]:
        with self.cond:
            return self.store.cursor_map(group_id, topic)

    def backlog(self, group_id: str, topic: str) -> dict[str, dict]:
        with self.cond:
            return self.store.consumption_summary(group_id, topic)

    # ------------------------------------------------------------ migration
    def start_migration(self, topic: str, strategy: str, group_id: str = "grp",
                        partitions: int = 8,
                        key_order: list[str] | None = None) -> str:
        """Create and launch a restartable migration; returns migration id."""
        from .migration import MigrationManager
        if strategy not in ("drain", "keyseg"):
            raise BrokerError(f"unknown strategy {strategy!r}")
        with self.cond:
            existing = self.store.running_migration(topic)
            if existing is not None:
                raise BrokerError(
                    f"topic {topic!r} already has running migration "
                    f"{existing['migration_id']}")
            self.store.ensure_topic(topic, partitions)
            if self.store.candidate_gen1(topic) is None:
                self.store.insert_route_version(
                    topic, 1, "key_hash", "candidate", partitions,
                    {"hash": "fnv1a32", "mapping": "key % partitions"})
            mid = self.store.new_migration_id()
            params = {"group_id": group_id, "key_order": key_order or []}
            self.store.insert_migration(mid, topic, strategy, partitions, params)
            mgr = MigrationManager(self, mid, recovered=False)
            self._managers[mid] = mgr
            mgr.start()
            self._manager_threads.append(mgr.thread)
            self.rec.event("migration_start", migration=mid, strategy=strategy,
                           group=group_id, partitions=partitions)
            return mid

    def wait_migration(self, migration_id: str, timeout: float = 180.0):
        deadline = time.perf_counter() + timeout
        with self.cond:
            while True:
                m = self.store.get_migration(migration_id)
                if m is None:
                    raise BrokerError(f"unknown migration {migration_id}")
                if m["status"] != "running":
                    if m["status"] == "failed":
                        raise BrokerError(
                            f"migration {migration_id} failed: {m['error']}")
                    return m
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    raise BrokerError(
                        f"migration {migration_id} timed out after {timeout}s "
                        f"(phase={m['phase']})")
                self.cond.wait(timeout=min(0.25, remaining))

    def fail_migration(self, migration_id: str, error: str) -> None:
        with self.cond:
            self.store.fail_migration(migration_id, error)
            self.cond.notify_all()
