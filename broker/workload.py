"""Deterministic workload generation, fault scripts and order auditing.

The workload is a fixed set of business events ``(key, seq)`` where ``seq`` is
the per-key monotonic business sequence.  A seeded :class:`FaultPlan` assigns
producer transient failures (before/after commit), consumer late-ack delays,
per-message handling latency and the crash point.  The *same* workload and fault
plan is replayed by both migration strategies so the A/B comparison is
controlled.
"""

from __future__ import annotations

import json
import random
import threading
from dataclasses import dataclass, field
from typing import Optional

from .hashing import LEGACY_LOG


@dataclass(frozen=True)
class WorkEvent:
    idx: int
    key: str
    seq: int
    idem_key: str
    payload: str


@dataclass
class FaultPlan:
    seed: int
    crash_after: int
    crash_enabled: bool = True
    fail_before: dict[tuple[str, int], int] = field(default_factory=dict)
    fail_after: dict[tuple[str, int], int] = field(default_factory=dict)
    late_ack_ms: dict[tuple[str, int], float] = field(default_factory=dict)
    handle_ms: dict[tuple[str, int], float] = field(default_factory=dict)

    def fail_before_commit(self, key: str, seq: int, attempt: int) -> bool:
        # Scripted failure happens on the first attempt only; the retry succeeds.
        return attempt == 1 and (key, seq) in self.fail_before

    def fail_after_commit(self, key: str, seq: int, attempt: int) -> bool:
        return attempt == 1 and (key, seq) in self.fail_after

    def late_delay_s(self, key: str, seq: int) -> float:
        return self.late_ack_ms.get((key, seq), 0.0) / 1000.0

    def handle_latency_s(self, key: str, seq: int) -> float:
        return self.handle_ms.get((key, seq), 0.0) / 1000.0

    def fault_counts(self) -> dict[str, int]:
        return {
            "producer_before_commit_failures": len(self.fail_before),
            "producer_after_commit_failures": len(self.fail_after),
            "late_ack_messages": len(self.late_ack_ms),
            "crash_after_handler": self.crash_after if self.crash_enabled else 0,
        }


@dataclass
class Workload:
    seed: int
    n_keys: int
    per_key: int
    events: list[WorkEvent]
    fault: FaultPlan

    @property
    def total(self) -> int:
        return len(self.events)

    def keys(self) -> list[str]:
        return sorted({e.key for e in self.events})

    def events_for_key(self, key: str) -> list[WorkEvent]:
        return [e for e in self.events if e.key == key]


def default_crash_after(total: int) -> int:
    """First handler invocation of a fresh prefetch batch (~28% progress).

    Batches are ``prefetch=8``; choosing ``1 mod 8`` makes the crash leave the
    whole current batch (8 leases) unacked.
    """
    target = int(total * 0.28)
    n = (target // 8) * 8 + 1
    return max(9, min(n, total - 8))


def build_workload(seed: int = 20261203, n_keys: int = 48, per_key: int = 48,
                   late_count: Optional[int] = None, fail_pairs: int = 8,
                   late_range_ms: tuple[float, float] = (60.0, 220.0),
                   handle_range_ms: tuple[float, float] = (0.1, 0.8),
                   crash_enabled: bool = True) -> Workload:
    """Build the deterministic event stream and its fault script."""
    rng = random.Random(seed)
    events: list[WorkEvent] = []
    idx = 0
    # seq outer, key inner: the natural interleaving of a topic whose keys
    # each carry an ordered business sequence.
    for seq in range(1, per_key + 1):
        for ki in range(n_keys):
            key = f"key-{ki:04d}"
            payload = json.dumps(
                {"idx": idx, "key": key, "seq": seq, "seed": seed},
                separators=(",", ":"))
            events.append(WorkEvent(
                idx=idx, key=key, seq=seq,
                idem_key=f"evt-{seed}-{key}-{seq}", payload=payload))
            idx += 1

    total = len(events)
    all_positions = list(range(total))
    if late_count is None:
        late_count = max(8, n_keys // 2)
    late_positions = set(rng.sample(all_positions, min(late_count, total)))
    late_ack_ms: dict[tuple[str, int], float] = {}
    handle_ms: dict[tuple[str, int], float] = {}
    for e in events:
        handle_ms[(e.key, e.seq)] = rng.uniform(*handle_range_ms)
        if e.idx in late_positions:
            late_ack_ms[(e.key, e.seq)] = rng.uniform(*late_range_ms)

    remaining = [i for i in all_positions if i not in late_positions]
    fail_positions = rng.sample(remaining, min(fail_pairs * 2, len(remaining)))
    fail_before = {}
    fail_after = {}
    for p in fail_positions[:fail_pairs]:
        e = events[p]
        fail_before[(e.key, e.seq)] = 1
    for p in fail_positions[fail_pairs:fail_pairs * 2]:
        e = events[p]
        fail_after[(e.key, e.seq)] = 1

    fault = FaultPlan(
        seed=seed,
        crash_after=default_crash_after(total),
        crash_enabled=crash_enabled,
        fail_before=fail_before,
        fail_after=fail_after,
        late_ack_ms=late_ack_ms,
        handle_ms=handle_ms,
    )
    return Workload(seed=seed, n_keys=n_keys, per_key=per_key,
                    events=events, fault=fault)


class OrderTracker:
    """Business-side idempotent processing ledger shared by all consumers.

    Standing in for the application's idempotency store (e.g. a dedup table):
    the first handler invocation for ``(key, seq)`` applies the side effect;
    later redeliveries are counted as duplicates.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.first_order: dict[tuple[str, int], int] = {}
        self.sequence: list[tuple[str, int, str, int, int, int]] = []
        # (key, seq, log_id, offset, processing_order, attempt)
        self.processed = 0
        self.duplicates = 0

    def record(self, delivery) -> bool:
        """Record a handler invocation. Returns True iff first application."""
        key, seq = delivery.key, delivery.seq
        with self.lock:
            self.processed += 1
            if (key, seq) in self.first_order:
                self.duplicates += 1
                return False
            order = self.processed
            self.first_order[(key, seq)] = order
            self.sequence.append((key, seq, delivery.log_id, delivery.offset,
                                 order, delivery.attempt))
            return True

    def distinct_count(self) -> int:
        with self.lock:
            return len(self.first_order)


def audit_order(tracker: OrderTracker, workload: Workload,
                routed: dict[tuple[str, int], tuple]) -> dict:
    """Verify end-to-end per-key order continuity across the split.

    Checks:
      1. every produced ``(key, seq)`` was first-processed exactly once-set;
      2. first-processing order per key is non-decreasing in business seq;
      3. for each key, every OLD-log event is first-processed before every
         NEW-partition event (the split boundary is bridged in order);
      4. each key's sequence is exactly 1..per_key with no gaps.
    """
    expected = {(e.key, e.seq) for e in workload.events}
    seen = set(tracker.first_order)
    missing = sorted(expected - seen)
    extra = sorted(seen - expected)

    by_key: dict[str, list[tuple[int, int, str]]] = {}
    for key, seq, log_id, _off, order, _att in tracker.sequence:
        by_key.setdefault(key, []).append((order, seq, log_id))

    order_violations: list[dict] = []
    boundary_violations: list[dict] = []
    gap_violations: list[str] = []

    for key in workload.keys():
        items = sorted(by_key.get(key, []))  # by first-processing order
        seqs = [s for _o, s, _l in items]
        for prev, cur in zip(seqs, seqs[1:]):
            if cur < prev:
                order_violations.append(
                    {"key": key, "processed_seq_order": seqs,
                     "inversion": [prev, cur]})
                break
        # Boundary continuity using the actual routed log of each event.
        marks: list[tuple[int, str, int]] = []
        for order, seq, observed_log in items:
            r = routed.get((key, seq))
            rlog = r[0] if r else observed_log
            phase = "old" if rlog == LEGACY_LOG else "new"
            marks.append((order, phase, seq))
        old_orders = [o for o, p, _s in marks if p == "old"]
        new_orders = [o for o, p, _s in marks if p == "new"]
        if old_orders and new_orders and max(old_orders) > min(new_orders):
            boundary_violations.append({
                "key": key,
                "old_last_process_order": max(old_orders),
                "new_first_process_order": min(new_orders),
            })
        expected_seqs = set(range(1, workload.per_key + 1))
        if set(seqs) != expected_seqs:
            gap_violations.append(key)

    ok = not (missing or extra or order_violations or boundary_violations
              or gap_violations)
    return {
        "ok": ok,
        "produced_events": workload.total,
        "distinct_processed": len(seen),
        "handler_invocations": tracker.processed,
        "duplicate_processed": tracker.duplicates,
        "missing_events": [{"key": k, "seq": s} for k, s in missing[:20]],
        "extra_events": [{"key": k, "seq": s} for k, s in extra[:20]],
        "order_violations": order_violations[:20],
        "boundary_violations": boundary_violations[:20],
        "sequence_gap_keys": gap_violations[:20],
        "keys_with_cross_boundary": sum(
            1 for key in workload.keys()
            if any((key, s) in routed and routed[(key, s)][0] != LEGACY_LOG
                   for s in range(1, workload.per_key + 1))
            and any((key, s) in routed and routed[(key, s)][0] == LEGACY_LOG
                    for s in range(1, workload.per_key + 1))),
    }
