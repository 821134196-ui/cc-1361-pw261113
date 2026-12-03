"""Lightweight thread-safe metrics / timeline recorder.

Everything is measured with :func:`time.perf_counter` for durations; wall-clock
nanoseconds for persisted rows use ``time.time_ns`` at the store layer.
"""

from __future__ import annotations

import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Metrics:
    label: str = "run"
    t0: float = field(default_factory=time.perf_counter)
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    events: list[dict[str, Any]] = field(default_factory=list)
    counters: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    produce_wait_ms: list[float] = field(default_factory=list)
    key_gate_waits_ms: list[tuple[str, float]] = field(default_factory=list)
    producer_attempts: int = 0
    producer_retries: int = 0

    def reset_clock(self) -> None:
        self.t0 = time.perf_counter()

    def event(self, kind: str, **data: Any) -> dict[str, Any]:
        ev = {"t_ms": round((time.perf_counter() - self.t0) * 1000.0, 3),
              "kind": kind, "data": data}
        with self.lock:
            self.events.append(ev)
            self.counters[kind] += 1
        return ev

    def count(self, name: str, n: int = 1) -> None:
        with self.lock:
            self.counters[name] += n

    def record_produce_wait(self, wait_ms: float) -> None:
        if wait_ms > 0:
            with self.lock:
                self.produce_wait_ms.append(wait_ms)

    def record_key_gate_wait(self, key: str, wait_ms: float) -> None:
        with self.lock:
            self.key_gate_waits_ms.append((key, wait_ms))

    def timeline(self, kind: str) -> list[dict[str, Any]]:
        with self.lock:
            return [e for e in self.events if e["kind"] == kind]

    def first_t(self, kind: str) -> float | None:
        evs = self.timeline(kind)
        return evs[0]["t_ms"] if evs else None

    def last_t(self, kind: str) -> float | None:
        evs = self.timeline(kind)
        return evs[-1]["t_ms"] if evs else None

    def summary(self) -> dict[str, Any]:
        with self.lock:
            waits = list(self.produce_wait_ms)
            gates = list(self.key_gate_waits_ms)
        gate_vals = [w for _, w in gates]
        return {
            "event_counts": dict(self.counters),
            "produce_wait_calls": len(waits),
            "produce_wait_total_ms": round(sum(waits), 3),
            "produce_wait_max_ms": round(max(waits), 3) if waits else 0.0,
            "key_gate_count": len(gates),
            "key_gate_wait_total_ms": round(sum(gate_vals), 3),
            "key_gate_wait_max_ms": round(max(gate_vals), 3) if gate_vals else 0.0,
            "key_gate_wait_p95_ms": round(sorted(gate_vals)[int(0.95 * (len(gate_vals) - 1))], 3)
            if gate_vals else 0.0,
        }
