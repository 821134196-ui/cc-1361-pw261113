"""Retrying producer with client idempotency keys and fault injection."""

from __future__ import annotations

import time
from dataclasses import replace
from typing import Callable, Optional

from .errors import TransientProduceError
from .metrics import Metrics
from .model import ProduceResult
from .workload import FaultPlan, WorkEvent


class Producer:
    """Sends events through a :class:`Broker`.

    Every event carries a stable ``idem_key`` (``evt-<seed>-<key>-<seq>``), so
    a retry after a lost response is deduplicated broker-side.  The optional
    :class:`FaultPlan` injects one transient failure on the first attempt of
    scripted events, either before the commit (no message exists) or after the
    commit (the response is lost, exercising dedup).
    """

    def __init__(self, broker, topic: str, producer_id: str,
                 fault: Optional[FaultPlan] = None,
                 metrics: Optional[Metrics] = None,
                 max_attempts: int = 6, backoff_s: float = 0.01,
                 pace_s: float = 0.0):
        self.broker = broker
        self.topic = topic
        self.producer_id = producer_id
        self.fault = fault
        self.metrics = metrics
        self.max_attempts = max_attempts
        self.backoff_s = backoff_s
        self.pace_s = pace_s

    def send(self, event: WorkEvent) -> ProduceResult:
        attempts = 0
        while True:
            attempts += 1
            try:
                if self.fault is not None and self.fault.fail_before_commit(
                        event.key, event.seq, attempts):
                    raise TransientProduceError(
                        f"{self.producer_id}: simulated connection failure "
                        f"before commit for {event.idem_key} (attempt {attempts})")

                result = self.broker.produce(
                    self.topic, event.key, event.seq, event.payload,
                    idem_key=event.idem_key, producer_id=self.producer_id)

                if self.fault is not None and self.fault.fail_after_commit(
                        event.key, event.seq, attempts):
                    raise TransientProduceError(
                        f"{self.producer_id}: simulated response loss after "
                        f"commit for {event.idem_key} (attempt {attempts})")

                if self.pace_s:
                    time.sleep(self.pace_s)
                return replace(result, attempts=attempts)

            except TransientProduceError as exc:
                if self.metrics is not None:
                    self.metrics.producer_retries += 1
                    self.metrics.event(
                        "producer_retry", producer=self.producer_id,
                        key=event.key, seq=event.seq, attempt=attempts,
                        error=str(exc)[:160])
                if attempts >= self.max_attempts:
                    raise
                # Deterministic exponential backoff with a small floor.
                time.sleep(self.backoff_s * (2 ** (attempts - 1)))
