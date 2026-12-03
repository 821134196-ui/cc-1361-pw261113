"""Prefetch consumer with delayed acks and simulated crashes.

A consumer instance runs one fetch/process/ack loop with a prefetch window:
each fetch leases up to ``prefetch`` messages durably (status ``leased``), so
while the loop works through a batch the rest are "prefetched but unacked" and
remain owned by this consumer generation.

``handler`` performs the (idempotent) business processing; ``ack_delay`` lets a
message's acknowledgement arrive late.  Raising :class:`ConsumerCrash` from the
handler simulates an abrupt death: the loop exits without acking, and a later
``Consumer(start_takeover=True)`` reclaims the leases via
:meth:`Broker.takeover`.
"""

from __future__ import annotations

import threading
import time
from typing import Callable, Optional

from .errors import ConsumerCrash
from .metrics import Metrics


class Consumer:
    def __init__(self, broker, topic: str, group_id: str, consumer_id: str,
                 handler: Callable, prefetch: int = 8,
                 lease_ms: int = 120_000,
                 ack_delay: Optional[Callable[[object], float]] = None,
                 metrics: Optional[Metrics] = None,
                 idle_poll_s: float = 0.005,
                 crash_batch: Optional[int] = None):
        self.broker = broker
        self.topic = topic
        self.group_id = group_id
        self.consumer_id = consumer_id
        self.handler = handler
        self.prefetch = prefetch
        self.lease_ms = lease_ms
        self.ack_delay_fn = ack_delay
        self.metrics = metrics
        self.idle_poll_s = idle_poll_s
        # If set (1-based), die at the start of this fetched batch, before its
        # first handler call; the whole prefetched batch stays leased.
        self.crash_batch = crash_batch

        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.crashed = False
        self.crash_delivery = None
        self.crash_error: Optional[ConsumerCrash] = None
        self.batches = 0
        self.delivered = 0
        self.acks = 0

    def start(self, takeover: bool = False) -> None:
        if takeover:
            result = self.broker.takeover(self.group_id, self.topic)
            if self.metrics is not None:
                self.metrics.event(
                    "consumer_takeover", consumer=self.consumer_id,
                    epoch=result.epoch, reclaimed=result.reclaimed)
        self._thread = threading.Thread(
            target=self._run, name=f"consumer-{self.consumer_id}", daemon=True)
        self._thread.start()
        if self.metrics is not None:
            self.metrics.event("consumer_start", consumer=self.consumer_id,
                               takeover=takeover, prefetch=self.prefetch)

    def stop(self, timeout: float = 10.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)

    def join(self, timeout: float = 30.0) -> None:
        if self._thread is not None:
            self._thread.join(timeout=timeout)

    @property
    def alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def _record_crash(self, delivery, at_batch: Optional[int] = None,
                      batch_size: Optional[int] = None) -> None:
        """Mark this consumer generation dead and emit the crash event."""
        crash = ConsumerCrash(delivery)
        self.crashed = True
        self.crash_delivery = delivery
        self.crash_error = crash
        if self.metrics is not None:
            data = dict(consumer=self.consumer_id, key=delivery.key,
                        seq=delivery.seq, log=delivery.log_id,
                        offset=delivery.offset,
                        delivery=delivery.delivery_id, epoch=delivery.epoch)
            if at_batch is not None:
                data["at_batch"] = at_batch
                data["batch_size"] = batch_size
                data["phase"] = "batch_start"
            self.metrics.event("consumer_crash", **data)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                batch = self.broker.fetch(
                    self.topic, self.group_id, self.consumer_id,
                    max_messages=self.prefetch, lease_ms=self.lease_ms)
            except Exception as exc:  # noqa: BLE001 - keep loop alive
                if self.metrics is not None:
                    self.metrics.event("consumer_fetch_error",
                                       consumer=self.consumer_id,
                                       error=f"{type(exc).__name__}: {exc}"[:160])
                self._stop.wait(0.02)
                continue

            if not batch:
                self._stop.wait(self.idle_poll_s)
                continue

            self.batches += 1
            self.delivered += len(batch)

            # Deterministic batch-boundary crash: the entire fetched batch is
            # still leased (nothing acked yet), so takeover reclaims exactly
            # ``prefetch`` messages and redelivers them.
            if (self.crash_batch is not None
                    and self.batches == self.crash_batch):
                self._record_crash(batch[0], at_batch=self.batches,
                                   batch_size=len(batch))
                return

            for delivery in batch:
                if self._stop.is_set():
                    return
                try:
                    self.handler(delivery)
                except ConsumerCrash as crash:
                    self.crashed = True
                    self.crash_delivery = crash.delivery
                    self.crash_error = crash
                    if self.metrics is not None:
                        self.metrics.event(
                            "consumer_crash", consumer=self.consumer_id,
                            key=crash.delivery.key, seq=crash.delivery.seq,
                            log=crash.delivery.log_id,
                            offset=crash.delivery.offset,
                            delivery=crash.delivery.delivery_id,
                            epoch=crash.delivery.epoch)
                    return

                delay = self.ack_delay_fn(delivery) if self.ack_delay_fn else 0.0
                if delay > 0:
                    time.sleep(delay)
                try:
                    ack_result = self.broker.ack(
                        self.group_id, delivery.log_id, delivery.offset,
                        delivery_id=delivery.delivery_id,
                        epoch=delivery.epoch)
                    self.acks += 1
                    if ack_result.late_stale_epoch and self.metrics is not None:
                        self.metrics.event(
                            "consumer_late_ack", consumer=self.consumer_id,
                            key=delivery.key, seq=delivery.seq)
                except Exception as exc:  # noqa: BLE001
                    if self.metrics is not None:
                        self.metrics.event("consumer_ack_error",
                                           consumer=self.consumer_id,
                                           error=f"{type(exc).__name__}: {exc}"[:160])
