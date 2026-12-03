"""Scenario runner: replay one workload + fault script under one strategy.

Also hosts :func:`run_benchmark` (the controlled A/B comparison) and
:func:`run_drill` (restartable migration + cursor takeover + late ack drill).
"""

from __future__ import annotations

import json
import shutil
import tempfile
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .consumer import Consumer
from .errors import ConsumerCrash
from .metrics import Metrics
from .producer import Producer
from .reconcile import reconcile
from .broker import Broker
from .workload import (OrderTracker, Workload, audit_order, build_workload,
                       default_crash_after)


@dataclass
class ScenarioConfig:
    strategy: str                       # 'drain' | 'keyseg'
    workdir: str
    workload: Workload
    group_id: str = "grp"
    topic: str = "orders"
    partitions: int = 8
    prefetch: int = 8
    producer_shards: int = 4
    trigger_fraction: float = 0.25
    lease_ms: int = 120_000
    pace_s: float = 0.0002
    backoff_s: float = 0.005
    consume_timeout_s: float = 120.0
    migration_timeout_s: float = 180.0
    label: str = ""
    cleanup: bool = False
    # 0 = crash inside the handler at FaultPlan.crash_after (legacy path used
    # by unit tests); >0 = C1 crashes at the start of this fetched batch so the
    # whole prefetch window is deterministically left leased for takeover.
    crash_batch: int = 0


@dataclass
class ScenarioResult:
    strategy: str
    label: str
    workdir: str
    ok: bool
    error: str | None
    config: dict[str, Any]
    metrics: dict[str, Any]
    timeline_ms: dict[str, Any]
    faults: dict[str, int]
    audit: dict[str, Any]
    reconcile: dict[str, Any]
    delivery: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class _Progress:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.value = 0
        self.cond = threading.Condition(self.lock)

    def inc(self, n: int = 1) -> None:
        with self.cond:
            self.value += n
            self.cond.notify_all()

    def wait_until(self, target: int, timeout: float) -> bool:
        deadline = time.perf_counter() + timeout
        with self.cond:
            while self.value < target:
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    return False
                self.cond.wait(timeout=min(0.1, remaining))
            return True


def _count_lease_attempts(metrics: Metrics) -> tuple[int, int]:
    leases = [e for e in metrics.events if e["kind"] == "lease"]
    total = len(leases)
    redeliveries = sum(1 for e in leases if int(e["data"].get("attempt", 1)) > 1)
    return total, redeliveries


def _wait_all_drained(broker: Broker, group_id: str, topic: str,
                       tracker: OrderTracker, total: int,
                       timeout_s: float) -> bool:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        backlog = broker.backlog(group_id, topic)
        unacked = sum(int(v["unacked"]) for v in backlog.values())
        if tracker.distinct_count() >= total and unacked == 0:
            return True
        time.sleep(0.02)
    return False


def run_scenario(cfg: ScenarioConfig) -> ScenarioResult:
    """Run the full validated scenario for one strategy."""
    wl = cfg.workload
    metrics = Metrics(label=f"{cfg.strategy}-{cfg.label}")
    t_wall0 = time.perf_counter()
    broker = Broker.open(cfg.workdir, metrics)
    producer_errors: list[str] = []
    routed: dict[tuple[str, int], tuple] = {}
    routed_lock = threading.Lock()
    progress = _Progress()
    tracker = OrderTracker()
    crash_gate = {"fired": False}
    c2: Consumer | None = None

    def handler(delivery) -> None:
        lat = wl.fault.handle_latency_s(delivery.key, delivery.seq)
        if lat > 0:
            time.sleep(lat)
        first = tracker.record(delivery)
        metrics.event("business_handle", key=delivery.key, seq=delivery.seq,
                      attempt=delivery.attempt, first_apply=first)
        if (cfg.crash_batch == 0 and wl.fault.crash_enabled
                and not crash_gate["fired"]
                and tracker.processed >= wl.fault.crash_after):
            crash_gate["fired"] = True
            metrics.event("fault_crash_trigger",
                          at_processed=tracker.processed,
                          key=delivery.key, seq=delivery.seq)
            raise ConsumerCrash(delivery)

    def ack_delay(delivery) -> float:
        return wl.fault.late_delay_s(delivery.key, delivery.seq)

    try:
        broker.create_topic(cfg.topic, cfg.partitions)

        c1 = Consumer(broker, cfg.topic, cfg.group_id, "consumer-1", handler,
                      prefetch=cfg.prefetch, lease_ms=cfg.lease_ms,
                      ack_delay=ack_delay, metrics=metrics,
                      crash_batch=cfg.crash_batch or None)
        c1.start()

        # Watchdog: as soon as C1 dies from the injected crash, bring up C2
        # with a cursor takeover.  This must not wait for producer joins: a
        # crash can occur before the migration trigger, and a drain barrier
        # needs a live consumer regardless.
        c2_holder: dict[str, Consumer] = {}

        def _failover_supervisor() -> None:
            c1.join(timeout=120.0)
            if c1.crashed and "c2" not in c2_holder:
                metrics.event("failover_start", consumer="consumer-1",
                              epoch_hint=c1.crash_delivery.epoch
                              if c1.crash_delivery else None)
                c2 = Consumer(broker, cfg.topic, cfg.group_id, "consumer-2",
                              handler, prefetch=cfg.prefetch,
                              lease_ms=cfg.lease_ms, ack_delay=ack_delay,
                              metrics=metrics)
                c2.start(takeover=True)
                c2_holder["c2"] = c2

        supervisor = threading.Thread(target=_failover_supervisor,
                                     name="failover-supervisor", daemon=True)
        supervisor.start()

        # Producers sharded by key: each shard sends its keys' sequences in
        # order, so per-key produce ordering is preserved even with retries.
        keys = wl.keys()
        shards = [keys[i::cfg.producer_shards]
                  for i in range(cfg.producer_shards)]
        threads: list[threading.Thread] = []

        def shard_worker(si: int, shard_keys: list[str]) -> None:
            producer = Producer(broker, cfg.topic, f"producer-{si}",
                                fault=wl.fault, metrics=metrics,
                                backoff_s=cfg.backoff_s, pace_s=cfg.pace_s)
            for key in shard_keys:
                for ev in wl.events_for_key(key):  # seq ascending
                    try:
                        res = producer.send(ev)
                    except Exception as exc:  # noqa: BLE001
                        producer_errors.append(
                            f"producer-{si} {key}#{ev.seq}: "
                            f"{type(exc).__name__}: {exc}")
                        metrics.event("producer_fatal", key=key, seq=ev.seq,
                                      error=str(exc)[:200])
                        return
                    with routed_lock:
                        routed[(key, ev.seq)] = (
                            res.log_id, res.offset, res.deduplicated,
                            res.attempts)
                    progress.inc()

        for si, sk in enumerate(shards):
            t = threading.Thread(target=shard_worker, args=(si, sk),
                                 name=f"producer-shard-{si}", daemon=True)
            t.start()
            threads.append(t)

        trigger = max(1, int(wl.total * cfg.trigger_fraction))
        if not progress.wait_until(trigger, timeout=60.0):
            raise RuntimeError(
                f"produce trigger {trigger} not reached "
                f"(progress={progress.value})")
        metrics.event("migration_trigger", produced=progress.value,
                      trigger=trigger, elapsed_ms=round(
                          (time.perf_counter() - t_wall0) * 1000, 2))

        mid = broker.start_migration(
            cfg.topic, cfg.strategy, group_id=cfg.group_id,
            partitions=cfg.partitions, key_order=keys)

        for t in threads:
            t.join(timeout=120.0)
        producer_wall_ms = (time.perf_counter() - t_wall0) * 1000
        if any(t.is_alive() for t in threads):
            raise TimeoutError("producer shards did not finish in time")
        if producer_errors:
            raise RuntimeError(f"producer failures: {producer_errors[:3]}")

        # Wait for the failover watchdog to finish bringing C2 up if C1 crashed.
        supervisor.join(timeout=15.0)
        c2 = c2_holder.get("c2")
        if c1.crashed and c2 is None:
            # Safety net: supervisor did not start it in time.
            c2 = Consumer(broker, cfg.topic, cfg.group_id, "consumer-2",
                          handler, prefetch=cfg.prefetch,
                          lease_ms=cfg.lease_ms, ack_delay=ack_delay,
                          metrics=metrics)
            c2.start(takeover=True)

        migration = broker.wait_migration(mid, timeout=cfg.migration_timeout_s)

        drained = _wait_all_drained(
            broker, cfg.group_id, cfg.topic, tracker, wl.total,
            cfg.consume_timeout_s)
        consume_wall_ms = (time.perf_counter() - t_wall0) * 1000
        if not drained:
            backlog = broker.backlog(cfg.group_id, cfg.topic)
            raise TimeoutError(
                f"consumption did not drain: distinct={tracker.distinct_count()} "
                f"total={wl.total} backlog={json.dumps(backlog)[:500]}")

        c1.stop(timeout=10)
        if c2 is not None:
            c2.stop(timeout=10)

        audit = audit_order(tracker, wl, routed)
        rec_report = reconcile(broker, cfg.group_id, cfg.topic, mid)

        lease_total, redeliveries = _count_lease_attempts(metrics)
        dedup_hits = metrics.counters.get("produce_dedup", 0)
        late_ack_events = metrics.counters.get("late_ack", 0) + \
            metrics.counters.get("consumer_late_ack", 0)

        start_ev = metrics.timeline("migration_start")
        done_ev = metrics.timeline("migration_done")
        trig_ev = metrics.timeline("migration_trigger")
        timeline_ms = {
            "scenario_wall_ms": round((time.perf_counter() - t_wall0) * 1000, 2),
            "producer_phase_wall_ms": round(producer_wall_ms, 2),
            "consume_phase_wall_ms": round(consume_wall_ms, 2),
            "migration_trigger_t_ms": trig_ev[0]["t_ms"] if trig_ev else None,
            "migration_start_t_ms": start_ev[0]["t_ms"] if start_ev else None,
            "migration_done_t_ms": done_ev[0]["t_ms"] if done_ev else None,
            "migration_wall_ms": round(
                (done_ev[0]["t_ms"] - start_ev[0]["t_ms"]), 2)
            if start_ev and done_ev else None,
            "drain_freeze_t_ms": (metrics.timeline("drain_freeze")[0]["t_ms"]
                                  if metrics.timeline("drain_freeze") else None),
            "crash_t_ms": (metrics.timeline("consumer_crash")[0]["t_ms"]
                           if metrics.timeline("consumer_crash") else None),
            "takeover_t_ms": (metrics.timeline("consumer_takeover")[0]["t_ms"]
                              if metrics.timeline("consumer_takeover") else None),
            "failover_reclaimed": (metrics.timeline("consumer_takeover")[0]["data"]
                                   .get("reclaimed")
                                   if metrics.timeline("consumer_takeover") else 0),
            "migration_status": migration["status"],
            "migration_phase": migration["phase"],
        }

        summary = metrics.summary()
        result = ScenarioResult(
            strategy=cfg.strategy, label=cfg.label, workdir=cfg.workdir,
            ok=bool(audit["ok"] and rec_report["ok"]),
            error=None,
            config={"seed": wl.seed, "n_keys": wl.n_keys,
                    "per_key": wl.per_key, "events": wl.total,
                    "partitions": cfg.partitions, "prefetch": cfg.prefetch,
                    "producer_shards": cfg.producer_shards,
                    "trigger_fraction": cfg.trigger_fraction},
            metrics=summary,
            timeline_ms=timeline_ms,
            faults=wl.fault.fault_counts(),
            audit=audit,
            reconcile={"ok": rec_report["ok"],
                       "checks_failed": [c for c in rec_report["checks"]
                                         if not c["ok"]],
                       "backlog": rec_report["backlog"]},
            delivery={"lease_total": lease_total,
                      "redeliveries": redeliveries,
                      "producer_retries": metrics.producer_retries,
                      "produce_dedup_hits": dedup_hits,
                      "late_ack_stale_events": late_ack_events,
                      "handler_invocations": tracker.processed,
                      "duplicate_processed": tracker.duplicates,
                      "consumer1_delivered": c1.delivered,
                      "consumer2_delivered": c2.delivered if c2 else 0,
                      "consumer_crashed": int(c1.crashed)},
        )
        return result

    except Exception as exc:  # noqa: BLE001 - wrap as failed result for report
        return ScenarioResult(
            strategy=cfg.strategy, label=cfg.label, workdir=cfg.workdir,
            ok=False, error=f"{type(exc).__name__}: {exc}",
            config={}, metrics=metrics.summary(), timeline_ms={},
            faults=wl.fault.fault_counts(),
            audit={"ok": False, "error": "scenario aborted"},
            reconcile={"ok": False, "checks_failed": [], "backlog": {}},
            delivery={})
    finally:
        try:
            broker.close()
        except Exception:  # noqa: BLE001
            pass
        if cfg.cleanup:
            shutil.rmtree(cfg.workdir, ignore_errors=True)


# ---------------------------------------------------------------- benchmark
def run_benchmark(n_keys: int = 48, per_key: int = 48, seed: int = 20261203,
                   repeats: int = 2, quick: bool = False,
                   work_root: str = "var/bench") -> list[ScenarioResult]:
    if quick:
        n_keys, per_key, repeats = 16, 24, 1
    wl = build_workload(seed=seed, n_keys=n_keys, per_key=per_key)
    results: list[ScenarioResult] = []
    root = Path(work_root)
    root.mkdir(parents=True, exist_ok=True)
    run_id = uuid.uuid4().hex[:8]
    prefetch = 8
    # Convert the shared handler-count crash point (~28%, 1 mod 8 aligned)
    # into a batch-start crash so both strategies leave exactly one full
    # prefetched batch leased for the takeover, making redelivery comparable.
    crash_batch = max(1, wl.fault.crash_after // prefetch + 1)
    for rep in range(repeats):
        for strategy in ("drain", "keyseg"):
            workdir = str(root / f"{run_id}-{strategy}-rep{rep}")
            cfg = ScenarioConfig(strategy=strategy, workdir=workdir,
                                 workload=wl, label=f"rep{rep}",
                                 partitions=max(4, n_keys // 6),
                                 prefetch=prefetch,
                                 crash_batch=crash_batch)
            results.append(run_scenario(cfg))
    return results


# --------------------------------------------------------------------- drill
def _wait_metric(metrics: Metrics, kind: str, timeout: float = 10.0,
                  predicate=None) -> dict | None:
    deadline = time.perf_counter() + timeout
    seen = 0
    while time.perf_counter() < deadline:
        evs = metrics.timeline(kind)
        if len(evs) > seen:
            for ev in evs[seen:]:
                if predicate is None or predicate(ev):
                    return ev
            seen = len(evs)
        time.sleep(0.01)
    return None


def run_drill(workdir: str | None = None) -> dict[str, Any]:
    """Restart mid-migration, cursor takeover, stale late ack, reconcile."""
    if workdir is None:
        workdir = tempfile.mkdtemp(prefix="broker-drill-")
    Path(workdir).mkdir(parents=True, exist_ok=True)
    metrics = Metrics(label="drill")
    wl = build_workload(seed=777, n_keys=20, per_key=24, late_count=6,
                        fail_pairs=4, late_range_ms=(10.0, 40.0),
                        handle_range_ms=(0.0, 0.0), crash_enabled=False)
    routed: dict[tuple[str, int], tuple] = {}
    drill_log: list[str] = []

    def log(msg: str) -> None:
        line = f"[{(time.perf_counter() - metrics.t0) * 1000:8.1f}ms] {msg}"
        drill_log.append(line)

    b1 = Broker.open(workdir, metrics)
    b1.create_topic("orders", 8)
    log(f"broker opened at {workdir}; topic orders with 8 split logs")
    for ev in wl.events:
        res = b1.produce("orders", ev.key, ev.seq, ev.payload,
                         idem_key=ev.idem_key, producer_id="drill-prod")
        routed[(ev.key, ev.seq)] = (res.log_id, res.offset,
                                    res.deduplicated, 1)
    # A few explicit retries with the same idem to show dedup.
    dup = wl.events[0]
    res_dup = b1.produce("orders", dup.key, dup.seq, dup.payload,
                         idem_key=dup.idem_key, producer_id="drill-prod")
    log(f"retry of {dup.idem_key} -> dedup={res_dup.deduplicated} "
        f"same offset={res_dup.offset}")

    mid = b1.start_migration("orders", "keyseg", group_id="drill-g",
                             partitions=8)
    log(f"keyseg migration {mid} started; waiting for first key seal...")
    seal_ev = _wait_metric(metrics, "key_seal", timeout=10)
    assert seal_ev is not None, "first key seal did not happen"
    sealed_key = seal_ev["data"]["key"]
    log(f"first key sealed: {sealed_key} cut={seal_ev['data']['old_cut']} "
        f"-> {seal_ev['data']['new_log']}")
    bounds_at_crash = b1.store.list_bounds(mid)
    log(f"persisted bounds before restart: {len(bounds_at_crash)} "
        f"(sealed={sum(1 for b in bounds_at_crash if b['state']=='sealed')})")

    # --- Restart the broker process-equivalent: close and reopen the DB.
    b1.close()
    log("broker closed (simulated restart)")
    b2 = Broker.open(workdir, metrics)
    mig = b2.store.get_migration(mid)
    log(f"reopened: migration status={mig['status']} phase={mig['phase']} "
        f"strategy={mig['strategy']}")
    bounds_after = b2.store.list_bounds(mid)
    log(f"bounds recovered from disk: {len(bounds_after)}; "
        f"sealed={sum(1 for b in bounds_after if b['state']=='sealed')}")
    resumed_ev = _wait_metric(metrics, "migration_resumed", timeout=5)
    log(f"migration worker auto-resumed: {resumed_ev is not None}")

    # --- Old consumer prefetches a batch, then dies; takeover reclaims.
    old_batch = b2.fetch("orders", "drill-g", "consumer-old",
                         max_messages=16, lease_ms=60_000)
    log(f"old consumer prefetched {len(old_batch)} messages "
        f"(epochs={sorted({d.epoch for d in old_batch})})")
    takeover = b2.takeover("drill-g", "orders")
    log(f"cursor takeover: epoch -> {takeover.epoch}, "
        f"reclaimed leases={takeover.reclaimed}")
    new_batch = b2.fetch("orders", "drill-g", "consumer-new",
                         max_messages=16, lease_ms=60_000)
    log(f"new consumer fetched {len(new_batch)} messages; "
        f"attempts={sorted({d.attempt for d in new_batch})}")

    # --- Late ack from the old generation lands after the new lease.
    d0_old = old_batch[0]
    d0_new = next((d for d in new_batch
                   if d.log_id == d0_old.log_id and d.offset == d0_old.offset),
                  new_batch[0])
    tracker = OrderTracker()
    tracker.record(d0_old)  # old consumer had already applied the side effect
    late_ack = b2.ack("drill-g", d0_old.log_id, d0_old.offset,
                      delivery_id=d0_old.delivery_id, epoch=d0_old.epoch)
    log(f"late ack from old consumer for {d0_old.key}#{d0_old.seq} "
        f"({d0_old.log_id}:{d0_old.offset}): accepted="
        f"{late_ack.acked} stale_epoch={late_ack.late_stale_epoch}")

    # --- Drain the rest through the new consumer generation.
    queue = list(new_batch)
    deadline = time.perf_counter() + 60
    while tracker.distinct_count() < wl.total and time.perf_counter() < deadline:
        if not queue:
            queue = b2.fetch("orders", "drill-g", "consumer-new",
                             max_messages=8, lease_ms=60_000)
            if not queue:
                time.sleep(0.01)
                continue
        d = queue.pop(0)
        tracker.record(d)
        b2.ack("drill-g", d.log_id, d.offset, d.delivery_id, d.epoch)

    mig_final = b2.wait_migration(mid, timeout=60)
    log(f"migration finished: status={mig_final['status']} phase={mig_final['phase']}")
    report = reconcile(b2, "drill-g", "orders", mid)
    audit = audit_order(tracker, wl, routed)
    log(f"reconcile ok={report['ok']}; audit ok={audit['ok']} "
        f"distinct={audit['distinct_processed']}/{audit['produced_events']} "
        f"duplicate_processed={audit['duplicate_processed']}")
    b2.close()

    return {
        "workdir": workdir,
        "log": drill_log,
        "migration_id": mid,
        "restart": {
            "status_after_reopen": mig["status"],
            "phase_after_reopen": mig["phase"],
            "bounds_before_restart": len(bounds_at_crash),
            "bounds_after_reopen": len(bounds_after),
            "worker_resumed": resumed_ev is not None,
        },
        "takeover": {"epoch": takeover.epoch, "reclaimed": takeover.reclaimed},
        "late_ack": {"key": d0_old.key, "seq": d0_old.seq,
                     "accepted": late_ack.acked,
                     "stale_epoch": late_ack.late_stale_epoch},
        "audit": audit,
        "reconcile_ok": report["ok"],
        "reconcile_failed_checks": [c for c in report["checks"] if not c["ok"]],
        "final_migration_status": mig_final["status"],
    }
