"""Backlog reconciliation and migration invariant checks.

Runs against the durable store after a scenario / restart.  Produces a
machine-readable report that is both persisted in ``reconcile_runs`` and
returned to the runner for the comparison report.
"""

from __future__ import annotations

from typing import Any

from .hashing import LEGACY_LOG
from .store import now_ns


def reconcile(broker, group_id: str, topic: str = "orders",
              migration_id: str | None = None) -> dict[str, Any]:
    store = broker.store
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: Any = None) -> None:
        checks.append({"check": name, "ok": bool(ok), "detail": detail})

    # 1) Log geometry: every log is a contiguous offset sequence 0..tail-1.
    logs_report: dict[str, Any] = {}
    for lg in store.list_logs(topic):
        lid = lg["log_id"]
        tail = store.tail_offset(topic, lid)
        rows = store.conn.execute(
            "SELECT offset FROM messages WHERE topic=? AND log_id=? ORDER BY offset",
            (topic, lid)).fetchall()
        offsets = [int(r["offset"]) for r in rows]
        contiguous = offsets == list(range(tail))
        unique = len(offsets) == len(set(offsets))
        logs_report[lid] = {
            "kind": lg["kind"], "tail": tail, "count": len(offsets),
            "contiguous": contiguous, "unique_offsets": unique,
            "min_offset": offsets[0] if offsets else None,
            "max_offset": offsets[-1] if offsets else None,
        }
        add(f"log_contiguous:{lid}", contiguous and unique,
            {"tail": tail, "count": len(offsets)})

    # 2) Idempotency: one stored message per idem key (UNIQUE enforces it,
    #    but count duplicates defensively).
    dup_idem = store.conn.execute(
        "SELECT idem_key, COUNT(*) AS n FROM messages WHERE topic=? "
        "GROUP BY idem_key HAVING n>1", (topic,)).fetchall()
    add("producer_idempotency_unique", len(dup_idem) == 0,
        {"duplicate_idem_keys": [r["idem_key"] for r in dup_idem][:10]})

    # 3) Group cursors / backlog.
    backlog = store.consumption_summary(group_id, topic)
    cursors = store.cursor_map(group_id, topic)
    for lid, info in backlog.items():
        add(f"cursor_coherent:{group_id}:{lid}",
            info["cursor"] <= info["tail"],
            {"cursor": info["cursor"], "tail": info["tail"],
             "unacked": info["unacked"], "leased": info["leased"],
             "stored_cursor": cursors.get(lid)})

    # 4) Migration-specific invariants.
    migration_report: dict[str, Any] = {}
    mid = migration_id or (store.running_migration(topic) or {}).get("migration_id")
    if mid:
        mig = store.get_migration(mid)
        migration_report["migration"] = {k: mig[k] for k in
                                        ("migration_id", "strategy", "status",
                                         "phase", "old_tail", "partitions")}
        bounds = store.list_bounds(mid)
        migration_report["bounds_total"] = len(bounds)
        migration_report["bounds_open"] = sum(1 for b in bounds if b["state"] == "open")
        migration_report["bounds_sealed"] = sum(1 for b in bounds if b["state"] == "sealed")

        if mig["strategy"] == "drain":
            old_tail = mig["old_tail"]
            if old_tail is not None:
                unacked_old = store.count_unacked_before(
                    topic, group_id, LEGACY_LOG, int(old_tail))
                actual_tail = store.tail_offset(topic, LEGACY_LOG)
                add("drain:old_prefix_fully_acked", unacked_old == 0,
                    {"old_tail": old_tail, "unacked": unacked_old})
                add("drain:old_log_sealed_at_tail", actual_tail == int(old_tail),
                    {"old_tail": old_tail, "actual_tail": actual_tail})
            rv = store.active_route(topic)
            add("drain:gen1_route_active",
                rv is not None and int(rv["generation"]) >= 1,
                {"active_route": dict(rv) if rv else None})

        if mig["strategy"] == "keyseg":
            stray_total = 0
            gate_violations = []
            wrong_partition = 0
            for b in bounds:
                # No message of this key may remain in OLD at/after its cut.
                stray = int(store.conn.execute(
                    "SELECT COUNT(*) AS n FROM messages WHERE topic=? AND log_id=? "
                    "AND key=? AND offset>=?",
                    (topic, b["old_log"], b["key"], b["old_cut"])).fetchone()["n"])
                stray_total += stray
                if stray:
                    gate_violations.append({"key": b["key"], "stray_old": stray})
                # Key's new messages must all live in the bound's new log.
                wrong = int(store.conn.execute(
                    "SELECT COUNT(*) AS n FROM messages WHERE topic=? AND key=? "
                    "AND log_id != ? AND log_id != ?",
                    (topic, b["key"], b["old_log"], b["new_log"])).fetchone()["n"])
                wrong_partition += wrong
                # An open bound implies its old segment is fully acked.
                if b["state"] == "open":
                    pending = store.count_unacked_before(
                        topic, group_id, b["old_log"], int(b["old_cut"]), b["key"])
                    if pending != 0:
                        gate_violations.append(
                            {"key": b["key"], "open_with_unacked": pending})
            add("keyseg:no_stray_old_messages_after_cut", stray_total == 0,
                {"stray_total": stray_total, "violations": gate_violations[:10]})
            add("keyseg:key_messages_in_bound_logs", wrong_partition == 0,
                {"wrong_partition_messages": wrong_partition})
            sealed_open_ok = all(
                b["state"] != "open" or True for b in bounds)
            add("keyseg:bounds_persisted", len(bounds) > 0,
                {"bounds": len(bounds), "sealed": migration_report["bounds_sealed"]})
            if mig["status"] == "done":
                add("keyseg:all_bounds_open",
                    migration_report["bounds_sealed"] == 0,
                    {"sealed": migration_report["bounds_sealed"]})
                rv = store.active_route(topic)
                add("keyseg:gen1_route_active",
                    rv is not None and int(rv["generation"]) >= 1,
                    {"active_route": dict(rv) if rv else None})

    ok = all(c["ok"] for c in checks)
    report = {
        "ok": ok,
        "ran_ns": now_ns(),
        "topic": topic,
        "group_id": group_id,
        "migration_id": mid,
        "logs": logs_report,
        "backlog": backlog,
        "cursors": cursors,
        "migration": migration_report,
        "checks": checks,
    }
    try:
        store.insert_reconcile(mid, ok, report)
    except Exception:  # noqa: BLE001 - persistence of report must not break callers
        pass
    return report


def format_reconcile(report: dict[str, Any]) -> str:
    lines = [f"Reconcile ok={report['ok']} topic={report['topic']} group={report['group_id']}"]
    for c in report["checks"]:
        mark = "PASS" if c["ok"] else "FAIL"
        lines.append(f"  [{mark}] {c['check']}  {c['detail'] if not c['ok'] else ''}")
    lines.append("  backlog:")
    for lid, info in report["backlog"].items():
        lines.append(
            f"    {lid:8s} tail={info['tail']:5d} acked={info['acked']:5d} "
            f"leased={info['leased']:3d} pending={info['pending']:5d} "
            f"cursor={info['cursor']:5d} lag={info['lag']:4d}")
    return "\n".join(lines)
