"""Durable storage for the local broker.

One SQLite database per broker data directory.  The broker serializes all
composite state transitions behind its own condition lock; this class is the
thin SQL layer.  WAL mode + ``synchronous=NORMAL`` gives durable committed
transactions across a clean broker close/reopen (the restart story exercised by
the tests and the drill).
"""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Iterable

from .hashing import LEGACY_LOG

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=8000;

CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS logs (
    log_id TEXT NOT NULL,
    topic  TEXT NOT NULL,
    kind   TEXT NOT NULL,              -- 'legacy' | 'partition'
    part_index INTEGER NOT NULL DEFAULT -1,
    created_ns INTEGER NOT NULL,
    PRIMARY KEY (topic, log_id)
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    log_id TEXT NOT NULL,
    offset INTEGER NOT NULL,
    key TEXT NOT NULL,
    seq INTEGER NOT NULL,
    idem_key TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_ns INTEGER NOT NULL,
    UNIQUE (topic, log_id, offset),
    UNIQUE (topic, idem_key)
);
CREATE INDEX IF NOT EXISTS idx_msg_key ON messages(topic, key, log_id);
CREATE INDEX IF NOT EXISTS idx_msg_logoffset ON messages(topic, log_id, offset);

CREATE TABLE IF NOT EXISTS groups (
    group_id TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 1,
    created_ns INTEGER NOT NULL
);

-- One row per (group, log, offset) tracking the current delivery state.
CREATE TABLE IF NOT EXISTS consumption (
    group_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    log_id TEXT NOT NULL,
    offset INTEGER NOT NULL,
    state TEXT NOT NULL,              -- 'pending' | 'leased' | 'acked'
    delivery_id INTEGER,
    epoch INTEGER NOT NULL DEFAULT 1,
    attempt INTEGER NOT NULL DEFAULT 1,
    leased_ns INTEGER,
    lease_until_ns INTEGER,
    acked_ns INTEGER,
    PRIMARY KEY (group_id, topic, log_id, offset)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_cons_state ON consumption(group_id, state);

CREATE TABLE IF NOT EXISTS delivery_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    group_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    log_id TEXT NOT NULL,
    offset INTEGER NOT NULL,
    delivery_id INTEGER,
    epoch INTEGER,
    attempt INTEGER,
    event TEXT NOT NULL,              -- leased|acked|reclaimed|late_ack|duplicate_ack
    ts_ns INTEGER NOT NULL,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_dev_group ON delivery_events(group_id, id);

-- Contiguous acked-prefix cursor per group/log (the "cursor" taken over).
CREATE TABLE IF NOT EXISTS cursors (
    group_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    log_id TEXT NOT NULL,
    committed_offset INTEGER NOT NULL,  -- first offset not contiguously acked
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY (group_id, topic, log_id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS route_versions (
    version INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    generation INTEGER NOT NULL,      -- 0 = legacy single log, 1 = key hash split
    mode TEXT NOT NULL,
    status TEXT NOT NULL,             -- 'active' | 'candidate'
    partitions INTEGER,
    spec TEXT,
    created_ns INTEGER NOT NULL,
    activated_ns INTEGER
);

CREATE TABLE IF NOT EXISTS migrations (
    migration_id TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    strategy TEXT NOT NULL,           -- 'drain' | 'keyseg'
    status TEXT NOT NULL,             -- 'running' | 'done' | 'failed'
    phase TEXT NOT NULL,              -- freezing|draining|cutover|sweeping|done
    old_log TEXT NOT NULL,
    partitions INTEGER NOT NULL,
    old_tail INTEGER,
    params TEXT NOT NULL DEFAULT '{}',
    created_ns INTEGER NOT NULL,
    started_ns INTEGER,
    done_ns INTEGER,
    error TEXT
);
CREATE INDEX IF NOT EXISTS idx_mig_topic ON migrations(topic, status);

CREATE TABLE IF NOT EXISTS key_bounds (
    migration_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    key TEXT NOT NULL,
    old_log TEXT NOT NULL,
    old_cut INTEGER NOT NULL,         -- OLD offsets [0, old_cut) are this key's prefix
    new_log TEXT NOT NULL,
    state TEXT NOT NULL,              -- 'sealed' | 'open'
    sealed_ns INTEGER NOT NULL,
    open_ns INTEGER,
    wait_ms REAL,
    PRIMARY KEY (migration_id, topic, key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_bound_state ON key_bounds(migration_id, state);

CREATE TABLE IF NOT EXISTS reconcile_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    migration_id TEXT,
    ran_ns INTEGER NOT NULL,
    ok INTEGER NOT NULL,
    report TEXT NOT NULL
);
"""


def now_ns() -> int:
    return time.time_ns()


def _rowdict(cur: sqlite3.Cursor, row: tuple | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {d[0]: row[i] for i, d in enumerate(cur.description)}


class Store:
    """SQLite access layer.  Not thread-safe on its own; Broker serializes use."""

    def __init__(self, path: str | Path):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path, check_same_thread=False,
                                    isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)
        self._migrate_meta()

    def _migrate_meta(self) -> None:
        self.conn.execute(
            "INSERT INTO meta(k,v) VALUES('schema_version','1') "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v")

    def close(self) -> None:
        try:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except sqlite3.Error:
            pass
        self.conn.close()

    # ------------------------------------------------------------------ logs
    def create_log(self, topic: str, log_id: str, kind: str,
                   part_index: int = -1) -> None:
        self.conn.execute(
            "INSERT OR IGNORE INTO logs(topic,log_id,kind,part_index,created_ns) "
            "VALUES(?,?,?,?,?)",
            (topic, log_id, kind, part_index, now_ns()))

    def ensure_topic(self, topic: str, partitions: int) -> list[str]:
        """Create the legacy log, the split partition logs and gen0 route."""
        self.create_log(topic, LEGACY_LOG, "legacy", -1)
        for i in range(partitions):
            self.create_log(topic, f"p{i}", "partition", i)
        self.conn.execute(
            "INSERT INTO route_versions(topic,generation,mode,status,partitions,spec,created_ns) "
            "SELECT ?,0,'legacy_single','active',1,'{}',? "
            "WHERE NOT EXISTS (SELECT 1 FROM route_versions WHERE topic=? AND generation=0)",
            (topic, now_ns(), topic))
        return [LEGACY_LOG] + [f"p{i}" for i in range(partitions)]

    def list_logs(self, topic: str) -> list[dict[str, Any]]:
        cur = self.conn.execute(
            "SELECT * FROM logs WHERE topic=? ORDER BY CASE kind WHEN 'legacy' THEN 0 ELSE 1 END, "
            "part_index", (topic,))
        return [dict(r) for r in cur.fetchall()]

    def tail_offset(self, topic: str, log_id: str) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(MAX(offset)+1,0) AS next_off FROM messages "
            "WHERE topic=? AND log_id=?", (topic, log_id)).fetchone()
        return int(row["next_off"])

    # -------------------------------------------------------------- messages
    def append_message(self, topic: str, log_id: str, key: str, seq: int,
                       idem_key: str, payload: str, created_ns: int) -> int:
        """Append with per-log contiguous offset. Caller holds Broker lock."""
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                "SELECT COALESCE(MAX(offset)+1,0) AS next_off FROM messages "
                "WHERE topic=? AND log_id=?", (topic, log_id)).fetchone()
            offset = int(row["next_off"])
            cur = self.conn.execute(
                "INSERT INTO messages(topic,log_id,offset,key,seq,idem_key,payload,created_ns) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (topic, log_id, offset, key, seq, idem_key, payload, created_ns))
            self.conn.execute("COMMIT")
            return int(cur.lastrowid)
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def get_message_by_id(self, msg_id: int) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT * FROM messages WHERE id=?", (msg_id,)).fetchone()
        return dict(row) if row else None

    def find_idem(self, topic: str, idem_key: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM messages WHERE topic=? AND idem_key=?",
            (topic, idem_key)).fetchone()
        return dict(row) if row else None

    def all_messages(self, topic: str) -> list[dict[str, Any]]:
        cur = self.conn.execute(
            "SELECT * FROM messages WHERE topic=? ORDER BY id", (topic,))
        return [dict(r) for r in cur.fetchall()]

    def distinct_keys(self, topic: str, log_id: str) -> list[str]:
        cur = self.conn.execute(
            "SELECT DISTINCT key FROM messages WHERE topic=? AND log_id=? ORDER BY key",
            (topic, log_id))
        return [r["key"] for r in cur.fetchall()]

    # ---------------------------------------------------------------- groups
    def ensure_group(self, group_id: str, topic: str) -> dict[str, Any]:
        self.conn.execute(
            "INSERT OR IGNORE INTO groups(group_id,topic,epoch,created_ns) VALUES(?,?,1,?)",
            (group_id, topic, now_ns()))
        row = self.conn.execute("SELECT * FROM groups WHERE group_id=?",
                                (group_id,)).fetchone()
        return dict(row)

    def bump_epoch(self, group_id: str) -> int:
        self.conn.execute("UPDATE groups SET epoch=epoch+1 WHERE group_id=?",
                          (group_id,))
        row = self.conn.execute("SELECT epoch FROM groups WHERE group_id=?",
                                (group_id,)).fetchone()
        return int(row["epoch"])

    # ------------------------------------------------------------ deliveries
    def add_event(self, group_id: str, topic: str, log_id: str, offset: int,
                  event: str, ts: int, delivery_id: int | None = None,
                  epoch: int | None = None, attempt: int | None = None,
                  detail: str | None = None) -> None:
        self.conn.execute(
            "INSERT INTO delivery_events(group_id,topic,log_id,offset,delivery_id,"
            "epoch,attempt,event,ts_ns,detail) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (group_id, topic, log_id, offset, delivery_id, epoch, attempt,
             event, ts, detail))

    def fetch_candidates(self, topic: str, group_id: str, now: int,
                        limit: int, lease_ms: int) -> list[dict[str, Any]]:
        """Eligible messages in stable (log, offset) order with key gates.

        The key-segment gate hides NEW-partition messages of keys whose
        old segment has been sealed but not yet fully acknowledged.  A leased
        row is eligible again only once its lease deadline is in the past.
        """
        sql = """
            SELECT m.*, c.state AS c_state, c.delivery_id AS c_delivery,
                   c.epoch AS c_epoch, c.attempt AS c_attempt
            FROM messages m
            LEFT JOIN consumption c
              ON c.group_id=? AND c.topic=m.topic
             AND c.log_id=m.log_id AND c.offset=m.offset
            WHERE m.topic=?
              AND ( c.state IS NULL
                 OR c.state='pending'
                 OR (c.state='leased' AND c.lease_until_ns IS NOT NULL
                     AND c.lease_until_ns < ?) )
              AND NOT EXISTS (
                    SELECT 1 FROM key_bounds b
                    JOIN migrations mg ON mg.migration_id = b.migration_id
                    WHERE b.topic = m.topic AND b.key = m.key
                      AND b.new_log = m.log_id AND b.state = 'sealed'
                      AND mg.status = 'running' )
            ORDER BY CASE m.log_id WHEN 'legacy' THEN 0 ELSE 1 END,
                     m.log_id, m.offset
            LIMIT ?
        """
        cur = self.conn.execute(sql, (group_id, topic, now, limit))
        return [dict(r) for r in cur.fetchall()]

    def lease(self, group_id: str, topic: str, row: dict[str, Any],
              epoch: int, lease_ms: int, now: int) -> dict[str, Any]:
        """Upsert a consumption row as leased and append a leased event.

        The delivery token is the ``delivery_events`` row id of the leased
        event; it is persisted on the consumption row so a late ack can carry
        the exact generation that held the message.
        """
        log_id, offset = row["log_id"], row["offset"]
        prev_attempt = int(row["c_attempt"] or 0)
        attempt = prev_attempt + 1
        # Insert the leased event first; its autoincrement id is the delivery id.
        ev_cur = self.conn.execute(
            "INSERT INTO delivery_events(group_id,topic,log_id,offset,delivery_id,"
            "epoch,attempt,event,ts_ns,detail) VALUES(?,?,?,?,NULL,?,?, 'leased',?,?)",
            (group_id, topic, log_id, offset, epoch, attempt, now,
             f"attempt={attempt}"))
        delivery_id = int(ev_cur.lastrowid)
        self.conn.execute(
            "UPDATE delivery_events SET delivery_id=? WHERE id=?",
            (delivery_id, delivery_id))
        self.conn.execute(
            "INSERT INTO consumption(group_id,topic,log_id,offset,state,delivery_id,"
            "epoch,attempt,leased_ns,lease_until_ns,acked_ns) "
            "VALUES(?,?,?,?, 'leased', ?, ?, ?, ?, ?, NULL) "
            "ON CONFLICT(group_id,topic,log_id,offset) DO UPDATE SET "
            "state='leased', delivery_id=excluded.delivery_id, "
            "epoch=excluded.epoch, attempt=consumption.attempt+1, "
            "leased_ns=excluded.leased_ns, lease_until_ns=excluded.lease_until_ns, "
            "acked_ns=NULL",
            (group_id, topic, log_id, offset, delivery_id, epoch, attempt,
             now, now + lease_ms * 1_000_000))
        cons = self.conn.execute(
            "SELECT * FROM consumption WHERE group_id=? AND topic=? AND log_id=? "
            "AND offset=?", (group_id, topic, log_id, offset)).fetchone()
        return {"message_row": row, "consumption": dict(cons)}

    def get_consumption(self, group_id: str, topic: str, log_id: str,
                        offset: int) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM consumption WHERE group_id=? AND topic=? AND log_id=? "
            "AND offset=?", (group_id, topic, log_id, offset)).fetchone()
        return dict(row) if row else None

    def mark_acked(self, group_id: str, topic: str, log_id: str, offset: int,
                   now: int) -> None:
        self.conn.execute(
            "UPDATE consumption SET state='acked', acked_ns=? WHERE group_id=? "
            "AND topic=? AND log_id=? AND offset=?",
            (now, group_id, topic, log_id, offset))

    def reclaim_leased(self, group_id: str) -> list[dict[str, Any]]:
        """Cursor takeover: release every outstanding lease back to pending."""
        rows = self.conn.execute(
            "SELECT topic,log_id,offset,epoch,attempt,delivery_id FROM consumption "
            "WHERE group_id=? AND state='leased'", (group_id,)).fetchall()
        reclaimed = [dict(r) for r in rows]
        now = now_ns()
        for r in reclaimed:
            self.conn.execute(
                "UPDATE consumption SET state='pending', delivery_id=NULL, "
                "lease_until_ns=NULL WHERE group_id=? AND topic=? AND log_id=? "
                "AND offset=?",
                (group_id, r["topic"], r["log_id"], r["offset"]))
            self.add_event(group_id, r["topic"], r["log_id"], r["offset"],
                           "reclaimed", now, delivery_id=r["delivery_id"],
                           epoch=r["epoch"], attempt=r["attempt"],
                           detail="takeover")
        return reclaimed

    def first_unacked_offset(self, topic: str, group_id: str,
                             log_id: str) -> int | None:
        row = self.conn.execute(
            """
            SELECT m.offset AS off FROM messages m
            LEFT JOIN consumption c ON c.group_id=? AND c.topic=m.topic
              AND c.log_id=m.log_id AND c.offset=m.offset
            WHERE m.topic=? AND m.log_id=?
              AND COALESCE(c.state,'pending') <> 'acked'
            ORDER BY m.offset ASC LIMIT 1
            """, (group_id, topic, log_id)).fetchone()
        return None if row is None else int(row["off"])

    def update_cursor(self, group_id: str, topic: str, log_id: str,
                      committed: int, now: int) -> None:
        self.conn.execute(
            "INSERT INTO cursors(group_id,topic,log_id,committed_offset,updated_ns) "
            "VALUES(?,?,?,?,?) ON CONFLICT(group_id,topic,log_id) DO UPDATE SET "
            "committed_offset=excluded.committed_offset, updated_ns=excluded.updated_ns",
            (group_id, topic, log_id, committed, now))

    def cursor_map(self, group_id: str, topic: str) -> dict[str, int]:
        cur = self.conn.execute(
            "SELECT log_id, committed_offset FROM cursors WHERE group_id=? AND topic=?",
            (group_id, topic))
        return {r["log_id"]: int(r["committed_offset"]) for r in cur.fetchall()}

    def count_unacked_before(self, topic: str, group_id: str, log_id: str,
                             cut: int, key: str | None = None) -> int:
        """Number of messages in ``log_id`` with offset < cut (optionally key)."""
        sql = """
            SELECT COUNT(*) AS n FROM messages m
            LEFT JOIN consumption c ON c.group_id=? AND c.topic=m.topic
              AND c.log_id=m.log_id AND c.offset=m.offset
            WHERE m.topic=? AND m.log_id=? AND m.offset < ?
              AND COALESCE(c.state,'pending') <> 'acked'
        """
        params: list[Any] = [group_id, topic, log_id, cut]
        if key is not None:
            sql += " AND m.key=?"
            params.append(key)
        return int(self.conn.execute(sql, params).fetchone()["n"])

    def consumption_summary(self, group_id: str, topic: str) -> dict[str, dict]:
        out: dict[str, dict] = {}
        logs = self.list_logs(topic)
        for lg in logs:
            lid = lg["log_id"]
            tail = self.tail_offset(topic, lid)
            row = self.conn.execute(
                "SELECT SUM(CASE WHEN c.state='acked' THEN 1 ELSE 0 END) AS acked, "
                "SUM(CASE WHEN c.state='leased' THEN 1 ELSE 0 END) AS leased, "
                "SUM(CASE WHEN c.state='pending' THEN 1 ELSE 0 END) AS pending "
                "FROM messages m LEFT JOIN consumption c ON c.group_id=? "
                "AND c.topic=m.topic AND c.log_id=m.log_id AND c.offset=m.offset "
                "WHERE m.topic=? AND m.log_id=?",
                (group_id, topic, lid)).fetchone()
            acked = int(row["acked"] or 0)
            leased = int(row["leased"] or 0)
            pending_rows = int(row["pending"] or 0)
            never_delivered = tail - acked - leased - pending_rows
            first_unacked = self.first_unacked_offset(topic, group_id, lid)
            cursor = first_unacked if first_unacked is not None else tail
            out[lid] = {
                "tail": tail, "acked": acked, "leased": leased,
                "pending": pending_rows + max(never_delivered, 0),
                "unacked": tail - acked,
                "cursor": cursor,
                "lag": tail - cursor,
            }
        return out

    # ------------------------------------------------------------- routes
    def insert_route_version(self, topic: str, generation: int, mode: str,
                             status: str, partitions: int | None,
                             spec: dict) -> int:
        cur = self.conn.execute(
            "INSERT INTO route_versions(topic,generation,mode,status,partitions,"
            "spec,created_ns) VALUES(?,?,?,?,?,?,?)",
            (topic, generation, mode, status, partitions,
             json.dumps(spec, sort_keys=True), now_ns()))
        return int(cur.lastrowid)

    def active_route(self, topic: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM route_versions WHERE topic=? AND status='active' "
            "ORDER BY generation DESC, version DESC LIMIT 1", (topic,)).fetchone()
        return dict(row) if row else None

    def candidate_gen1(self, topic: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM route_versions WHERE topic=? AND generation=1 "
            "ORDER BY version DESC LIMIT 1", (topic,)).fetchone()
        return dict(row) if row else None

    def activate_route(self, version: int) -> None:
        self.conn.execute(
            "UPDATE route_versions SET status='active', activated_ns=? WHERE version=?",
            (now_ns(), version))

    # ---------------------------------------------------------- migrations
    def insert_migration(self, migration_id: str, topic: str, strategy: str,
                         partitions: int, params: dict) -> None:
        self.conn.execute(
            "INSERT INTO migrations(migration_id,topic,strategy,status,phase,"
            "old_log,partitions,old_tail,params,created_ns,started_ns) "
            "VALUES(?,?,?, 'running','freezing',?,?,?, ?,?,?)",
            (migration_id, topic, strategy, LEGACY_LOG, partitions, None,
             json.dumps(params, sort_keys=True), now_ns(), now_ns()))

    def get_migration(self, migration_id: str) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT * FROM migrations WHERE migration_id=?",
                                 (migration_id,)).fetchone()
        return dict(row) if row else None

    def running_migration(self, topic: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM migrations WHERE topic=? AND status='running' "
            "ORDER BY created_ns DESC LIMIT 1", (topic,)).fetchone()
        return dict(row) if row else None

    def running_migrations(self) -> list[dict[str, Any]]:
        cur = self.conn.execute(
            "SELECT * FROM migrations WHERE status='running' ORDER BY created_ns")
        return [dict(r) for r in cur.fetchall()]

    def update_phase(self, migration_id: str, phase: str) -> None:
        self.conn.execute("UPDATE migrations SET phase=? WHERE migration_id=?",
                          (phase, migration_id))

    def set_old_tail(self, migration_id: str, old_tail: int) -> None:
        self.conn.execute("UPDATE migrations SET old_tail=? WHERE migration_id=?",
                          (old_tail, migration_id))

    def finish_migration(self, migration_id: str) -> None:
        self.conn.execute(
            "UPDATE migrations SET status='done', phase='done', done_ns=? "
            "WHERE migration_id=?", (now_ns(), migration_id))

    def fail_migration(self, migration_id: str, error: str) -> None:
        self.conn.execute(
            "UPDATE migrations SET status='failed', error=? WHERE migration_id=?",
            (error[:2000], migration_id))

    # ----------------------------------------------------------- key bounds
    def insert_bound(self, migration_id: str, topic: str, key: str,
                     old_log: str, old_cut: int, new_log: str, state: str,
                     sealed_ns: int) -> None:
        self.conn.execute(
            "INSERT INTO key_bounds(migration_id,topic,key,old_log,old_cut,"
            "new_log,state,sealed_ns) VALUES(?,?,?,?,?,?,?,?)",
            (migration_id, topic, key, old_log, old_cut, new_log, state, sealed_ns))

    def insert_bound_open_if_absent(self, migration_id: str, topic: str, key: str,
                                    old_log: str, old_cut: int, new_log: str,
                                    open_ns: int, wait_ms: float) -> None:
        self.conn.execute(
            "INSERT INTO key_bounds(migration_id,topic,key,old_log,old_cut,"
            "new_log,state,sealed_ns,open_ns,wait_ms) "
            "VALUES(?,?,?,?,?,?, 'open', ?, ?, ?) "
            "ON CONFLICT(migration_id,topic,key) DO UPDATE SET "
            "state='open', open_ns=excluded.open_ns, wait_ms=excluded.wait_ms",
            (migration_id, topic, key, old_log, old_cut, new_log,
             open_ns, open_ns, wait_ms))

    def get_bound(self, migration_id: str, topic: str, key: str) -> dict | None:
        row = self.conn.execute(
            "SELECT * FROM key_bounds WHERE migration_id=? AND topic=? AND key=?",
            (migration_id, topic, key)).fetchone()
        return dict(row) if row else None

    def list_bounds(self, migration_id: str) -> list[dict[str, Any]]:
        cur = self.conn.execute(
            "SELECT * FROM key_bounds WHERE migration_id=? ORDER BY sealed_ns, key",
            (migration_id,))
        return [dict(r) for r in cur.fetchall()]

    def oldest_sealed_bound(self, migration_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM key_bounds WHERE migration_id=? AND state='sealed' "
            "ORDER BY sealed_ns ASC, key ASC LIMIT 1", (migration_id,)).fetchone()
        return dict(row) if row else None

    def next_pending_key(self, migration_id: str, topic: str,
                         old_log: str) -> str | None:
        row = self.conn.execute(
            "SELECT DISTINCT m.key AS k FROM messages m "
            "WHERE m.topic=? AND m.log_id=? "
            "  AND NOT EXISTS (SELECT 1 FROM key_bounds b "
            "                   WHERE b.migration_id=? AND b.topic=m.topic "
            "                     AND b.key=m.key) "
            "ORDER BY m.key ASC LIMIT 1",
            (topic, old_log, migration_id)).fetchone()
        return None if row is None else str(row["k"])

    def mark_bound_open(self, migration_id: str, key: str, wait_ms: float,
                        open_ns: int) -> None:
        self.conn.execute(
            "UPDATE key_bounds SET state='open', open_ns=?, wait_ms=? "
            "WHERE migration_id=? AND key=?",
            (open_ns, wait_ms, migration_id, key))

    # --------------------------------------------------------- reconciliation
    def insert_reconcile(self, migration_id: str | None, ok: bool,
                         report: dict) -> int:
        cur = self.conn.execute(
            "INSERT INTO reconcile_runs(migration_id,ran_ns,ok,report) "
            "VALUES(?,?,?,?)",
            (migration_id, now_ns(), 1 if ok else 0,
             json.dumps(report, sort_keys=True, ensure_ascii=False)))
        return int(cur.lastrowid)

    def new_migration_id(self) -> str:
        return "mig-" + uuid.uuid4().hex[:12]
