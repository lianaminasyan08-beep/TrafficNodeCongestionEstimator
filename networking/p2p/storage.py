"""SQLite persistence for network events and replay protection.

The application's JSON Lines ledger is left as it was. Network events are also
appended to it (so the dashboard shows them); this database adds queryable
records and the replay store that must survive a restart.
"""
from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
import uuid
from pathlib import Path

log = logging.getLogger("flowstate.p2p")

SCHEMA = """
CREATE TABLE IF NOT EXISTS p2p_events (
    event_id   TEXT PRIMARY KEY,
    timestamp  REAL NOT NULL,
    event_type TEXT NOT NULL,
    peer_id    TEXT NOT NULL,
    metadata   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS p2p_events_time ON p2p_events (timestamp);
CREATE TABLE IF NOT EXISTS p2p_seen_messages (
    message_id TEXT PRIMARY KEY,
    sender     TEXT NOT NULL,
    sequence   INTEGER NOT NULL,
    expires_at REAL NOT NULL,
    UNIQUE (sender, sequence)
);
CREATE TABLE IF NOT EXISTS p2p_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
"""


class Database:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.connection = sqlite3.connect(str(self.path), check_same_thread=False, timeout=2.0,
                                          isolation_level=None)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=NORMAL")
        self.connection.executescript(SCHEMA)

    def execute(self, sql, parameters=()):
        with self.lock:
            return self.connection.execute(sql, parameters).fetchall()

    def close(self):
        with self.lock:
            self.connection.close()


class ReplayStore:
    """Remembers accepted messages until they expire; expired ones are rejected anyway."""

    def __init__(self, database: Database, capacity=50000, grace=30.0):
        self.database, self.capacity, self.grace = database, capacity, grace
        self._next_prune = 0.0
        self._count = database.execute("SELECT COUNT(*) FROM p2p_seen_messages")[0][0]

    def prune(self, now):
        with self.database.lock:
            self.database.execute("DELETE FROM p2p_seen_messages WHERE expires_at < ?",
                                  (now - self.grace,))
            self._count = self.database.execute("SELECT COUNT(*) FROM p2p_seen_messages")[0][0]

    def register(self, message_id, sender, sequence, expires_at, now=None) -> str:
        """Atomically record a message. Returns 'new', 'duplicate', 'replay' or 'full'."""
        now = time.time() if now is None else now
        with self.database.lock:
            if now >= self._next_prune or self._count >= self.capacity:
                self.prune(now)
                self._next_prune = now + 10
            if self.database.execute(
                    "SELECT 1 FROM p2p_seen_messages WHERE message_id = ?", (message_id,)):
                return "duplicate"
            if self.database.execute(
                    "SELECT 1 FROM p2p_seen_messages WHERE sender = ? AND sequence = ?",
                    (sender, sequence)):
                return "replay"
            if self._count >= self.capacity:
                return "full"
            self.database.execute("INSERT INTO p2p_seen_messages VALUES (?, ?, ?, ?)",
                                  (message_id, sender, sequence, expires_at))
            self._count += 1
            return "new"


class SequenceCounter:
    """Per-node message sequence that keeps increasing across restarts."""

    def __init__(self, database: Database):
        self.database = database
        rows = database.execute("SELECT value FROM p2p_meta WHERE key = 'sequence'")
        self.value = max(rows[0][0] if rows else 0, int(time.time() * 1000))

    def next(self) -> int:
        self.value += 1
        try:
            self.database.execute("INSERT OR REPLACE INTO p2p_meta VALUES ('sequence', ?)",
                                  (self.value,))
        except sqlite3.Error as error:
            log.warning("Could not persist the message sequence: %s", error)
        return self.value


class NetworkLogger:
    """Records network events. Logging failures are reported and never propagate."""

    def __init__(self, database: Database, ledger=None, max_rows=50000,
                 reject_limit=5, reject_window=60.0, reject_total=60,
                 ledger_burst=100, ledger_per_second=1.0):
        self.database, self.ledger, self.max_rows = database, ledger, max_rows
        self.reject_limit, self.reject_window = reject_limit, reject_window
        # Limits across all peers, because a hostile device can invent identities.
        self.reject_total = reject_total
        self._total = (time.monotonic(), 0, 0)  # window start, logged, suppressed
        self.ledger_burst, self.ledger_per_second = ledger_burst, ledger_per_second
        self._tokens, self._refilled, self._skipped = float(ledger_burst), time.monotonic(), 0
        self._rejections = {}
        self._inserted = 0
        self._lock = threading.Lock()

    def record(self, event_type, peer_id, metadata=None, mirror=True):
        event_id, now = uuid.uuid4().hex, time.time()
        metadata = metadata or {}
        try:
            self.database.execute(
                "INSERT INTO p2p_events VALUES (?, ?, ?, ?, ?)",
                (event_id, now, event_type, peer_id or "",
                 json.dumps(metadata, ensure_ascii=False, default=str)))
            self._inserted += 1
            if self._inserted % 500 == 0:
                self.database.execute(
                    "DELETE FROM p2p_events WHERE rowid <= "
                    "(SELECT MAX(rowid) FROM p2p_events) - ?", (self.max_rows,))
        except Exception as error:
            log.warning("Could not write %s to the network database: %s", event_type, error)
        skipped = self._ledger_slot() if mirror and self.ledger is not None else None
        if skipped is not None:
            extra = {"entries_only_in_database": skipped} if skipped else {}
            try:
                self.ledger.append(f"P2P_{event_type}", {
                    "event_id": event_id, "peer_id": peer_id, **metadata, **extra})
            except Exception as error:
                log.warning("Could not write %s to the event ledger: %s", event_type, error)
        return event_id

    def _ledger_slot(self):
        """Rate limit ledger entries: the dashboard reads that whole file.

        Returns None if this entry should be skipped, else how many were skipped
        since the last one written.
        """
        with self._lock:
            now = time.monotonic()
            self._tokens = min(float(self.ledger_burst),
                               self._tokens + (now - self._refilled) * self.ledger_per_second)
            self._refilled = now
            if self._tokens < 1.0:
                self._skipped += 1
                return None
            self._tokens -= 1.0
            skipped, self._skipped = self._skipped, 0
            return skipped

    def rejected(self, peer_id, reason, metadata=None):
        """Log a rejected message, throttled so a hostile peer cannot fill the disk."""
        now = time.monotonic()
        with self._lock:
            if len(self._rejections) > 1000:
                self._rejections.clear()
            key = (peer_id, reason)
            start, count, suppressed = self._rejections.get(key, (now, 0, 0))
            carried = 0
            if now - start >= self.reject_window:
                start, count, carried, suppressed = now, 0, suppressed, 0
            if count >= self.reject_limit:
                self._rejections[key] = (start, count, suppressed + 1)
                return None
            total_start, total, others = self._total
            dropped = 0
            if now - total_start >= self.reject_window:
                total_start, total, dropped, others = now, 0, others, 0
            if total >= self.reject_total:
                self._total = (total_start, total, others + 1)
                return None
            self._total = (total_start, total + 1, others)
            self._rejections[key] = (start, count + 1, suppressed)
        details = {"reason": reason, **(metadata or {})}
        if dropped:
            details["other_rejections_not_logged"] = dropped
        if carried:
            details["similar_rejections_not_logged"] = carried
        log.info("Rejected message from %s: %s", peer_id, reason)
        return self.record("MESSAGE_REJECTED", peer_id, details)

    def events(self, event_type=None, limit=1000):
        sql = "SELECT event_id, timestamp, event_type, peer_id, metadata FROM p2p_events"
        parameters = []
        if event_type:
            sql += " WHERE event_type = ?"
            parameters.append(event_type)
        sql += " ORDER BY rowid DESC LIMIT ?"
        parameters.append(limit)
        return [{"event_id": row[0], "timestamp": row[1], "event_type": row[2],
                 "peer_id": row[3], "metadata": json.loads(row[4])}
                for row in self.database.execute(sql, parameters)]
