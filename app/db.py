import sqlite3
import time
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    provider        TEXT NOT NULL,
    delivery_id     TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    repository      TEXT,
    payload         BLOB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'RECEIVED',
    attempt_count   INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL,
    UNIQUE (provider, delivery_id)
);
CREATE TABLE IF NOT EXISTS attempts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id    INTEGER NOT NULL REFERENCES events(id),
    started_at  REAL NOT NULL,
    finished_at REAL,
    success     INTEGER,
    error       TEXT
);
"""

PUBLIC = ("id, provider, delivery_id, event_type, repository, status, "
          "attempt_count, next_attempt_at, created_at, updated_at")


class Database:
    def __init__(self, path: str):
        self.path = path
        with self.connect() as c:
            c.execute("PRAGMA journal_mode=WAL")
            c.executescript(SCHEMA)

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            with conn:  # commit on success, rollback on error
                yield conn
        finally:
            conn.close()

    def insert_event(self, provider, delivery_id, event_type, repository, payload):
        """Returns (event_id, created). The UNIQUE constraint makes dedup race-free."""
        now = time.time()
        with self.connect() as c:
            cur = c.execute(
                "INSERT INTO events (provider, delivery_id, event_type, repository, payload,"
                " next_attempt_at, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)"
                " ON CONFLICT (provider, delivery_id) DO NOTHING",
                (provider, delivery_id, event_type, repository, payload, now, now, now))
            if cur.rowcount == 1:
                return cur.lastrowid, True
            row = c.execute("SELECT id FROM events WHERE provider=? AND delivery_id=?",
                            (provider, delivery_id)).fetchone()
            return row["id"], False

    def claim_next(self):
        """Atomically pick one due event and mark it PROCESSING.

        Per-repository ordering: skip an event while an older one from the same
        repository is still unfinished, or any of that repository is running.
        """
        now = time.time()
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("""
                SELECT * FROM events e
                WHERE e.status IN ('RECEIVED','FAILED') AND e.next_attempt_at <= ?
                  AND NOT EXISTS (
                    SELECT 1 FROM events o
                    WHERE o.provider = e.provider AND o.repository = e.repository
                      AND (o.status = 'PROCESSING'
                           OR (o.id < e.id AND o.status IN ('RECEIVED','FAILED'))))
                ORDER BY e.id LIMIT 1""", (now,)).fetchone()
            if row is None:
                return None
            c.execute("UPDATE events SET status='PROCESSING', attempt_count=attempt_count+1,"
                      " updated_at=? WHERE id=?", (now, row["id"]))
            attempt_id = c.execute("INSERT INTO attempts (event_id, started_at) VALUES (?,?)",
                                   (row["id"], now)).lastrowid
            event = dict(row)
            event["attempt_count"] += 1
            event["attempt_id"] = attempt_id
            return event

    def finish(self, event, status, error=None, next_attempt_at=0.0):
        now = time.time()
        with self.connect() as c:
            c.execute("UPDATE attempts SET finished_at=?, success=?, error=? WHERE id=?",
                      (now, int(status == "DONE"), error, event["attempt_id"]))
            c.execute("UPDATE events SET status=?, next_attempt_at=?, updated_at=? WHERE id=?",
                      (status, next_attempt_at, now, event["id"]))

    def recover(self, max_attempts: int):
        """After a crash, unstick events left in PROCESSING."""
        now = time.time()
        with self.connect() as c:
            c.execute("UPDATE attempts SET finished_at=?, success=0,"
                      " error='interrupted by restart' WHERE finished_at IS NULL", (now,))
            c.execute("UPDATE events SET status = CASE WHEN attempt_count >= ? THEN 'DEAD'"
                      " ELSE 'FAILED' END, next_attempt_at=?, updated_at=?"
                      " WHERE status='PROCESSING'", (max_attempts, now, now))

    def list_events(self, status=None, provider=None, repository=None,
                    event_type=None, limit=50, offset=0):
        filters = {"status": status, "provider": provider,
                   "repository": repository, "event_type": event_type}
        used = {k: v for k, v in filters.items() if v is not None}
        # column names come from the fixed dict above; values are parameterised
        where = " WHERE " + " AND ".join(f"{k}=?" for k in used) if used else ""
        with self.connect() as c:
            rows = c.execute(f"SELECT {PUBLIC} FROM events{where} ORDER BY id DESC LIMIT ? OFFSET ?",
                             (*used.values(), limit, offset)).fetchall()
        return [dict(r) for r in rows]

    def get_event(self, event_id: int):
        with self.connect() as c:
            row = c.execute(f"SELECT {PUBLIC}, payload FROM events WHERE id=?",
                            (event_id,)).fetchone()
            if row is None:
                return None
            attempts = c.execute("SELECT * FROM attempts WHERE event_id=? ORDER BY id",
                                 (event_id,)).fetchall()
        event = dict(row)
        event["payload"] = event["payload"].decode("utf-8", errors="replace")
        event["attempts"] = [dict(a) for a in attempts]
        return event

    def replay(self, event_id: int) -> bool:
        """DEAD -> RECEIVED with a fresh retry budget. History is kept."""
        now = time.time()
        with self.connect() as c:
            cur = c.execute("UPDATE events SET status='RECEIVED', attempt_count=0,"
                            " next_attempt_at=?, updated_at=? WHERE id=? AND status='DEAD'",
                            (now, now, event_id))
            return cur.rowcount == 1

    def metrics(self):
        with self.connect() as c:
            counts = dict(c.execute("SELECT status, COUNT(*) FROM events GROUP BY status").fetchall())
        return {"received": sum(counts.values()), "done": counts.get("DONE", 0),
                "failed": counts.get("FAILED", 0), "dead": counts.get("DEAD", 0)}
