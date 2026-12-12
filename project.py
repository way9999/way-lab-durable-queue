"""SQLite task queue; Python standard library only. See README.md for the contract."""

from contextlib import contextmanager
import argparse
import json
import math
import sqlite3
import sys
import time


MAX_LEASE_SECONDS = 365 * 24 * 60 * 60


def _now_us():
    """Persist absolute UTC Unix microseconds, never process-local monotonic time."""
    return time.time_ns() // 1_000


def _text(value, name):
    if type(value) is not str or not value.strip():
        raise ValueError(f"{name} must be a nonempty string")
    # Reject lone surrogates before entering SQLite's UTF-8 interface.
    try:
        value.encode("utf-8")
    except UnicodeError as exc:
        raise ValueError(f"{name} must be valid Unicode") from exc
    return value


def _positive_id(value, name):
    if type(value) is not int or not 0 < value <= 2**63 - 1:
        raise ValueError(f"{name} must be a positive signed 64-bit integer")
    return value


def _payload_json(payload):
    active = set()

    def validate(value):
        kind = type(value)
        if kind is str:
            try:
                value.encode("utf-8")
            except UnicodeError as exc:
                raise ValueError("payload strings must be valid Unicode") from exc
            return
        if kind in (int, bool, type(None)):
            return
        if kind is float:
            if not math.isfinite(value):
                raise ValueError("payload numbers must be finite")
            return
        if kind not in (dict, list):
            raise ValueError("payload must contain only JSON types")
        identity = id(value)
        if identity in active:
            raise ValueError("payload must not contain cycles")
        active.add(identity)
        try:
            if kind is dict:
                for key, item in value.items():
                    if type(key) is not str:
                        raise ValueError("payload object keys must be strings")
                    validate(key)
                    validate(item)
            else:
                for item in value:
                    validate(item)
        finally:
            active.remove(identity)

    try:
        validate(payload)
        return json.dumps(payload, allow_nan=False, sort_keys=True,
                          ensure_ascii=True, separators=(",", ":"))
    except (RecursionError, OverflowError) as exc:
        raise ValueError("payload exceeds JSON nesting or numeric limits") from exc


class CommitOutcomeUnknown(sqlite3.OperationalError):
    """COMMIT raised after its transaction ended; success versus rollback is unknown."""

    def __init__(self, cause):
        super().__init__("COMMIT outcome unknown; do not assume rollback or blindly retry")
        self.sqlite_errorcode = cause.sqlite_errorcode
        self.sqlite_errorname = cause.sqlite_errorname


class Queue:
    """One connection per instance; use separate instances in separate threads/processes."""

    def __init__(self, path):
        self._db = sqlite3.connect(path, timeout=5.0, isolation_level=None)
        try:
            self._db.execute("PRAGMA synchronous=FULL")
            # Default rollback journal is intentional: no WAL companion-file lifecycle.
            with self._transaction():
                self._db.execute("""
                    CREATE TABLE IF NOT EXISTS tasks (
                        task_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        idempotency_key TEXT NOT NULL UNIQUE,
                        payload_json TEXT NOT NULL,
                        state TEXT NOT NULL DEFAULT 'pending'
                            CHECK (state IN ('pending', 'leased', 'done')),
                        token INTEGER NOT NULL DEFAULT 0 CHECK (token >= 0),
                        worker TEXT,
                        lease_until_us INTEGER,
                        created_us INTEGER NOT NULL,
                        CHECK ((state = 'leased' AND worker IS NOT NULL
                                AND lease_until_us IS NOT NULL)
                            OR (state != 'leased' AND worker IS NULL
                                AND lease_until_us IS NULL))
                    )
                """)
                self._db.execute("""CREATE INDEX IF NOT EXISTS ready_tasks
                    ON tasks(task_id) WHERE state = 'pending'""")
                self._db.execute("""CREATE INDEX IF NOT EXISTS expired_leases
                    ON tasks(lease_until_us) WHERE state = 'leased'""")
        except BaseException:
            self._db.close()
            raise

    @contextmanager
    def _transaction(self):
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
            try:
                self._db.execute("COMMIT")
            except sqlite3.Error as exc:
                if not self._db.in_transaction:
                    raise CommitOutcomeUnknown(exc) from exc
                raise
        except BaseException:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def close(self):
        self._db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def enqueue(self, payload, idempotency_key):
        """Return task_id. Same key/content returns its retained original task_id."""
        key = _text(idempotency_key, "idempotency_key")
        encoded = _payload_json(payload)
        with self._transaction():
            row = self._db.execute(
                "SELECT task_id, payload_json FROM tasks WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            if row is not None:
                if row[1] != encoded:
                    raise ValueError("idempotency_key already belongs to a different payload")
                return row[0]
            cursor = self._db.execute(
                "INSERT INTO tasks(idempotency_key, payload_json, created_us) VALUES (?, ?, ?)",
                (key, encoded, _now_us()),
            )
            return cursor.lastrowid

    def _reclaim(self, now):
        return self._db.execute("""
            UPDATE tasks SET state = 'pending', worker = NULL, lease_until_us = NULL
            WHERE state = 'leased' AND lease_until_us <= ?
        """, (now,)).rowcount

    def reclaim_expired(self):
        """Return the number of expired leases made pending (token never resets)."""
        with self._transaction():
            return self._reclaim(_now_us())

    def claim(self, worker, lease_seconds):
        """Return a claim dict or None; automatically reclaim expired leases first."""
        worker = _text(worker, "worker")
        if (type(lease_seconds) not in (int, float)
                or not 0 < lease_seconds <= MAX_LEASE_SECONDS):
            raise ValueError(f"lease_seconds must be finite, > 0 and <= {MAX_LEASE_SECONDS}")
        duration_us = math.ceil(lease_seconds * 1_000_000)
        with self._transaction():
            # Sample after acquiring the lock; waiting for it must consume no lease time.
            now = _now_us()
            self._reclaim(now)
            row = self._db.execute("""
                SELECT task_id, payload_json, token FROM tasks
                WHERE state = 'pending' ORDER BY task_id LIMIT 1
            """).fetchone()
            if row is None:
                return None
            task_id, payload, previous = row
            if previous == 2**63 - 1:
                raise OverflowError("task fencing token exhausted")
            token = previous + 1
            deadline = now + duration_us
            self._db.execute("""
                UPDATE tasks SET state = 'leased', worker = ?, token = ?, lease_until_us = ?
                WHERE task_id = ?
            """, (worker, token, deadline, task_id))
            return {"task_id": task_id, "payload": json.loads(payload),
                    "token": token, "lease_until_us": deadline}

    def _finish(self, task_id, token, state):
        _positive_id(task_id, "task_id")
        _positive_id(token, "token")
        with self._transaction():
            return self._db.execute("""
                UPDATE tasks SET state = ?, worker = NULL, lease_until_us = NULL
                WHERE task_id = ? AND token = ? AND state = 'leased' AND lease_until_us > ?
            """, (state, task_id, token, _now_us())).rowcount == 1

    def ack(self, task_id, token):
        """True only if this unexpired ownership was marked done."""
        return self._finish(task_id, token, "done")

    def nack(self, task_id, token):
        """True only if this unexpired ownership was returned to pending."""
        return self._finish(task_id, token, "pending")


def _unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON object key: {key}")
        obj[key] = value
    return obj


def _invalid_constant(value):
    raise ValueError(f"non-JSON numeric constant: {value}")


def _request(text):
    request = json.loads(text, object_pairs_hook=_unique_object,
                         parse_constant=_invalid_constant)
    if type(request) is not dict:
        raise ValueError("request must be a JSON object")
    fields = {
        "enqueue": {"op", "payload", "idempotency_key"},
        "claim": {"op", "worker", "lease_seconds"},
        "ack": {"op", "task_id", "token"},
        "nack": {"op", "task_id", "token"},
        "reclaim_expired": {"op"},
    }
    op = request.get("op")
    if type(op) is not str or op not in fields:
        raise ValueError("unknown or missing op")
    if request.keys() != fields[op]:
        raise ValueError(f"{op} requires exactly these fields: {', '.join(sorted(fields[op]))}")
    return op, {key: value for key, value in request.items() if key != "op"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", help="SQLite database file (parent directory must exist)")
    args = parser.parse_args(argv)
    try:
        op, kwargs = _request(sys.stdin.buffer.read().decode("utf-8"))
        with Queue(args.database) as queue:
            result = getattr(queue, op)(**kwargs)
        response = {"ok": True, "result": result}
        code = 0
    except (ValueError, TypeError, OverflowError, RecursionError, sqlite3.Error, OSError) as exc:
        response = {"ok": False, "error": {"type": type(exc).__name__, "message": str(exc)}}
        code = 2
    print(json.dumps(response, allow_nan=False, ensure_ascii=True, separators=(",", ":")))
    return code


if __name__ == "__main__":
    sys.exit(main())