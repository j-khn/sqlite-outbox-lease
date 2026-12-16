from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import math
import secrets
import sqlite3
import time


_MAX_SQLITE_INTEGER = 2**63 - 1


def _is_finite(value: float) -> bool:
    if type(value) not in (int, float):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def _is_storable_time(value: float) -> bool:
    # Python ints are bound to SQLite as 64-bit INTEGERs, so an int outside
    # that range is unrepresentable even though it is mathematically finite.
    if type(value) is int:
        return -(_MAX_SQLITE_INTEGER + 1) <= value <= _MAX_SQLITE_INTEGER
    return type(value) is float and _is_finite(value)


class LeaseLost(RuntimeError):
    pass


@dataclass(frozen=True)
class Message:
    id: int
    topic: str
    payload: bytes
    attempts: int
    lease_token: str


class SQLiteOutbox:
    def __init__(self, path: str | Path):
        raw_path = str(path)
        if raw_path == ":memory:":
            raise ValueError("use a file path so workers share durable state")
        # Resolve relative paths once so a later chdir cannot switch databases.
        self.path = str(Path(raw_path).resolve())
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        connection = self._connection()
        try:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS outbox_messages ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, topic TEXT NOT NULL, "
                "payload BLOB NOT NULL, created_at REAL NOT NULL, "
                "available_at REAL NOT NULL, delivered_at REAL, locked_by TEXT, "
                "lease_until REAL, attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS outbox_ready "
                "ON outbox_messages(delivered_at,available_at,lease_until,id)"
            )
        finally:
            connection.close()

    def _connection(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        connection.execute("PRAGMA busy_timeout = 5000")
        return connection

    def enqueue(
        self,
        topic: str,
        payload: bytes,
        *,
        now: float | None = None,
        connection: sqlite3.Connection | None = None,
    ) -> int:
        if not isinstance(topic, str):
            raise TypeError("topic must be str")
        if not topic:
            raise ValueError("topic must not be empty")
        if not isinstance(payload, bytes):
            raise TypeError("payload must be bytes")
        current = self._current_time(now)
        statement = (
            "INSERT INTO outbox_messages(topic,payload,created_at,available_at) "
            "VALUES (?,?,?,?)"
        )
        if connection is not None:
            cursor = connection.execute(statement, (topic, payload, current, current))
            return int(cursor.lastrowid)

        owned = self._connection()
        try:
            cursor = owned.execute(statement, (topic, payload, current, current))
            return int(cursor.lastrowid)
        finally:
            owned.close()

    def claim(
        self,
        worker_id: str,
        *,
        limit: int = 20,
        lease_seconds: float = 30,
        now: float | None = None,
    ) -> list[Message]:
        if not isinstance(worker_id, str):
            raise TypeError("worker_id must be str")
        if (
            not worker_id or type(limit) is not int or not 1 <= limit <= _MAX_SQLITE_INTEGER
            or isinstance(lease_seconds, bool)
            or not _is_finite(lease_seconds) or lease_seconds <= 0
        ):
            raise ValueError("worker_id, positive limit, and finite positive lease are required")
        current = self._current_time(now)
        lease_until = self._deadline(current, lease_seconds)
        connection = self._connection()
        try:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                "SELECT id,topic,payload,attempts FROM outbox_messages "
                "WHERE delivered_at IS NULL AND available_at <= ? "
                "AND (lease_until IS NULL OR lease_until <= ?) "
                "ORDER BY id LIMIT ?",
                (current, current, limit),
            ).fetchall()
            messages: list[Message] = []
            for message_id, topic, payload, attempts in rows:
                lease_token = worker_id + ":" + secrets.token_urlsafe(18)
                cursor = connection.execute(
                    "UPDATE outbox_messages SET locked_by=?,lease_until=?,attempts=attempts+1 "
                    "WHERE id=? AND delivered_at IS NULL "
                    "AND (lease_until IS NULL OR lease_until <= ?)",
                    (lease_token, lease_until, message_id, current),
                )
                if cursor.rowcount == 1:
                    messages.append(
                        Message(message_id, topic, bytes(payload), attempts + 1, lease_token)
                    )
            connection.commit()
            return messages
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def ack(self, message_id: int, lease_token: str, *, now: float | None = None) -> None:
        current = self._current_time(now)
        self._owned_update(
            "UPDATE outbox_messages SET delivered_at=?,locked_by=NULL,lease_until=NULL "
            "WHERE id=? AND locked_by=? AND delivered_at IS NULL AND lease_until > ?",
            (current, message_id, lease_token, current),
        )

    def retry(
        self,
        message_id: int,
        lease_token: str,
        *,
        delay_seconds: float,
        error: str,
        now: float | None = None,
    ) -> None:
        if not isinstance(error, str):
            raise TypeError("error must be str")
        if isinstance(delay_seconds, bool) or not _is_finite(delay_seconds) or delay_seconds < 0:
            raise ValueError("delay_seconds must be finite and non-negative")
        current = self._current_time(now)
        available_at = self._deadline(current, delay_seconds)
        self._owned_update(
            "UPDATE outbox_messages SET available_at=?,last_error=?,locked_by=NULL,lease_until=NULL "
            "WHERE id=? AND locked_by=? AND delivered_at IS NULL AND lease_until > ?",
            (available_at, error[:2000], message_id, lease_token, current),
        )

    def extend(
        self,
        message_id: int,
        lease_token: str,
        *,
        lease_seconds: float,
        now: float | None = None,
    ) -> None:
        if isinstance(lease_seconds, bool) or not _is_finite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease_seconds must be finite and positive")
        current = self._current_time(now)
        lease_until = self._deadline(current, lease_seconds)
        self._owned_update(
            "UPDATE outbox_messages SET lease_until=MAX(lease_until, ?) "
            "WHERE id=? AND locked_by=? AND delivered_at IS NULL AND lease_until > ?",
            (lease_until, message_id, lease_token, current),
        )

    @staticmethod
    def _current_time(now: float | None) -> float:
        current = time.time() if now is None else now
        if isinstance(current, bool) or not _is_storable_time(current):
            raise ValueError("now must be finite and storable")
        return current

    @staticmethod
    def _deadline(current: float, duration: float) -> float:
        try:
            deadline = current + duration
        except OverflowError as error:
            raise ValueError("scheduled time must be finite and storable") from error
        if not _is_storable_time(deadline):
            raise ValueError("scheduled time must be finite and storable")
        return deadline

    def _owned_update(self, statement: str, parameters: tuple[object, ...]) -> None:
        connection = self._connection()
        try:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(statement, parameters)
            if cursor.rowcount != 1:
                raise LeaseLost("message is missing, delivered, or held by another worker")
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()
