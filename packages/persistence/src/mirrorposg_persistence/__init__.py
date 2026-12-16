"""Synchronous stores for opaque checkpoints and append-only records.

A timeline's cursor is its record count. Use each store from a single thread.
"""

import sqlite3
from os import PathLike

# Positions start at 1, so a timeline's highest position equals its cursor.
_SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoints (
    session TEXT NOT NULL,
    timeline TEXT NOT NULL,
    data BLOB NOT NULL,
    PRIMARY KEY (session, timeline)
);
CREATE TABLE IF NOT EXISTS records (
    session TEXT NOT NULL,
    timeline TEXT NOT NULL,
    position INTEGER NOT NULL,
    data BLOB NOT NULL,
    PRIMARY KEY (session, timeline, position)
);
"""


def _check_cursor(expected: int, actual: int) -> None:
    if expected != actual:
        raise ValueError(f"cursor mismatch: expected {expected}, found {actual}")


class MemoryStore:
    """Volatile store whose contents live as long as the instance."""

    def __init__(self) -> None:
        self._checkpoints: dict[tuple[str, str], bytes] = {}
        self._records: dict[tuple[str, str], list[bytes]] = {}

    def save(
        self,
        session: str,
        timeline: str,
        expected_cursor: int,
        checkpoint: bytes,
        records: list[bytes],
    ) -> None:
        _check_cursor(expected_cursor, self.cursor(session, timeline))
        self._checkpoints[session, timeline] = checkpoint
        self._records.setdefault((session, timeline), []).extend(records)

    def load(self, session: str, timeline: str) -> bytes | None:
        return self._checkpoints.get((session, timeline))

    def read(self, session: str, timeline: str, after: int = 0) -> list[bytes]:
        start = max(after, 0)  # A negative slice start would count from the end.
        return self._records.get((session, timeline), [])[start:]

    def cursor(self, session: str, timeline: str) -> int:
        return len(self._records.get((session, timeline), []))

    def close(self) -> None:
        """Do nothing; there are no resources to release."""


class SQLiteStore:
    """Durable store in a single SQLite file."""

    def __init__(self, path: str | PathLike[str]) -> None:
        # No implicit transactions: save() begins its own before reading the cursor.
        self._db = sqlite3.connect(path, isolation_level=None)
        self._db.executescript(_SCHEMA)

    def save(
        self,
        session: str,
        timeline: str,
        expected_cursor: int,
        checkpoint: bytes,
        records: list[bytes],
    ) -> None:
        with self._db:  # Commits on success, rolls back on any error.
            # Take the write lock first so the cursor cannot move after the check.
            self._db.execute("BEGIN IMMEDIATE")
            _check_cursor(expected_cursor, self.cursor(session, timeline))
            self._db.execute(
                "INSERT OR REPLACE INTO checkpoints VALUES (?, ?, ?)",
                (session, timeline, checkpoint),
            )
            self._db.executemany(
                "INSERT INTO records VALUES (?, ?, ?, ?)",
                (
                    (session, timeline, position, record)
                    for position, record in enumerate(records, expected_cursor + 1)
                ),
            )

    def load(self, session: str, timeline: str) -> bytes | None:
        row: tuple[bytes] | None = self._db.execute(
            "SELECT data FROM checkpoints WHERE session = ? AND timeline = ?",
            (session, timeline),
        ).fetchone()
        return None if row is None else row[0]

    def read(self, session: str, timeline: str, after: int = 0) -> list[bytes]:
        rows: list[tuple[bytes]] = self._db.execute(
            "SELECT data FROM records"
            " WHERE session = ? AND timeline = ? AND position > ? ORDER BY position",
            (session, timeline, after),
        ).fetchall()
        return [data for (data,) in rows]

    def cursor(self, session: str, timeline: str) -> int:
        row: tuple[int | None] = self._db.execute(
            "SELECT MAX(position) FROM records WHERE session = ? AND timeline = ?",
            (session, timeline),
        ).fetchone()
        return row[0] or 0

    def close(self) -> None:
        self._db.close()
