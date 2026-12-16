"""Conformance tests shared by both stores, plus SQLite rollback and reopen."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from mirrorposg_persistence import MemoryStore, SQLiteStore

type Store = MemoryStore | SQLiteStore


@pytest.fixture(params=["memory", "sqlite"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Store]:
    path = tmp_path / "store.db"
    adapter: Store = MemoryStore() if request.param == "memory" else SQLiteStore(path)
    with closing(adapter):
        yield adapter


def test_sessions_and_timelines_are_isolated(store: Store) -> None:
    saved = {("a", "bc"): b"1", ("ab", "c"): b"2", ("a", "c"): b"3"}
    for (session, timeline), value in saved.items():
        store.save(session, timeline, 0, value, [value])
    for (session, timeline), value in saved.items():
        assert store.load(session, timeline) == value
        assert store.read(session, timeline) == [value]
        assert store.cursor(session, timeline) == 1
    # Never saved, though its session and its timeline each appear above.
    assert store.load("ab", "bc") is None
    assert store.read("ab", "bc") == []
    assert store.cursor("ab", "bc") == 0


def test_records_keep_append_order(store: Store) -> None:
    records = [bytes([value]) for value in reversed(range(12))]
    store.save("s", "t", 0, b"one", records[:5])
    store.save("s", "t", 5, b"two", records[5:])
    assert store.load("s", "t") == b"two"
    assert store.cursor("s", "t") == 12
    for after in (0, 5, 11, 12):
        assert store.read("s", "t", after) == records[after:]


def test_pending_save_replaces_only_the_checkpoint(store: Store) -> None:
    store.save("s", "t", 0, b"pending", [])
    assert store.load("s", "t") == b"pending"
    assert store.cursor("s", "t") == 0
    store.save("s", "t", 0, b"", [b"a"])
    assert store.load("s", "t") == b""  # Empty, not missing.
    assert store.read("s", "t") == [b"a"]


@pytest.mark.parametrize(("expected", "records"), [(0, [b"b"]), (2, [b"b"]), (0, [])])
def test_cursor_mismatch_changes_nothing(store: Store, expected: int, records: list[bytes]) -> None:
    store.save("s", "t", 0, b"old", [b"a"])
    with pytest.raises(ValueError, match="cursor mismatch"):
        store.save("s", "t", expected, b"new", records)
    assert store.load("s", "t") == b"old"
    assert store.read("s", "t") == [b"a"]
    store.save("s", "t", 1, b"new", [b"b"])
    assert store.read("s", "t") == [b"a", b"b"]


def test_sqlite_rolls_back_a_failed_append(tmp_path: Path) -> None:
    invalid: Any = None  # Violates NOT NULL after the checkpoint is replaced.
    with closing(SQLiteStore(tmp_path / "store.db")) as sqlite:
        sqlite.save("s", "t", 0, b"old", [b"a"])
        with pytest.raises(sqlite3.IntegrityError):
            sqlite.save("s", "t", 1, b"new", [b"b", invalid])
        assert sqlite.load("s", "t") == b"old"
        assert sqlite.read("s", "t") == [b"a"]


def test_sqlite_reopen_keeps_state(tmp_path: Path) -> None:
    path = tmp_path / "store.db"
    with closing(SQLiteStore(path)) as first:
        first.save("s", "t", 0, b"one", [b"a", b"b"])
    with closing(SQLiteStore(path)) as reopened:
        assert reopened.load("s", "t") == b"one"
        assert reopened.read("s", "t") == [b"a", b"b"]
        reopened.save("s", "t", 2, b"two", [b"c"])
        assert reopened.read("s", "t", 2) == [b"c"]
