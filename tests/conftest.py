"""Shared fixtures: build a checkpointed backup + never-checkpointed WAL."""

from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

import pytest

from app.btree import HistoryAnalyzer, introspect_table
from app.storage import DatasetStore
from app.wal import parse_wal


def make_wal_database(work: Path, page_size: int | None = None) -> tuple[Path, Path]:
    """Return (backup_db_path, wal_path) after the documented scenario.

    The main database is fully checkpointed and snapshotted before any test
    transaction.  A 1 KiB page cache (``cache_size=-1``) makes SQLite spill a
    dirty page into the WAL before the final transaction commits, which is
    exactly the state a crash leaves behind: a checksum-valid frame with
    ``db_size_after_commit == 0``.
    """
    work.mkdir(parents=True, exist_ok=True)
    db_path = work / "meter.db"
    con = sqlite3.connect(db_path)
    # A non-default page size must be set while the file is still empty.
    if page_size is not None:
        con.execute(f"PRAGMA page_size={page_size}")
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=0")
    con.execute("PRAGMA cache_size=-1")
    con.execute(
        "CREATE TABLE meter (meter_no TEXT PRIMARY KEY, multiplier REAL NOT NULL, note TEXT)"
    )
    con.executemany(
        "INSERT INTO meter(meter_no, multiplier, note) VALUES (?, ?, ?)",
        [("M-1001", 1.0, "base"), ("M-2002", 2.0, "other"), ("M-3003", 3.0, "gone")],
    )
    con.commit()
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    # Snapshot the checkpointed main database *before* any WAL transactions.
    backup_path = work / "backup.db"
    shutil.copyfile(db_path, backup_path)

    con.execute("UPDATE meter SET multiplier=100.0 WHERE meter_no='M-1001'")
    con.commit()  # txn A: erroneous change
    con.execute("UPDATE meter SET multiplier=1.0 WHERE meter_no='M-1001'")
    con.commit()  # txn B: correction
    con.execute("UPDATE meter SET multiplier=2.5 WHERE meter_no='M-2002'")
    con.commit()  # txn C: unrelated meter
    con.execute("UPDATE meter SET multiplier=7.0 WHERE meter_no='M-1001'")
    con.execute("UPDATE meter SET multiplier=1.0 WHERE meter_no='M-1001'")
    con.commit()  # txn D: two writes in one transaction
    con.execute("DELETE FROM meter WHERE meter_no='M-3003'")
    con.commit()  # txn E: delete
    con.execute("INSERT INTO meter(meter_no, multiplier, note) VALUES ('M-4004', 4.0, 'new')")
    con.commit()  # txn F: insert

    # Uncommitted transaction: force the dirty page into the WAL via cache
    # pressure, never call commit, then copy the WAL before closing.
    con.execute("UPDATE meter SET multiplier=999.0 WHERE meter_no='M-1001'")
    con.execute(
        "SELECT count(*) FROM meter "
        "CROSS JOIN meter AS a CROSS JOIN meter AS b"
    ).fetchall()

    wal_path = work / "saved.wal"
    shutil.copyfile(db_path.with_name(db_path.name + "-wal"), wal_path)
    con.close()  # closing would checkpoint/delete the original WAL
    return backup_path, wal_path


def analyze(db_path: Path, wal_path: Path, meter_no: str = "M-1001"):
    wal = parse_wal(wal_path.read_bytes())
    info = introspect_table(db_path, "meter")
    analyzer = HistoryAnalyzer(
        db_path, wal, info,
        meter_no=meter_no, meter_column="meter_no",
        value_column_name="multiplier",
    )
    return analyzer.analyze(), wal


@pytest.fixture()
def tmp_work(tmp_path: Path) -> Path:
    work = tmp_path / "work"
    work.mkdir()
    return work


@pytest.fixture()
def built_dataset(tmp_work):
    return make_wal_database(tmp_work)


@pytest.fixture()
def store(tmp_path):
    return DatasetStore(tmp_path / "data")
