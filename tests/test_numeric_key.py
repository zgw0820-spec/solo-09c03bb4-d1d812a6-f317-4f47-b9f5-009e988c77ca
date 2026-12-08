"""Tests for numeric meter keys stored as INTEGER/REAL rather than TEXT."""

from __future__ import annotations

import shutil
import sqlite3

from tests.conftest import analyze


def test_integer_meter_key_matched_by_string_query(tmp_path):
    work = tmp_path / "numeric"
    work.mkdir()
    db_path = work / "num.db"
    con = sqlite3.connect(db_path)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=0")
    # meter_no has no TEXT affinity, so integer literals stay integers.
    con.execute("CREATE TABLE meter (meter_no INTEGER PRIMARY KEY, multiplier REAL)")
    con.executemany(
        "INSERT INTO meter(meter_no, multiplier) VALUES (?, ?)",
        [(1001, 1.0), (2002, 2.0)],
    )
    con.commit()
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    backup = work / "backup.db"
    shutil.copyfile(db_path, backup)

    con.execute("UPDATE meter SET multiplier=100.0 WHERE meter_no=1001")
    con.commit()
    con.execute("UPDATE meter SET multiplier=1.0 WHERE meter_no=1001")
    con.commit()
    wal_path = work / "saved.wal"
    shutil.copyfile(db_path.with_name("num.db-wal"), wal_path)
    con.close()

    history, _ = analyze(backup, wal_path, meter_no="1001")
    assert history.baseline.present is True
    assert history.baseline.multiplier == 1.0
    pairs = [(c.old["multiplier"], c.new["multiplier"]) for c in history.changes]
    assert pairs == [(1.0, 100.0), (100.0, 1.0)]
