"""Tests for overflow-page payload decoding and multi-page b-trees."""

from __future__ import annotations

import shutil
import sqlite3

from app.btree import PageStore, find_row, introspect_table
from app.wal import parse_wal
from tests.conftest import analyze


def _open_small_page_db(db_path):
    # Create the schema in rollback-journal mode so the small page size is
    # baked into the file, then switch to WAL.
    con = sqlite3.connect(db_path)
    con.execute("PRAGMA page_size=512")
    con.execute("CREATE TABLE meter (meter_no TEXT PRIMARY KEY, multiplier REAL, note TEXT)")
    con.commit()
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=0")
    return con


def test_overflow_record_roundtrip(tmp_path):
    work = tmp_path / "overflow"
    work.mkdir()
    db_path = work / "big.db"
    con = _open_small_page_db(db_path)
    big_note = "X" * 4000  # far larger than one 512-byte page -> overflow chain
    con.execute(
        "INSERT INTO meter(meter_no, multiplier, note) VALUES (?, ?, ?)",
        ("BIG-1", 1.5, big_note),
    )
    con.commit()
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    backup = work / "backup.db"
    shutil.copyfile(db_path, backup)

    con.execute("UPDATE meter SET multiplier=10.5 WHERE meter_no='BIG-1'")
    con.commit()
    wal_path = work / "saved.wal"
    shutil.copyfile(db_path.with_name("big.db-wal"), wal_path)
    con.close()

    wal = parse_wal(wal_path.read_bytes())
    assert wal.page_size == 512
    info = introspect_table(backup, "meter")
    store = PageStore(backup, wal.page_size, 0)

    baseline = find_row(store, info.root_page, info.column_index["meter_no"], "BIG-1")
    assert baseline is not None
    assert baseline[1] == 1.5
    assert baseline[2] == big_note

    for frame in wal.frames:
        store.apply_frame(frame)
    final = find_row(store, info.root_page, info.column_index["meter_no"], "BIG-1")
    assert final[1] == 10.5
    assert final[2] == big_note
    store.close()


def test_history_with_overflow_record(tmp_path):
    work = tmp_path / "overflow-history"
    work.mkdir()
    db_path = work / "big.db"
    con = _open_small_page_db(db_path)
    con.execute(
        "INSERT INTO meter(meter_no, multiplier, note) VALUES (?, ?, ?)",
        ("BIG-2", 2.0, "Y" * 3000),
    )
    con.commit()
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    backup = work / "backup.db"
    shutil.copyfile(db_path, backup)
    con.execute("UPDATE meter SET multiplier=20.0 WHERE meter_no='BIG-2'")
    con.commit()
    con.execute("UPDATE meter SET multiplier=2.0 WHERE meter_no='BIG-2'")
    con.commit()
    wal_path = work / "saved.wal"
    shutil.copyfile(db_path.with_name("big.db-wal"), wal_path)
    con.close()

    history, wal = analyze(backup, wal_path, meter_no="BIG-2")
    assert wal.intact is True
    pairs = [(c.old["multiplier"], c.new["multiplier"]) for c in history.changes]
    assert pairs == [(2.0, 20.0), (20.0, 2.0)]
