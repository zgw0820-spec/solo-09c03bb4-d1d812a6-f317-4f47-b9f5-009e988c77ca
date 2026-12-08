"""Tests for multi-page b-trees: interior pages and row relocation."""

from __future__ import annotations

import shutil
import sqlite3

from app.btree import BTREE_INTERIOR_TABLE, PageStore, introspect_table
from app.wal import parse_wal
from tests.conftest import analyze


def _seed_many_rows(con, count: int):
    con.executemany(
        "INSERT INTO meter(meter_no, multiplier, note) VALUES (?, ?, ?)",
        [(f"M-{i:05d}", float(i), f"note-{i}") for i in range(count)],
    )
    con.commit()


def test_multi_page_tree_history_and_traversal(tmp_path):
    work = tmp_path / "multi"
    work.mkdir()
    db_path = work / "many.db"
    con = sqlite3.connect(db_path)
    # Bake the small page size into the file before switching to WAL.
    con.execute("PRAGMA page_size=512")
    con.execute(
        "CREATE TABLE meter (meter_no TEXT PRIMARY KEY, multiplier REAL NOT NULL, note TEXT)"
    )
    con.commit()
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=0")
    # Enough rows to split the table b-tree across several pages.
    _seed_many_rows(con, 400)
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    backup = work / "backup.db"
    shutil.copyfile(db_path, backup)

    info = introspect_table(backup, "meter")
    probe = PageStore(backup, 512, 0)
    page_types = {probe.read_page(info.root_page)[0]}
    # Walk to discover whether an interior page exists.
    stack = [info.root_page]
    while stack:
        pno = stack.pop()
        page = probe.read_page(pno)
        page_types.add(page[0])
        if page[0] == BTREE_INTERIOR_TABLE:
            cell_count = int.from_bytes(page[3:5], "big")
            stack.append(int.from_bytes(page[8:12], "big"))
            for i in range(cell_count):
                ptr = int.from_bytes(page[12 + 2 * i : 14 + 2 * i], "big")
                stack.append(int.from_bytes(page[ptr : ptr + 4], "big"))
    probe.close()
    assert BTREE_INTERIOR_TABLE in page_types

    target = "M-00250"
    con.execute("UPDATE meter SET multiplier=500.0 WHERE meter_no=?", (target,))
    con.commit()
    con.execute("UPDATE meter SET multiplier=250.0 WHERE meter_no=?", (target,))
    con.commit()
    wal_path = work / "saved.wal"
    shutil.copyfile(db_path.with_name("many.db-wal"), wal_path)
    con.close()

    wal = parse_wal(wal_path.read_bytes())
    assert wal.page_size == 512
    history, _ = analyze(backup, wal_path, meter_no=target)
    assert history.baseline.multiplier == 250.0
    pairs = [(c.old["multiplier"], c.new["multiplier"]) for c in history.changes]
    assert pairs == [(250.0, 500.0), (500.0, 250.0)]

    # A meter never touched by any WAL transaction has no changes.
    untouched, _ = analyze(backup, wal_path, meter_no="M-00007")
    assert untouched.changes == []
    assert untouched.baseline.multiplier == 7.0
