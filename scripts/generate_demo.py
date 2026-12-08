#!/usr/bin/env python3
"""Generate demo fixtures: a checkpointed backup plus a never-checkpointed WAL.

Scenario for meter M-1001 (the maintenance team's case):

  baseline backup: M-1001 multiplier = 1.0
  txn 1  set multiplier to 100.0        -> wrong value committed
  txn 2  set it back to 1.0             -> correction committed
  txn 3  touch M-2002 only              -> M-1001 must not appear
  txn 4  M-1001 updated twice in one
         transaction (1 -> 7 -> 1)      -> one entry, pre/post comparison only
  txn 5  delete M-3003, insert M-4004   -> missing-side markers demonstrated
  txn 6  uncommitted M-1001 update      -> a checksum-valid frame with no
                                           commit frame, produced via tiny
                                           page-cache pressure, as a crash
                                           would leave behind

The script writes:
  <outdir>/main.db                    checkpointed main database backup
  <outdir>/incoming.wal               full valid WAL incl. uncommitted frame
  <outdir>/incoming.truncated.wal     valid prefix, tail cut mid-frame
  <outdir>/incoming.corrupt.wal       trailing frame checksum byte flipped
  <outdir>/expected.json              deterministic expected values
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import sys
from pathlib import Path

# Allow both ``python -m scripts.generate_demo`` and direct execution.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.wal_fixtures import corrupt_trailing_frame, truncate_after_last_commit

TABLE_DDL = (
    "CREATE TABLE meter ("
    "meter_no TEXT PRIMARY KEY, "
    "multiplier REAL NOT NULL, "
    "note TEXT)"
)


def build(outdir: Path) -> dict:
    outdir.mkdir(parents=True, exist_ok=True)
    work = outdir / "_work"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir()
    db_path = work / "meter.db"

    con = sqlite3.connect(db_path)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=0")
    # A 1 KiB cache forces dirty pages to spill into the WAL before commit.
    con.execute("PRAGMA cache_size=-1")
    con.execute(TABLE_DDL)
    con.executemany(
        "INSERT INTO meter(meter_no, multiplier, note) VALUES (?, ?, ?)",
        [
            ("M-1001", 1.0, "baseline"),
            ("M-2002", 2.0, "bystander"),
            ("M-3003", 3.0, "will be deleted"),
        ],
    )
    con.commit()
    # Checkpoint and truncate so the backup represents a clean main database.
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    backup = outdir / "main.db"
    shutil.copyfile(db_path, backup)

    con.execute("UPDATE meter SET multiplier=100.0, note='wrong' WHERE meter_no='M-1001'")
    con.commit()  # txn 1: erroneous multiplier change
    con.execute("UPDATE meter SET multiplier=1.0, note='restored' WHERE meter_no='M-1001'")
    con.commit()  # txn 2: correction back to the original multiplier
    con.execute("UPDATE meter SET multiplier=2.5 WHERE meter_no='M-2002'")
    con.commit()  # txn 3: another meter only
    con.execute("UPDATE meter SET multiplier=7.0 WHERE meter_no='M-1001'")
    con.execute("UPDATE meter SET multiplier=1.0, note='one txn two writes' WHERE meter_no='M-1001'")
    con.commit()  # txn 4: repeated updates inside one transaction
    con.execute("DELETE FROM meter WHERE meter_no='M-3003'")
    con.commit()  # txn 5a: delete
    con.execute("INSERT INTO meter(meter_no, multiplier, note) VALUES ('M-4004', 4.0, 'new')")
    con.commit()  # txn 5b: insert

    # txn 6: uncommitted write, forced into the WAL by cache pressure.
    con.execute("UPDATE meter SET multiplier=999.0 WHERE meter_no='M-1001'")
    con.execute(
        "SELECT count(*) FROM meter "
        "CROSS JOIN meter AS a CROSS JOIN meter AS b"
    ).fetchall()

    full_wal = outdir / "incoming.wal"
    shutil.copyfile(db_path.with_name(db_path.name + "-wal"), full_wal)
    con.close()  # would checkpoint/remove the original WAL

    blob = full_wal.read_bytes()
    (outdir / "incoming.truncated.wal").write_bytes(truncate_after_last_commit(blob))
    (outdir / "incoming.corrupt.wal").write_bytes(corrupt_trailing_frame(blob))

    shutil.rmtree(work)

    expected = {
        "meter_no": "M-1001",
        "table": "meter",
        "columns": {"meter_column": "meter_no", "multiplier_column": "multiplier"},
        "M-1001_history_values": [
            {"sequence": 1, "old": 1.0, "new": 100.0},
            {"sequence": 2, "old": 100.0, "new": 1.0},
        ],
        "repeated_updates_one_txn": "collapses to no history entry (1.0 -> 1.0)",
        "missing_side_demo": {
            "M-3003": "last entry has new_state=missing (delete)",
            "M-4004": "first entry has old_state=missing (insert)",
        },
        "uncommitted_multiplier_ignored": 999.0,
        "wal_fixtures": {
            "incoming.wal": "intact; trailing uncommitted frame ignored",
            "incoming.truncated.wal": "tail cut mid-frame after the last commit",
            "incoming.corrupt.wal": "trailing frame checksum corrupted",
        },
    }
    (outdir / "expected.json").write_text(
        json.dumps(expected, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return expected


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out",
        default=os.environ.get("DEMO_OUT", "/data/demo"),
        help="output directory for the fixtures",
    )
    args = parser.parse_args()
    expected = build(Path(args.out))
    print(json.dumps({"generated": args.out, **expected}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
