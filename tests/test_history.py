"""Tests for commit-by-commit multiplier history reconstruction."""

from __future__ import annotations

from app.wal import parse_wal
from scripts.wal_fixtures import corrupt_trailing_frame, truncate_after_last_commit
from tests.conftest import analyze, make_wal_database


def test_baseline_and_wrong_then_restored_changes(built_dataset):
    db_path, wal_path = built_dataset
    history, wal = analyze(db_path, wal_path, meter_no="M-1001")
    assert history.baseline.present is True
    assert history.baseline.multiplier == 1.0
    # txn A (1 -> 100), txn B (100 -> 1); txn D collapses (1 -> 1).
    value_changes = [(c.old["multiplier"], c.new["multiplier"]) for c in history.changes]
    assert value_changes == [(1.0, 100.0), (100.0, 1.0)]
    for change in history.changes:
        assert change.old_state == "present" and change.new_state == "present"
    # commit frames reported are real WAL commit ordinals
    for change in history.changes:
        assert change.commit_frame in wal.commit_frames


def test_repeated_updates_in_one_transaction_collapse(built_dataset):
    db_path, wal_path = built_dataset
    history, _ = analyze(db_path, wal_path, meter_no="M-1001")
    # txn D (4th commit) wrote M-1001 twice but ended at its starting value.
    d_commit = parse_wal(wal_path.read_bytes()).commit_frames[3]
    assert all(change.commit_frame != d_commit for change in history.changes)


def test_unrelated_transaction_emits_nothing(built_dataset):
    db_path, wal_path = built_dataset
    history, _ = analyze(db_path, wal_path, meter_no="M-1001")
    c_commit = parse_wal(wal_path.read_bytes()).commit_frames[2]
    assert all(change.commit_frame != c_commit for change in history.changes)


def test_uncommitted_trailing_frame_ignored(built_dataset):
    db_path, wal_path = built_dataset
    history, wal = analyze(db_path, wal_path, meter_no="M-1001")
    assert wal.intact is True
    assert history.uncommitted_frames_after_last_commit == 1
    final = history.changes[-1]
    assert final.new["multiplier"] == 1.0  # not 999.0


def test_delete_marks_new_side_missing(built_dataset):
    db_path, wal_path = built_dataset
    history, _ = analyze(db_path, wal_path, meter_no="M-3003")
    assert history.baseline.present is True
    assert history.baseline.multiplier == 3.0
    delete_entry = history.changes[-1]
    assert delete_entry.old_state == "present"
    assert delete_entry.new_state == "missing"
    assert delete_entry.old == {"multiplier": 3.0}
    assert delete_entry.new is None


def test_insert_marks_old_side_missing(built_dataset):
    db_path, wal_path = built_dataset
    history, _ = analyze(db_path, wal_path, meter_no="M-4004")
    assert history.baseline.present is False
    insert_entry = history.changes[0]
    assert insert_entry.old_state == "missing"
    assert insert_entry.new_state == "present"
    assert insert_entry.old is None
    assert insert_entry.new == {"multiplier": 4.0}


def test_unknown_meter_has_no_changes(built_dataset):
    db_path, wal_path = built_dataset
    history, _ = analyze(db_path, wal_path, meter_no="NO-SUCH-METER")
    assert history.baseline.present is False
    assert history.changes == []


def test_truncated_wal_covers_only_valid_prefix(tmp_path):
    work = tmp_path / "w"
    work.mkdir()
    db_path, wal_path = make_wal_database(work)
    blob = wal_path.read_bytes()
    wal = parse_wal(blob)
    last_commit = wal.last_verified_commit_frame
    wal_path.write_bytes(truncate_after_last_commit(blob))
    history, damaged = analyze(db_path, wal_path, meter_no="M-1001")
    assert damaged.error_kind == "truncated"
    assert history.intact is False
    assert history.error_frame_index == last_commit + 1
    assert history.last_verified_commit_frame == last_commit
    value_changes = [(c.old["multiplier"], c.new["multiplier"]) for c in history.changes]
    # First two committed transactions (wrong change + restore) survive.
    assert value_changes == [(1.0, 100.0), (100.0, 1.0)]
    assert all(c.commit_frame <= last_commit for c in history.changes)


def test_corrupt_tail_keeps_last_verified_commit(tmp_path):
    work = tmp_path / "w"
    work.mkdir()
    db_path, wal_path = make_wal_database(work)
    blob = wal_path.read_bytes()
    wal = parse_wal(blob)
    last_commit = wal.last_verified_commit_frame
    wal_path.write_bytes(corrupt_trailing_frame(blob))
    history, damaged = analyze(db_path, wal_path, meter_no="M-1001")
    assert damaged.error_kind == "corrupted"
    assert history.last_verified_commit_frame == last_commit
    assert history.error_frame_index == len(wal.frames)
    value_changes = [(c.old["multiplier"], c.new["multiplier"]) for c in history.changes]
    assert value_changes == [(1.0, 100.0), (100.0, 1.0)]


def test_backup_file_is_not_modified(tmp_path):
    work = tmp_path / "w"
    work.mkdir()
    db_path, wal_path = make_wal_database(work)
    before = db_path.read_bytes()
    analyze(db_path, wal_path, meter_no="M-1001")
    analyze(db_path, wal_path, meter_no="M-3003")
    assert db_path.read_bytes() == before
    # No -wal/-shm sidecar is ever created next to the backup.
    assert not db_path.with_name(db_path.name + "-wal").exists()
    assert not db_path.with_name(db_path.name + "-shm").exists()


def test_alternate_page_size(tmp_path):
    work = tmp_path / "w"
    work.mkdir()
    db_path, wal_path = make_wal_database(work, page_size=1024)
    history, wal = analyze(db_path, wal_path, meter_no="M-1001")
    assert wal.page_size == 1024
    value_changes = [(c.old["multiplier"], c.new["multiplier"]) for c in history.changes]
    assert value_changes == [(1.0, 100.0), (100.0, 1.0)]
