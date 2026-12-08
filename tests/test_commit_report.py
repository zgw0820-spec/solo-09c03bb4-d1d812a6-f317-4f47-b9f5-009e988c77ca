"""Tests for the per-commit WAL write report grouped by page ownership."""

from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

import pytest

from app.btree import PageStore
from app.ownership import scan_ownership
from app.report import build_commit_write_report
from app.storage import DatasetStore, StorageError, read_db_header
from app.wal import FRAME_HEADER_SIZE, parse_wal
from scripts.wal_fixtures import corrupt_trailing_frame
from tests.conftest import make_reuse_database


@pytest.fixture()
def reuse_dataset(tmp_work):
    return make_reuse_database(tmp_work)


def _parse(db_path: Path, wal_path: Path):
    page_size, reserved = read_db_header(db_path)
    wal = parse_wal(wal_path.read_bytes(), db_page_size=page_size)
    return wal, page_size, reserved


def _report(db_path, wal_path, commit_frame):
    wal, page_size, reserved = _parse(db_path, wal_path)
    return build_commit_write_report(db_path, page_size, reserved, wal, commit_frame), wal


def _reuse_commit(wal) -> int:
    """The big device-ledger commit is the last verified commit frame."""
    return wal.commit_frames[-1]


def test_backup_scan_attributes_every_page(reuse_dataset):
    db_path, _wal_path = reuse_dataset
    page_size, reserved = read_db_header(db_path)
    store = PageStore(db_path, page_size, reserved)
    try:
        scan = scan_ownership(store)
    finally:
        store.close()
    assert scan.db_pages > 0
    for page_no in range(1, scan.db_pages + 1):
        owner = scan.owner_of(page_no)
        assert owner.kind != "none" or owner.detail == "free", (
            f"page {page_no} unexpectedly unattributed: {owner}"
        )
    names = {(o.kind, o.name) for o in scan.owners.values()}
    assert ("table", "meter") in names
    assert ("table", "device") in names
    assert ("table", "sqlite_master") in names
    assert ("index", "idx_device_zone") in names
    assert ("index", "sqlite_autoindex_device_1") in names


def test_groups_sum_to_transaction_total_for_every_commit(reuse_dataset):
    db_path, wal_path = reuse_dataset
    wal, page_size, reserved = _parse(db_path, wal_path)
    frame_bytes = FRAME_HEADER_SIZE + wal.page_size
    for commit in wal.commit_frames:
        report = build_commit_write_report(
            db_path, page_size, reserved, wal, commit
        )
        assert report.frame_bytes == frame_bytes
        assert report.total_wal_bytes == report.frame_count * frame_bytes
        assert sum(group.wal_bytes for group in report.groups) == report.total_wal_bytes
        assert sum(group.frame_count for group in report.groups) == report.frame_count
        # Per-page counts add up to the group, and frames are 1-based ordinals.
        for group in report.groups:
            assert sum(page.frame_count for page in group.pages) == group.frame_count
            assert all(
                page.wal_bytes == page.frame_count * frame_bytes
                for page in group.pages
            )
        previous = [c for c in wal.commit_frames if c < commit]
        assert report.first_frame == (previous[-1] if previous else 0) + 1


def test_same_page_written_by_multiple_frames_counted_per_frame(reuse_dataset):
    db_path, wal_path = reuse_dataset
    wal, _page_size, _reserved = _parse(db_path, wal_path)
    # The third commit's transaction updates M-1001 twice; cache pressure
    # spills the same meter leaf page into two frames of one transaction.
    commit = wal.commit_frames[2]
    report, _ = _report(db_path, wal_path, commit)
    assert report.frame_count == 2
    (group,) = report.groups
    assert group.owner_before.name == "meter" and group.owner_after.name == "meter"
    (page,) = group.pages
    assert page.frame_count == 2
    assert page.wal_bytes == 2 * report.frame_bytes
    assert group.wal_bytes == 2 * report.frame_bytes
    assert report.ownership_changes == ()


def test_index_page_reuse_flip_lists_pages_and_both_names(reuse_dataset):
    db_path, wal_path = reuse_dataset
    wal, _page_size, _reserved = _parse(db_path, wal_path)
    report, _ = _report(db_path, wal_path, _reuse_commit(wal))
    flips = {
        (c.owner_before.kind, c.owner_before.name, c.owner_after.kind, c.owner_after.name)
        for c in report.ownership_changes
    }
    # A page that used to belong to the zone index now serves the table.
    assert ("index", "idx_device_zone", "table", "device") in flips
    changed_pages = [c.page_no for c in report.ownership_changes]
    assert changed_pages == sorted(changed_pages)
    # The flip is also visible as a group pairing the two owners.
    assert any(
        g.owner_before.name == "idx_device_zone" and g.owner_after.name == "device"
        for g in report.groups
    )


def test_unallocated_side_marked_for_new_pages(reuse_dataset):
    db_path, wal_path = reuse_dataset
    wal, _page_size, _reserved = _parse(db_path, wal_path)
    report, _ = _report(db_path, wal_path, _reuse_commit(wal))
    fresh = [
        c for c in report.ownership_changes if c.owner_before.kind == "none"
    ]
    assert fresh, "expected pages allocated by the big transaction"
    for change in fresh:
        assert change.owner_before.name is None
        assert change.owner_before.detail == "unallocated"
        assert change.owner_after.kind in ("table", "index")
        assert change.owner_after.name


def test_delete_only_transaction_marks_free_side(tmp_work):
    work = tmp_work / "purge"
    work.mkdir()
    db_path = work / "ledger.db"
    con = sqlite3.connect(db_path)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=0")
    con.execute("PRAGMA cache_size=-1")
    con.execute(
        "CREATE TABLE device (device_no TEXT PRIMARY KEY, zone TEXT NOT NULL, note TEXT)"
    )
    con.execute("CREATE INDEX idx_device_zone ON device(zone)")
    con.executemany(
        "INSERT INTO device(device_no, zone, note) VALUES (?, ?, ?)",
        [(f"D-{i:04d}", f"zone-{i % 5:02d}", f"note-{i}-" + "x" * 40) for i in range(300)],
    )
    con.commit()
    con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    backup = work / "backup.db"
    shutil.copyfile(db_path, backup)
    # Delete two thirds of the rows, scattered across the file: cache
    # pressure spills freed pages into the WAL before they reach the
    # freelist, so the commit writes pages that end up owner-less.
    con.execute("DELETE FROM device WHERE device_no >= 'D-0150' OR device_no < 'D-0050'")
    con.commit()
    wal_path = work / "saved.wal"
    shutil.copyfile(db_path.with_name(db_path.name + "-wal"), wal_path)
    con.close()

    wal, page_size, reserved = _parse(backup, wal_path)
    assert wal.commit_frames, "expected the purge commit"
    report = build_commit_write_report(
        backup, page_size, reserved, wal, wal.commit_frames[-1]
    )
    freed = [c for c in report.ownership_changes if c.owner_after.kind == "none"]
    assert freed, "expected pages to flip to no-owner after the purge"
    for change in freed:
        assert change.owner_after.detail == "free"
        assert change.owner_after.name is None
        assert change.owner_before.kind in ("table", "index")
    # The freelist itself is visible in the after-state scan.
    store = PageStore(backup, page_size, reserved)
    try:
        for frame in wal.frames:
            store.apply_frame(frame)
        scan = scan_ownership(store)
    finally:
        store.close()
    assert {c.page_no for c in freed} <= scan.freelist


def test_store_rejects_non_commit_frame(tmp_path, reuse_dataset):
    db_path, wal_path = reuse_dataset
    store = DatasetStore(tmp_path / "data")
    dataset = store.save_upload(db_path.read_bytes(), wal_path.read_bytes())
    wal = store.parse_wal(dataset)
    non_commit = next(
        f.index for f in wal.frames if f.index not in wal.commit_frames
    )
    with pytest.raises(StorageError, match="not a commit frame"):
        store.commit_write_report(dataset, non_commit)


def test_store_rejects_frame_beyond_corrupt_tail(tmp_path, reuse_dataset):
    db_path, wal_path = reuse_dataset
    corrupt = corrupt_trailing_frame(wal_path.read_bytes())
    store = DatasetStore(tmp_path / "data")
    dataset = store.save_upload(db_path.read_bytes(), corrupt)
    wal = store.parse_wal(dataset)
    assert wal.error_kind == "corrupted"
    beyond = wal.frames[-1].index + 1
    with pytest.raises(StorageError, match="outside the contiguous valid prefix"):
        store.commit_write_report(dataset, beyond)
    # The valid commits before the damaged tail remain queryable.
    report, _ = store.commit_write_report(dataset, wal.last_verified_commit_frame)
    assert report.commit_frame == wal.last_verified_commit_frame
    assert report.total_wal_bytes == report.frame_count * report.frame_bytes


def test_store_rejects_dataset_without_wal(tmp_path, reuse_dataset):
    db_path, _wal_path = reuse_dataset
    store = DatasetStore(tmp_path / "data")
    dataset = store.save_upload(db_path.read_bytes(), None)
    with pytest.raises(StorageError, match="no WAL"):
        store.commit_write_report(dataset, 1)


def test_report_does_not_touch_originals(tmp_path, reuse_dataset):
    db_path, wal_path = reuse_dataset
    store = DatasetStore(tmp_path / "data")
    dataset = store.save_upload(db_path.read_bytes(), wal_path.read_bytes())
    before = {
        path.name: path.read_bytes()
        for path in sorted(dataset.backup_path.parent.iterdir())
    }
    wal = store.parse_wal(dataset)
    for commit in wal.commit_frames:
        store.commit_write_report(dataset, commit)
    after = {
        path.name: path.read_bytes()
        for path in sorted(dataset.backup_path.parent.iterdir())
    }
    assert before == after  # same files, byte-identical: no temp copy left
