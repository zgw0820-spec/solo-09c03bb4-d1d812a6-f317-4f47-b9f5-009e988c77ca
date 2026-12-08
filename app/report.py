"""Per-transaction WAL write report, grouped by page ownership.

For one verified commit frame, the report covers exactly that commit's
transaction: every frame after the previous commit frame up to and
including the commit frame itself.  Each frame contributes
``FRAME_HEADER_SIZE + page_size`` bytes (the frame header travels with the
page image), and a page written by several frames of the same transaction
is counted once per frame.

Ownership is evaluated twice through the read-only overlay — once at the
frame before the transaction starts and once at the commit frame — so a
page that changed hands inside the transaction (for example a freed index
page reused by another b-tree) shows up with its owner on both sides.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from .btree import PageStore
from .ownership import OwnershipScan, PageOwner, scan_ownership
from .wal import FRAME_HEADER_SIZE, WalParseResult


@dataclass(frozen=True)
class PageWrite:
    page_no: int
    frame_count: int
    wal_bytes: int


@dataclass(frozen=True)
class WriteGroup:
    owner_before: PageOwner
    owner_after: PageOwner
    frame_count: int
    wal_bytes: int
    pages: tuple[PageWrite, ...]


@dataclass(frozen=True)
class OwnershipChange:
    page_no: int
    owner_before: PageOwner
    owner_after: PageOwner
    frame_count: int
    wal_bytes: int


@dataclass(frozen=True)
class CommitWriteReport:
    commit_frame: int
    first_frame: int
    frame_count: int
    page_size: int
    frame_bytes: int  # FRAME_HEADER_SIZE + page_size
    total_wal_bytes: int
    groups: tuple[WriteGroup, ...]
    ownership_changes: tuple[OwnershipChange, ...]


def transaction_frames(wal: WalParseResult, commit_frame: int) -> tuple[int, list]:
    """Return (first_frame_index, frames) of the transaction ending at
    ``commit_frame``.  Callers must ensure ``commit_frame`` is a verified
    commit frame of ``wal``."""
    previous = 0
    for commit in wal.commit_frames:
        if commit >= commit_frame:
            break
        previous = commit
    first = previous + 1
    frames = [f for f in wal.frames if first <= f.index <= commit_frame]
    return first, frames


def build_commit_write_report(
    db_path: Path,
    page_size: int,
    reserved: int,
    wal: WalParseResult,
    commit_frame: int,
) -> CommitWriteReport:
    """Group one transaction's WAL bytes by before/after page ownership.

    The backup is only read through the overlay-serving PageStore; no
    temporary copy of the database is made at all.
    """
    first_frame, txn_frames = transaction_frames(wal, commit_frame)
    store = PageStore(db_path, page_size, reserved)
    try:
        for frame in wal.frames:
            if frame.index >= first_frame:
                break
            store.apply_frame(frame)
        before: OwnershipScan = scan_ownership(store)
        for frame in txn_frames:
            store.apply_frame(frame)
        after: OwnershipScan = scan_ownership(store)
    finally:
        store.close()

    frame_bytes = FRAME_HEADER_SIZE + wal.page_size
    # Aggregate frames per (owner_before, owner_after) and per page.
    group_frames: dict[tuple[PageOwner, PageOwner], int] = {}
    group_pages: dict[tuple[PageOwner, PageOwner], dict[int, int]] = {}
    page_frames: dict[int, int] = {}
    for frame in txn_frames:
        key = (before.owner_of(frame.page_no), after.owner_of(frame.page_no))
        group_frames[key] = group_frames.get(key, 0) + 1
        pages = group_pages.setdefault(key, {})
        pages[frame.page_no] = pages.get(frame.page_no, 0) + 1
        page_frames[frame.page_no] = page_frames.get(frame.page_no, 0) + 1

    groups = []
    for key, frame_count in group_frames.items():
        pages = tuple(
            PageWrite(page_no=page_no, frame_count=count, wal_bytes=count * frame_bytes)
            for page_no, count in sorted(group_pages[key].items())
        )
        groups.append(
            WriteGroup(
                owner_before=key[0],
                owner_after=key[1],
                frame_count=frame_count,
                wal_bytes=frame_count * frame_bytes,
                pages=pages,
            )
        )
    # Largest writers first; deterministic tie-break on both owners.
    groups.sort(
        key=lambda group: (
            -group.wal_bytes,
            group.owner_before.kind,
            group.owner_before.name or "",
            group.owner_after.kind,
            group.owner_after.name or "",
        )
    )

    changes = []
    for page_no, count in sorted(page_frames.items()):
        owner_before = before.owner_of(page_no)
        owner_after = after.owner_of(page_no)
        if owner_before != owner_after:
            changes.append(
                OwnershipChange(
                    page_no=page_no,
                    owner_before=owner_before,
                    owner_after=owner_after,
                    frame_count=count,
                    wal_bytes=count * frame_bytes,
                )
            )

    return CommitWriteReport(
        commit_frame=commit_frame,
        first_frame=first_frame,
        frame_count=len(txn_frames),
        page_size=wal.page_size,
        frame_bytes=frame_bytes,
        total_wal_bytes=len(txn_frames) * frame_bytes,
        groups=tuple(groups),
        ownership_changes=tuple(changes),
    )
