"""Tests for the raw WAL parser: checksums, salts, truncation, corruption."""

from __future__ import annotations

import struct

from app.wal import (
    FRAME_HEADER_SIZE,
    WAL_HEADER_SIZE,
    parse_wal,
)
from scripts.wal_fixtures import corrupt_trailing_frame, truncate_after_last_commit


def test_intact_wal_all_frames_and_commits(built_dataset):
    _db_path, wal_path = built_dataset
    result = parse_wal(wal_path.read_bytes())
    assert result.intact is True
    assert result.error_kind is None
    assert result.page_size in (512, 1024, 2048, 4096, 8192, 16384, 32768, 65536)
    assert len(result.frames) >= 7
    for frame in result.frames:
        if frame.index in result.commit_frames:
            assert frame.is_commit
        else:
            assert frame.db_size_after_commit == 0
    # Six committed transactions; the final frame belongs to an uncommitted txn.
    assert len(result.commit_frames) == 6
    assert result.last_verified_commit_frame == result.commit_frames[-1]
    assert result.frames[-1].is_commit is False


def test_frame_numbers_are_one_based_ordinals(built_dataset):
    _db_path, wal_path = built_dataset
    result = parse_wal(wal_path.read_bytes())
    assert [frame.index for frame in result.frames] == list(
        range(1, len(result.frames) + 1)
    )


def test_truncated_mid_frame_keeps_prefix(built_dataset):
    _db_path, wal_path = built_dataset
    blob = wal_path.read_bytes()
    result = parse_wal(blob)
    frame_size = FRAME_HEADER_SIZE + result.page_size
    last_commit = result.last_verified_commit_frame
    truncated_blob = truncate_after_last_commit(blob)
    truncated = parse_wal(truncated_blob)
    assert truncated.error_kind == "truncated"
    assert truncated.error_frame_index == last_commit + 1
    assert truncated.last_verified_commit_frame == last_commit
    assert [f.index for f in truncated.frames] == list(range(1, last_commit + 1))
    assert truncated.valid_bytes == WAL_HEADER_SIZE + last_commit * frame_size


def test_corrupt_frame_checksum_stops_at_bad_frame(built_dataset):
    _db_path, wal_path = built_dataset
    blob = wal_path.read_bytes()
    result = parse_wal(blob)
    last_commit = result.last_verified_commit_frame
    damaged_blob = corrupt_trailing_frame(blob)
    damaged = parse_wal(damaged_blob)
    assert damaged.intact is False
    assert damaged.error_kind == "corrupted"
    assert "checksum" in damaged.error_detail
    assert damaged.error_frame_index == len(result.frames)
    assert damaged.last_verified_commit_frame == last_commit
    assert len(damaged.frames) == len(result.frames) - 1


def test_salt_mismatch_is_corruption(built_dataset):
    _db_path, wal_path = built_dataset
    blob = bytearray(wal_path.read_bytes())
    # Frame 1 salt-1 lives at WAL header end + offset 8.
    blob[WAL_HEADER_SIZE + 8] ^= 0xFF
    damaged = parse_wal(bytes(blob))
    assert damaged.error_kind == "corrupted"
    assert "salt" in damaged.error_detail
    assert damaged.frames == []
    assert damaged.last_verified_commit_frame is None


def test_bad_header_magic_reported_as_corruption(built_dataset):
    _db_path, wal_path = built_dataset
    blob = bytearray(wal_path.read_bytes())
    blob[0] = 0x00
    damaged = parse_wal(bytes(blob))
    assert damaged.error_kind == "corrupted"
    assert damaged.frames == []


def test_short_header_is_corruption():
    damaged = parse_wal(b"\x00" * 10)
    assert damaged.error_kind == "corrupted"
    assert "header" in damaged.error_detail


def test_page_size_mismatch_with_database(built_dataset):
    _db_path, wal_path = built_dataset
    parsed = parse_wal(wal_path.read_bytes(), db_page_size=999999)
    assert parsed.error_kind == "corrupted"
    assert "page size" in parsed.error_detail


def test_big_endian_checksum_magic_path():
    # Magic 0x377f0683 pairs with big-endian checksum accumulation.
    import app.wal as wal_mod

    page_size = 4096
    header = bytearray(32)
    struct.pack_into(
        ">IIIIIIII", header, 0,
        wal_mod.MAGIC_BE_CHECKSUM, 3007000, page_size, 0, 1, 2, 0, 0,
    )
    c1, c2 = wal_mod._checksum(bytes(header[:24]), (0, 0), little_endian=False)
    struct.pack_into(">I", header, 24, c1)
    struct.pack_into(">I", header, 28, c2)
    result = parse_wal(bytes(header))
    assert result.intact is True
    assert result.checksum_little_endian is False
    assert result.frames == []


def test_little_endian_checksum_magic_path():
    # Magic 0x377f0682 (the common little-endian-machine case) pairs with
    # little-endian checksum accumulation.
    import app.wal as wal_mod

    page_size = 4096
    header = bytearray(32)
    struct.pack_into(
        ">IIIIIIII", header, 0,
        wal_mod.MAGIC_LE_CHECKSUM, 3007000, page_size, 0, 1, 2, 0, 0,
    )
    c1, c2 = wal_mod._checksum(bytes(header[:24]), (0, 0), little_endian=True)
    struct.pack_into(">I", header, 24, c1)
    struct.pack_into(">I", header, 28, c2)
    result = parse_wal(bytes(header))
    assert result.intact is True
    assert result.checksum_little_endian is True
    assert result.frames == []
