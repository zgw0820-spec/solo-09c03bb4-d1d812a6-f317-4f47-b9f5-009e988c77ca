"""Fixture helpers for producing damaged WAL tails from a valid WAL."""

from __future__ import annotations

from app.wal import FRAME_HEADER_SIZE, parse_wal


def truncate_after_last_commit(wal_bytes: bytes) -> bytes:
    """Cut the file in the middle of the frame following the last commit."""
    parsed = parse_wal(wal_bytes)
    if parsed.last_verified_commit_frame is None:
        raise ValueError("WAL contains no commit frame to anchor truncation")
    frame_size = FRAME_HEADER_SIZE + parsed.page_size
    last_commit_end = 32 + parsed.last_verified_commit_frame * frame_size
    # Keep a partial next frame so the parser reports "truncated" rather than
    # treating the file as ending cleanly at a commit boundary.
    cut = min(last_commit_end + frame_size // 2, len(wal_bytes))
    return wal_bytes[:cut]


def corrupt_trailing_frame(wal_bytes: bytes, xor_byte: int = 0xFF) -> bytes:
    """Flip one page-body byte of the final frame, breaking its checksum."""
    parsed = parse_wal(wal_bytes)
    if not parsed.frames:
        raise ValueError("WAL contains no frame to corrupt")
    frame_size = FRAME_HEADER_SIZE + parsed.page_size
    tail_page_offset = 32 + (len(parsed.frames) - 1) * frame_size + 24 + 97
    blob = bytearray(wal_bytes)
    blob[tail_page_offset] ^= xor_byte
    return bytes(blob)
