"""SQLite WAL (Write-Ahead Log) binary parser.

Implements just enough of the WAL file format described in
https://www.sqlite.org/walformat.html to:

* validate the WAL header (magic, checksum endianness, page size, salts);
* walk every frame validating its cumulative checksum and salt pair;
* identify commit frames (``db_size_after_commit != 0``);
* stop at the first invalid byte and distinguish *truncation* (the file ends
  in the middle of a frame) from *corruption* (a complete frame that fails a
  validation rule).

The parser never touches the main database file and never asks SQLite to
recover or checkpoint the WAL, so a damaged tail cannot silently hide data.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

WAL_HEADER_SIZE = 32
FRAME_HEADER_SIZE = 24
# The 32-bit magic constants.  The magic number itself is always stored
# big-endian; the two values identify the byte order used when *accumulating
# checksum words*.  0x377f0682 is written by little-endian builds (little-endian
# checksums) and 0x377f0683 by big-endian builds (big-endian checksums).
MAGIC_LE_CHECKSUM = 0x377F0682
MAGIC_BE_CHECKSUM = 0x377F0683
MAGIC_LE_CHECKSUM_16BIT = 0x377F0684
MAGIC_BE_CHECKSUM_16BIT = 0x377F0685
SUPPORTED_MAGICS = (
    MAGIC_LE_CHECKSUM,
    MAGIC_BE_CHECKSUM,
)


class WalError(Exception):
    """Base class for WAL format problems discovered before any frame."""


class WalHeaderError(WalError):
    """The 32-byte WAL header is missing or internally inconsistent."""


@dataclass(frozen=True)
class Frame:
    """One validated WAL frame."""

    index: int  # 1-based frame ordinal, the "commit frame number"
    page_no: int
    db_size_after_commit: int  # 0 = not a commit frame
    page_data: bytes
    offset: int  # byte offset of the frame header inside the WAL

    @property
    def is_commit(self) -> bool:
        return self.db_size_after_commit > 0


@dataclass(frozen=True)
class WalParseResult:
    """Outcome of a prefix-validating WAL walk."""

    page_size: int
    checksum_little_endian: bool
    salt1: int
    salt2: int
    frames: list[Frame]
    commit_frames: tuple[int, ...]
    last_verified_commit_frame: int | None
    # None when the whole file parsed cleanly; otherwise the first problem.
    error_kind: str | None  # "truncated" | "corrupted"
    error_detail: str | None
    error_frame_index: int | None  # the frame ordinal being validated
    error_offset: int | None
    valid_bytes: int  # length of the validated prefix (whole file if clean)
    total_bytes: int

    @property
    def intact(self) -> bool:
        return self.error_kind is None


def _checksum(data: bytes, seed: tuple[int, int], little_endian: bool) -> tuple[int, int]:
    """Cumulative WAL checksum over an 8-byte aligned buffer."""
    if len(data) % 8:
        raise ValueError("WAL checksum input must be 8-byte aligned")
    word = "<I" if little_endian else ">I"
    s0, s1 = seed
    mask = 0xFFFFFFFF
    for i in range(0, len(data), 8):
        w0 = struct.unpack(word, data[i : i + 4])[0]
        w1 = struct.unpack(word, data[i + 4 : i + 8])[0]
        s0 = (s0 + w0 + s1) & mask
        s1 = (s1 + w1 + s0) & mask
    return s0, s1


def _read_header(blob: bytes) -> tuple[int, bool, int, int, int, int, tuple[int, int]]:
    if len(blob) < WAL_HEADER_SIZE:
        raise WalHeaderError(
            f"WAL header needs {WAL_HEADER_SIZE} bytes, got {len(blob)}"
        )
    (
        magic,
        _version,
        page_size,
        _checkpoint_seq,
        salt1,
        salt2,
        checksum1,
        checksum2,
    ) = struct.unpack(">IIIIIIII", blob[:WAL_HEADER_SIZE])
    if magic in (MAGIC_LE_CHECKSUM_16BIT, MAGIC_BE_CHECKSUM_16BIT):
        raise WalHeaderError(
            "16-bit WAL checksums are legacy and not supported by this service"
        )
    if magic == MAGIC_LE_CHECKSUM:
        little_endian = True
    elif magic == MAGIC_BE_CHECKSUM:
        little_endian = False
    else:
        raise WalHeaderError(f"unknown WAL magic number 0x{magic:08X}")
    if page_size & (page_size - 1) or not 512 <= page_size <= 65536:
        raise WalHeaderError(f"invalid WAL page size {page_size}")
    actual = _checksum(blob[:24], (0, 0), little_endian)
    if actual != (checksum1, checksum2):
        raise WalHeaderError("WAL header checksum does not match")
    return page_size, little_endian, salt1, salt2, checksum1, checksum2, actual


def parse_wal(blob: bytes, db_page_size: int | None = None) -> WalParseResult:
    """Validate ``blob`` frame by frame, keeping only the valid prefix.

    ``db_page_size`` optionally cross-checks the WAL-declared page size against
    the main database header; a mismatch is reported as corruption at frame 1
    rather than silently mixing page layouts.
    """
    total = len(blob)
    try:
        page_size, little_endian, salt1, salt2, c1, c2, running = _read_header(blob)
    except WalHeaderError as exc:
        return WalParseResult(
            page_size=0,
            checksum_little_endian=False,
            salt1=0,
            salt2=0,
            frames=[],
            commit_frames=(),
            last_verified_commit_frame=None,
            error_kind="corrupted",
            error_detail=str(exc),
            error_frame_index=None,
            error_offset=0,
            valid_bytes=min(total, WAL_HEADER_SIZE),
            total_bytes=total,
        )

    frames: list[Frame] = []
    commit_frames: list[int] = []
    last_commit: int | None = None
    frame_size = FRAME_HEADER_SIZE + page_size
    offset = WAL_HEADER_SIZE
    index = 0
    error_kind: str | None = None
    error_detail: str | None = None
    error_index: int | None = None
    valid_bytes = WAL_HEADER_SIZE

    while offset < total:
        index += 1
        remaining = total - offset
        if remaining < frame_size:
            # A frame header or page body is missing: the WAL was truncated.
            error_kind = "truncated"
            error_detail = (
                f"frame {index} needs {frame_size} bytes but only {remaining} "
                "remain after the last valid frame"
            )
            error_index = index
            break

        header = blob[offset : offset + FRAME_HEADER_SIZE]
        page_no, db_size, f_salt1, f_salt2, f_cksum1, f_cksum2 = struct.unpack(
            ">IIIIII", header
        )
        body = blob[offset + FRAME_HEADER_SIZE : offset + frame_size]

        def _fail(detail: str) -> None:
            nonlocal error_kind, error_detail, error_index
            error_kind = "corrupted"
            error_detail = detail
            error_index = index

        if page_no < 1:
            _fail(f"frame {index} references invalid page number {page_no}")
            break
        if db_size not in (0,) and not 1 <= db_size <= 0x7FFFFFFF:
            _fail(f"frame {index} carries invalid commit db size {db_size}")
            break
        if (f_salt1, f_salt2) != (salt1, salt2):
            _fail(
                f"frame {index} salt ({f_salt1},{f_salt2}) does not match WAL "
                f"header salt ({salt1},{salt2})"
            )
            break
        if index == 1 and db_page_size is not None and db_page_size != page_size:
            _fail(
                f"WAL page size {page_size} differs from database page size "
                f"{db_page_size}, frame {index}"
            )
            break

        running = _checksum(header[:8], running, little_endian)
        running = _checksum(body, running, little_endian)
        if running != (f_cksum1, f_cksum2):
            _fail(f"frame {index} checksum verification failed")
            break

        frame = Frame(
            index=index,
            page_no=page_no,
            db_size_after_commit=db_size,
            page_data=body,
            offset=offset,
        )
        frames.append(frame)
        valid_bytes = offset + frame_size
        if frame.is_commit:
            commit_frames.append(index)
            last_commit = index
        offset += frame_size

    return WalParseResult(
        page_size=page_size,
        checksum_little_endian=little_endian,
        salt1=salt1,
        salt2=salt2,
        frames=frames,
        commit_frames=tuple(commit_frames),
        last_verified_commit_frame=last_commit,
        error_kind=error_kind,
        error_detail=error_detail,
        error_frame_index=error_index,
        error_offset=offset if error_kind else None,
        valid_bytes=valid_bytes,
        total_bytes=total,
    )
