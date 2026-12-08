"""Read rows out of SQLite b-tree pages without replaying the WAL.

The service receives a *checkpointed* main database file plus a WAL that was
never checkpointed.  SQLite itself cannot be pointed at this pair for
arbitrary historical queries, so this module decodes table b-tree pages by
hand:

* :class:`PageStore` serves a page either from the in-memory WAL overlay (the
  newest validated frame for that page number) or by random-access reading the
  untouched backup file;
* :func:`find_row` walks the table's interior/leaf b-tree and decodes the
  record for one key;
* :class:`HistoryAnalyzer` walks validated frames in order, re-reads the row
  at every commit boundary and emits one entry per transaction that actually
  changed the row's existence or multiplier value.
"""

from __future__ import annotations

import re
import sqlite3
import struct
from dataclasses import dataclass, field
from pathlib import Path

from .wal import Frame, WalParseResult

BTREE_INTERIOR_TABLE = 0x05
BTREE_LEAF_TABLE = 0x0D
BTREE_INTERIOR_INDEX = 0x02
BTREE_LEAF_INDEX = 0x0A


class BTreeError(Exception):
    """A page belonging to the queried table cannot be decoded."""


def page_header_base(page_no: int) -> int:
    """Offset of the b-tree page header inside the page image.

    Page 1 also carries the 100-byte database header, so its b-tree header
    starts at byte 100; every other page starts at byte 0.  Cell *offsets*
    stored in the pointer array are always absolute from the page start.
    """
    return 100 if page_no == 1 else 0


# --------------------------------------------------------------------------- #
# Low level record decoding
# --------------------------------------------------------------------------- #
def read_varint(buf: bytes, offset: int) -> tuple[int, int]:
    value = 0
    for i in range(9):
        byte = buf[offset + i]
        if i == 8:
            value = (value << 8) | byte
            return value, offset + 9
        value = (value << 7) | (byte & 0x7F)
        if not byte & 0x80:
            return value, offset + i + 1
    raise BTreeError("unterminated varint")  # pragma: no cover


def _serial_type(serial: int) -> tuple[str, int]:
    fixed = {
        0: ("null", 0),
        1: ("i8", 1),
        2: ("i16", 2),
        3: ("i24", 3),
        4: ("i32", 4),
        5: ("i48", 6),
        6: ("i64", 8),
        7: ("real", 8),
        8: ("int0", 0),
        9: ("int1", 0),
    }
    if serial in fixed:
        return fixed[serial]
    if serial < 12:
        raise BTreeError(f"reserved serial type {serial}")
    length = (serial - 12) // 2
    return ("blob" if serial % 2 == 0 else "text"), length


def _decode_scalar(buf: bytes, offset: int, kind: str, length: int):
    raw = buf[offset : offset + length]
    if kind == "null":
        return None
    if kind == "real":
        return struct.unpack(">d", raw)[0]
    if kind == "int0":
        return 0
    if kind == "int1":
        return 1
    if kind.startswith("i"):
        return int.from_bytes(raw, "big", signed=True)
    if kind == "text":
        return raw.decode("utf-8", errors="replace")
    return raw


class _PayloadReader:
    """Reassembles a record payload that spills onto overflow pages.

    ``local_end`` marks the end (exclusive) of the locally stored bytes on the
    leaf cell's page; once consumed, reading continues on the overflow chain.
    """

    def __init__(self, store: "PageStore", first_page: bytes, start: int,
                 local_end: int, overflow_page: int):
        self._store = store
        self._page = first_page
        self._pos = start
        self._local_end = local_end
        self._overflow = overflow_page

    def read(self, length: int) -> bytes:
        data = bytearray()
        while len(data) < length:
            if self._pos < self._local_end:
                take = min(length - len(data), self._local_end - self._pos)
                data.extend(self._page[self._pos : self._pos + take])
                self._pos += take
                continue
            if self._overflow == 0:
                raise BTreeError("record payload truncated before overflow chain end")
            page = self._store.read_page(self._overflow)
            self._overflow = struct.unpack(">I", page[0:4])[0]
            self._page = page
            self._pos = 4
            self._local_end = self._store.usable_page_size
        return bytes(data)


def _decode_record(reader: _PayloadReader, serials: list[int]) -> list:
    values = []
    for serial in serials:
        kind, length = _serial_type(serial)
        values.append(_decode_scalar(reader.read(length), 0, kind, length))
    return values


# --------------------------------------------------------------------------- #
# Page storage: untouched backup + validated WAL overlay
# --------------------------------------------------------------------------- #
class PageStore:
    def __init__(self, db_path: Path, page_size: int, reserved: int):
        self._db_path = db_path
        self.page_size = page_size
        self.reserved = reserved
        self.usable_page_size = page_size - reserved
        self._file = db_path.open("rb")
        self._overlay: dict[int, bytes] = {}

    def close(self) -> None:
        self._file.close()

    def file_page_count(self) -> int:
        """Whole pages currently in the backup file (read-only stat)."""
        return self._db_path.stat().st_size // self.page_size

    def apply_frame(self, frame: Frame) -> None:
        self._overlay[frame.page_no] = frame.page_data

    def read_page(self, page_no: int) -> bytes:
        if page_no in self._overlay:
            return self._overlay[page_no]
        # The 100-byte database header lives *inside* page 1, so every page
        # starts at (page_no - 1) * page_size.  WAL frames for page 1 carry a
        # full page including the header and need no adjustment either.
        offset = (page_no - 1) * self.page_size
        self._file.seek(offset)
        data = self._file.read(self.page_size)
        if len(data) != self.page_size:
            raise BTreeError(
                f"short read of backup page {page_no} at offset {offset}: "
                f"wanted {self.page_size}, got {len(data)}"
            )
        return data


# --------------------------------------------------------------------------- #
# Schema introspection (immutable read-only => SQLite never sees the WAL)
# --------------------------------------------------------------------------- #
@dataclass
class TableInfo:
    table_name: str
    root_page: int
    column_index: dict[str, int]
    # Columns declared INTEGER PRIMARY KEY are stored as the rowid, not in the
    # record body, so lookups must compare against the rowid instead.
    rowid_alias_columns: set[str]


def introspect_table(db_path: Path, table: str) -> TableInfo:
    uri = f"file:{db_path.resolve()}?mode=ro&immutable=1"
    con = sqlite3.connect(uri, uri=True)
    try:
        row = con.execute(
            "SELECT rootpage, sql FROM sqlite_master WHERE type='table' AND name=?",
            (table,),
        ).fetchone()
        if row is None:
            raise BTreeError(f"table {table!r} not found in backup schema")
        root_page, create_sql = row
        column_index = _parse_column_names(create_sql)
        # Only an exact "INTEGER PRIMARY KEY" column is a rowid alias; a
        # TEXT PRIMARY KEY still occupies a normal record slot even though
        # PRAGMA reports pk == 1.
        rowid_alias = {
            name
            for (_cid, name, col_type, _notnull, _dflt, pk) in con.execute(
                f'PRAGMA table_info("{table}")'
            ).fetchall()
            if pk == 1 and (col_type or "").strip().upper() == "INTEGER"
        }
        return TableInfo(
            table_name=table,
            root_page=root_page,
            column_index=column_index,
            rowid_alias_columns=rowid_alias,
        )
    finally:
        con.close()


def _parse_column_names(create_sql: str | None) -> dict[str, int]:
    if not create_sql:
        raise BTreeError("table has no CREATE statement in sqlite_master")
    match = re.search(r"\((.*)\)", create_sql, flags=re.S)
    if not match:
        raise BTreeError(f"cannot parse CREATE statement: {create_sql!r}")
    columns: dict[str, int] = {}
    depth = 0
    start = 0
    parts: list[str] = []
    for i, ch in enumerate(match.group(1)):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append(match.group(1)[start:i])
            start = i + 1
    parts.append(match.group(1)[start:])
    index = 0
    for part in parts:
        token = part.strip()
        if token.upper().startswith(
            ("PRIMARY KEY", "FOREIGN KEY", "UNIQUE", "CHECK", "CONSTRAINT")
        ):
            continue
        name_match = re.match(
            r'"([^"]+)"|`([^`]+)`|\[([^\]]+)\]|([A-Za-z_][A-Za-z0-9_]*)', token
        )
        if not name_match:
            continue
        name = next(group for group in name_match.groups() if group is not None)
        if name not in columns:
            columns[name] = index
        index += 1
    if not columns:
        raise BTreeError("no columns parsed from CREATE statement")
    return columns


# --------------------------------------------------------------------------- #
# Row lookup
# --------------------------------------------------------------------------- #
def _leaf_cell(reader_store: PageStore, page: bytes, cell_offset: int):
    payload_len, pos = read_varint(page, cell_offset)
    _rowid, pos = read_varint(page, pos)
    usable = reader_store.usable_page_size
    # Table b-tree leaf thresholds from the SQLite file format spec:
    #   X = U - 35  (whole payload fits locally when P <= X)
    #   M = ((U - 12) * 32 / 255) - 23
    #   K = M + ((P - M) mod (U - 4)); local bytes = K if K <= X else M
    x = usable - 35
    if payload_len <= x:
        return page, pos, payload_len, 0
    min_local = ((usable - 12) * 32 // 255) - 23
    k = min_local + (payload_len - min_local) % (usable - 4)
    local_length = k if k <= x else min_local
    overflow = struct.unpack(
        ">I", page[pos + local_length : pos + local_length + 4]
    )[0]
    if overflow == 0:
        raise BTreeError("overflow payload declares a zero overflow page")
    return page, pos, local_length, overflow


def _iter_leaf_rows(store: PageStore, root_page: int):
    stack = [root_page]
    seen: set[int] = set()
    while stack:
        page_no = stack.pop()
        if page_no in seen:
            raise BTreeError(f"cycle in b-tree at page {page_no}")
        seen.add(page_no)
        page = store.read_page(page_no)
        base = page_header_base(page_no)
        page_type = page[base]
        if page_type == BTREE_LEAF_TABLE:
            cell_count = struct.unpack(">H", page[base + 3 : base + 5])[0]
            # The cell pointer array starts immediately after the 8-byte
            # leaf header; page[base + 8] (header length) marks where
            # content begins.
            pointers = [
                struct.unpack(">H", page[base + 8 + 2 * i : base + 10 + 2 * i])[0]
                for i in range(cell_count)
            ]
            for cell_offset in pointers:
                cell_page, payload_start, local_length, overflow = _leaf_cell(
                    store, page, cell_offset
                )
                # Cell layout: payload-length varint, rowid varint, then the
                # record whose header length counts from its own first byte.
                _payload_len, pos = read_varint(cell_page, cell_offset)
                rowid, pos = read_varint(cell_page, pos)
                header_length, after_header_len = read_varint(cell_page, pos)
                serials: list[int] = []
                local_end = payload_start + local_length
                # The header starts at the header-length byte and spans
                # header_length bytes in total (including that varint); the
                # serial-type list starts just past the length varint.
                header_start = pos
                header_end = header_start + header_length
                scan = after_header_len
                while scan < header_end:
                    serial, scan = read_varint(cell_page, scan)
                    serials.append(serial)
                reader = _PayloadReader(
                    store, cell_page, header_end, local_end, overflow,
                )
                yield rowid, _decode_record(reader, serials)
        elif page_type == BTREE_INTERIOR_TABLE:
            cell_count = struct.unpack(">H", page[base + 3 : base + 5])[0]
            right_most = struct.unpack(">I", page[base + 8 : base + 12])[0]
            children = [right_most]
            for i in range(cell_count):
                ptr = struct.unpack(
                    ">H", page[base + 12 + 2 * i : base + 14 + 2 * i]
                )[0]
                children.append(struct.unpack(">I", page[ptr : ptr + 4])[0])
            stack.extend(reversed(children))
        else:
            raise BTreeError(
                f"page {page_no} has type 0x{page_type:02X}, "
                "expected a table b-tree page"
            )


def find_row(
    store: PageStore,
    root_page: int,
    key_column: int,
    key_value,
    rowid_alias: bool = False,
) -> list | None:
    """Return the decoded record for a key, or None.

    ``rowid_alias`` handles an INTEGER PRIMARY KEY: its value is the rowid and
    the record slot only holds a NULL placeholder.
    """
    for rowid, values in _iter_leaf_rows(store, root_page):
        if rowid_alias:
            if rowid == key_value:
                return values
        elif key_column < len(values) and values[key_column] == key_value:
            return values
    return None


# --------------------------------------------------------------------------- #
# Commit-by-commit history
# --------------------------------------------------------------------------- #
@dataclass
class RowState:
    present: bool
    multiplier: object = None


@dataclass
class ChangeEntry:
    commit_frame: int
    old: dict | None
    new: dict | None
    old_state: str  # "present" | "missing"
    new_state: str


@dataclass
class HistoryResult:
    meter_no: str
    table: str
    baseline: RowState
    changes: list[ChangeEntry] = field(default_factory=list)
    frames_verified: int = 0
    commit_frames: tuple[int, ...] = ()
    last_verified_commit_frame: int | None = None
    intact: bool = True
    error_kind: str | None = None
    error_detail: str | None = None
    error_frame_index: int | None = None
    uncommitted_frames_after_last_commit: int = 0


def _state_of(row: list | None, value_column: int) -> RowState:
    if row is None:
        return RowState(present=False)
    multiplier = row[value_column] if value_column < len(row) else None
    return RowState(present=True, multiplier=multiplier)


def _state_payload(state: RowState) -> dict | None:
    return None if not state.present else {"multiplier": state.multiplier}


class HistoryAnalyzer:
    def __init__(
        self,
        db_path: Path,
        wal: WalParseResult,
        table_info: TableInfo,
        meter_no: str,
        meter_column: str,
        value_column_name: str,
    ):
        self._db_path = db_path
        self._wal = wal
        self._table_info = table_info
        self._meter_no = meter_no
        if meter_column not in table_info.column_index:
            raise BTreeError(f"meter column {meter_column!r} not found in table")
        if value_column_name not in table_info.column_index:
            raise BTreeError(f"multiplier column {value_column_name!r} not found in table")
        self._key_column = table_info.column_index[meter_column]
        self._value_column = table_info.column_index[value_column_name]
        self._key_is_rowid = meter_column in table_info.rowid_alias_columns
        # Note: SQLite keeps a NULL placeholder slot for the rowid-alias
        # column in the record body, so other columns do NOT shift left;
        # only the key lookup is redirected to compare against the rowid.

    def _open_store(self) -> PageStore:
        with self._db_path.open("rb") as fh:
            fh.seek(16)
            raw_size = struct.unpack(">H", fh.read(2))[0]
            fh.seek(20)
            reserved = fh.read(1)[0]
        page_size = raw_size or 65536
        return PageStore(self._db_path, page_size, reserved)

    def analyze(self) -> HistoryResult:
        wal = self._wal
        store = self._open_store()
        result = HistoryResult(
            meter_no=self._meter_no,
            table=self._table_info.table_name,
            baseline=RowState(present=False),
            commit_frames=wal.commit_frames,
            last_verified_commit_frame=wal.last_verified_commit_frame,
            intact=wal.intact,
            error_kind=wal.error_kind,
            error_detail=wal.error_detail,
            error_frame_index=wal.error_frame_index,
        )
        try:
            previous = self._row_state(store)
            result.baseline = previous

            # Re-read the target row at every commit boundary.  The WAL holds
            # only one round of transactions, so commit counts are small; this
            # also guarantees correctness when a transaction moves the row to
            # a newly allocated page that was not part of the table before.
            for frame in wal.frames:
                store.apply_frame(frame)
                if not frame.is_commit:
                    continue
                current = self._row_state(store)
                if not self._same_state(previous, current):
                    result.changes.append(
                        ChangeEntry(
                            commit_frame=frame.index,
                            old=_state_payload(previous),
                            new=_state_payload(current),
                            old_state="present" if previous.present else "missing",
                            new_state="present" if current.present else "missing",
                        )
                    )
                previous = current
            if wal.frames:
                last_commit = wal.last_verified_commit_frame or 0
                result.uncommitted_frames_after_last_commit = (
                    wal.frames[-1].index - last_commit
                )
            result.frames_verified = len(wal.frames)
        finally:
            store.close()
        return result

    def _row_state(self, store: PageStore) -> RowState:
        row = None
        for candidate in self._key_candidates():
            row = find_row(
                store,
                self._table_info.root_page,
                self._key_column,
                candidate,
                rowid_alias=self._key_is_rowid,
            )
            if row is not None:
                break
        return _state_of(row, self._value_column)

    def _key_candidates(self) -> list:
        """Match a string query against TEXT and numeric storage classes."""
        candidates: list = [self._meter_no]
        text = self._meter_no.strip()
        try:
            candidates.append(int(text))
        except ValueError:
            pass
        try:
            number = float(text)
        except ValueError:
            number = None
        if number is not None and number not in candidates:
            candidates.append(number)
        return candidates

    @staticmethod
    def _same_state(a: RowState, b: RowState) -> bool:
        if a.present != b.present:
            return False
        if not a.present:
            return True
        return a.multiplier == b.multiplier
