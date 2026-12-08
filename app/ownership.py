"""Map database page numbers to the table or index that owns them.

The scanner reads the live schema (sqlite_master, itself a table b-tree
rooted at page 1) through a :class:`~app.btree.PageStore`, so it works for
any overlay state: the untouched backup alone, or the backup plus any
validated WAL prefix.  That makes it possible to compare page ownership
immediately before and immediately after one committed transaction.

* Every page reachable from a table or index root — interior/leaf b-tree
  pages and overflow-chain pages — is attributed to that object.
* Pages on the freelist (trunk + leaves, found via the page-1 header) and
  pages beyond the database size are reported as having no owner, with the
  reason kept in ``PageOwner.detail``.

Only committed states are scanned (the backup, or the overlay at a commit
boundary), so the structures walked here are internally consistent.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field

from .btree import (
    BTREE_INTERIOR_INDEX,
    BTREE_INTERIOR_TABLE,
    BTREE_LEAF_INDEX,
    BTREE_LEAF_TABLE,
    BTreeError,
    PageStore,
    _iter_leaf_rows,
    _leaf_cell,
    page_header_base,
    read_varint,
)

SCHEMA_ROOT_PAGE = 1
SCHEMA_OWNER_NAME = "sqlite_master"

# sqlite_master record columns: type, name, tbl_name, rootpage, sql.
_SCHEMA_TYPE = 0
_SCHEMA_NAME = 1
_SCHEMA_ROOTPAGE = 3


@dataclass(frozen=True)
class PageOwner:
    """Who owns one database page at a given commit boundary."""

    kind: str  # "table" | "index" | "none"
    name: str | None = None  # table/index name; None when kind == "none"
    # Reason for kind == "none":
    #   "free"        - on the freelist
    #   "unallocated" - beyond the database size at that point
    #   "untracked"   - inside the file but reachable from no b-tree root
    #                   (e.g. auto-vacuum pointer-map pages)
    detail: str | None = None


@dataclass
class OwnershipScan:
    """Ownership of every page of the database at one commit boundary."""

    db_pages: int
    owners: dict[int, PageOwner] = field(default_factory=dict)
    freelist: set[int] = field(default_factory=set)

    def owner_of(self, page_no: int) -> PageOwner:
        owner = self.owners.get(page_no)
        if owner is not None:
            return owner
        if page_no in self.freelist:
            return PageOwner(kind="none", detail="free")
        if page_no < 1 or page_no > self.db_pages:
            return PageOwner(kind="none", detail="unallocated")
        return PageOwner(kind="none", detail="untracked")


def _db_size_pages(store: PageStore, page1: bytes) -> int:
    """Database size in pages from the (possibly overlaid) page-1 header."""
    in_header = struct.unpack(">I", page1[28:32])[0]
    if in_header:
        return in_header
    # Fallback for a header that does not track the size: use the file.
    return store.file_page_count()


def _collect_freelist(store: PageStore, page1: bytes, db_pages: int) -> set[int]:
    """Walk the freelist trunk chain declared in the page-1 header."""
    first_trunk = struct.unpack(">I", page1[32:36])[0]
    free: set[int] = set()
    trunk = first_trunk
    while trunk:
        if trunk in free:
            raise BTreeError(f"cycle in freelist at trunk page {trunk}")
        if trunk > db_pages:
            raise BTreeError(
                f"freelist trunk page {trunk} beyond database size {db_pages}"
            )
        page = store.read_page(trunk)
        free.add(trunk)
        next_trunk = struct.unpack(">I", page[0:4])[0]
        leaf_count = struct.unpack(">I", page[4:8])[0]
        capacity = store.usable_page_size // 4 - 2
        if leaf_count > capacity:
            raise BTreeError(
                f"freelist trunk page {trunk} declares {leaf_count} leaves, "
                f"capacity is {capacity}"
            )
        for i in range(leaf_count):
            leaf = struct.unpack(">I", page[8 + 4 * i : 12 + 4 * i])[0]
            if leaf in free:
                raise BTreeError(f"freelist page {leaf} listed twice")
            free.add(leaf)
        trunk = next_trunk
    return free


def _index_cell_local_length(usable: int, payload_len: int) -> int:
    """Local payload bytes of an index b-tree cell (SQLite file format).

    X = ((U-12)*64/255)-23 is the spill threshold; below it everything is
    local.  Otherwise K = M + ((P-M) mod (U-4)) with M = ((U-12)*32/255)-23;
    the local length is K when K <= X, else M.
    """
    max_local = ((usable - 12) * 64 // 255) - 23
    if payload_len <= max_local:
        return payload_len
    min_local = ((usable - 12) * 32 // 255) - 23
    k = min_local + (payload_len - min_local) % (usable - 4)
    return k if k <= max_local else min_local


def _claim(owners: dict[int, PageOwner], page_no: int, owner: PageOwner) -> bool:
    """Record ``owner`` for ``page_no``; False (with error) on conflicts."""
    existing = owners.get(page_no)
    if existing is None:
        owners[page_no] = owner
        return True
    if existing != owner:
        raise BTreeError(
            f"page {page_no} reachable from both {existing.kind}:"
            f"{existing.name} and {owner.kind}:{owner.name}"
        )
    return False


def _mark_overflow_chain(
    store: PageStore, first_page: int, owner: PageOwner, owners: dict[int, PageOwner]
) -> None:
    page_no = first_page
    while page_no:
        if not _claim(owners, page_no, owner):
            raise BTreeError(f"cycle in overflow chain at page {page_no}")
        page = store.read_page(page_no)
        page_no = struct.unpack(">I", page[0:4])[0]


def _mark_index_cell_overflow(
    store: PageStore,
    page: bytes,
    payload_start: int,
    payload_len: int,
    owner: PageOwner,
    owners: dict[int, PageOwner],
) -> None:
    local = _index_cell_local_length(store.usable_page_size, payload_len)
    if local == payload_len:
        return
    overflow = struct.unpack(
        ">I", page[payload_start + local : payload_start + local + 4]
    )[0]
    if overflow == 0:
        raise BTreeError("index cell spills but declares a zero overflow page")
    _mark_overflow_chain(store, overflow, owner, owners)


def _walk_tree(
    store: PageStore, root_page: int, owner: PageOwner, owners: dict[int, PageOwner]
) -> None:
    """Attribute every page reachable from ``root_page`` to ``owner``.

    The walk dispatches on the actual page-type byte, so WITHOUT ROWID
    tables (index-format roots) and ordinary rowid tables are both handled.
    """
    stack = [root_page]
    while stack:
        page_no = stack.pop()
        if not _claim(owners, page_no, owner):
            continue  # already walked as part of this same tree
        page = store.read_page(page_no)
        base = page_header_base(page_no)
        page_type = page[base]
        cell_count = struct.unpack(">H", page[base + 3 : base + 5])[0]
        if page_type in (BTREE_INTERIOR_TABLE, BTREE_INTERIOR_INDEX):
            pointer_array = base + 12
            right_most = struct.unpack(">I", page[base + 8 : base + 12])[0]
            stack.append(right_most)
        elif page_type in (BTREE_LEAF_TABLE, BTREE_LEAF_INDEX):
            pointer_array = base + 8
        else:
            raise BTreeError(
                f"page {page_no} has type 0x{page_type:02X}, "
                "expected a b-tree page"
            )
        for i in range(cell_count):
            ptr = struct.unpack(
                ">H", page[pointer_array + 2 * i : pointer_array + 2 * i + 2]
            )[0]
            if page_type == BTREE_INTERIOR_TABLE:
                # Cell: 4-byte child page number + rowid varint. No payload.
                stack.append(struct.unpack(">I", page[ptr : ptr + 4])[0])
            elif page_type == BTREE_INTERIOR_INDEX:
                # Cell: 4-byte child page number + key payload (may spill).
                stack.append(struct.unpack(">I", page[ptr : ptr + 4])[0])
                payload_len, payload_start = read_varint(page, ptr + 4)
                _mark_index_cell_overflow(
                    store, page, payload_start, payload_len, owner, owners
                )
            elif page_type == BTREE_LEAF_TABLE:
                _cell_page, _pos, _local, overflow = _leaf_cell(store, page, ptr)
                if overflow:
                    _mark_overflow_chain(store, overflow, owner, owners)
            else:  # BTREE_LEAF_INDEX
                payload_len, payload_start = read_varint(page, ptr)
                _mark_index_cell_overflow(
                    store, page, payload_start, payload_len, owner, owners
                )


def scan_ownership(store: PageStore) -> OwnershipScan:
    """Attribute every database page in the store's current state."""
    page1 = store.read_page(SCHEMA_ROOT_PAGE)
    db_pages = _db_size_pages(store, page1)
    scan = OwnershipScan(
        db_pages=db_pages,
        freelist=_collect_freelist(store, page1, db_pages),
    )
    schema_owner = PageOwner(kind="table", name=SCHEMA_OWNER_NAME)
    _walk_tree(store, SCHEMA_ROOT_PAGE, schema_owner, scan.owners)
    for _rowid, values in _iter_leaf_rows(store, SCHEMA_ROOT_PAGE):
        if len(values) <= _SCHEMA_ROOTPAGE:
            continue
        obj_type = values[_SCHEMA_TYPE]
        name = values[_SCHEMA_NAME]
        root_page = values[_SCHEMA_ROOTPAGE]
        if obj_type not in ("table", "index"):
            continue  # views and triggers own no pages
        if not isinstance(root_page, int) or root_page <= 0:
            continue  # e.g. a view (rootpage 0)
        if not isinstance(name, str) or not name:
            raise BTreeError("schema row with unnamed table/index")
        _walk_tree(store, root_page, PageOwner(kind=obj_type, name=name), scan.owners)
    return scan
