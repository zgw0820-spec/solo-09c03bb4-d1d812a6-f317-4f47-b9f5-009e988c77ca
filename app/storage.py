"""Dataset storage: original backup + WAL bytes are never modified.

Uploads land under ``data_dir/<dataset_id>/`` with fixed names; analysis only
opens the backup through an immutable read-only SQLite URI and reads WAL bytes
for parsing, so no checkpoint or recovery ever mutates the submitted files.
"""

from __future__ import annotations

import os
import re
import secrets
import struct
import threading
from dataclasses import dataclass
from pathlib import Path

from .btree import HistoryAnalyzer, HistoryResult, TableInfo, introspect_table
from .report import CommitWriteReport, build_commit_write_report
from .wal import WalParseResult, parse_wal

BACKUP_NAME = "main.db"
WAL_NAME = "incoming.wal"
_SAFE_ID = re.compile(r"[^A-Za-z0-9_.-]")


class StorageError(Exception):
    pass


@dataclass
class Dataset:
    dataset_id: str
    backup_path: Path
    wal_path: Path
    wal_size: int
    db_page_size: int
    db_reserved: int
    table_info_cache: dict[str, TableInfo]

    @property
    def has_wal(self) -> bool:
        return self.wal_path.exists()


class DatasetStore:
    def __init__(self, data_dir: str | os.PathLike[str]):
        self.root = Path(data_dir)
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._datasets: dict[str, Dataset] = {}
        # Analysis is cheap for the demo workload; keep the last few results.
        self._cache: dict[tuple, HistoryResult] = {}
        self._cache_order: list[tuple] = []
        self._cache_max = 64
        for child in self.root.iterdir():
            # Only directories holding both canonical files are datasets;
            # this skips fixture folders such as data/demo/.
            if (
                child.is_dir()
                and (child / BACKUP_NAME).exists()
                and (child / WAL_NAME).exists()
            ):
                self._datasets[child.name] = self._load_dataset(
                    child.name, child, child / WAL_NAME
                )

    def _load_dataset(self, dataset_id: str, directory: Path, wal: Path) -> Dataset:
        page_size, reserved = read_db_header(directory / BACKUP_NAME)
        return Dataset(
            dataset_id=dataset_id,
            backup_path=directory / BACKUP_NAME,
            wal_path=wal,
            wal_size=wal.stat().st_size if wal.exists() else 0,
            db_page_size=page_size,
            db_reserved=reserved,
            table_info_cache={},
        )

    @staticmethod
    def new_id() -> str:
        return secrets.token_hex(8)

    def save_upload(self, backup_bytes: bytes, wal_bytes: bytes | None) -> Dataset:
        if not backup_bytes or len(backup_bytes) < 100:
            raise StorageError("backup file is missing or smaller than the SQLite header")
        if backup_bytes[:16] != b"SQLite format 3\x00":
            raise StorageError("backup file is not a SQLite database (bad magic header)")
        dataset_id = self.new_id()
        directory = self.root / dataset_id
        directory.mkdir(parents=False, exist_ok=False)
        backup_path = directory / BACKUP_NAME
        backup_path.write_bytes(backup_bytes)
        wal_path = directory / WAL_NAME
        if wal_bytes:
            wal_path.write_bytes(wal_bytes)
        dataset = self._load_dataset(dataset_id, directory, wal_path)
        with self._lock:
            self._datasets[dataset_id] = dataset
        return dataset

    def get(self, dataset_id: str) -> Dataset:
        if _SAFE_ID.search(dataset_id):
            raise StorageError("invalid dataset id")
        dataset = self._datasets.get(dataset_id)
        if dataset is None:
            raise StorageError(f"dataset {dataset_id!r} not found")
        return dataset

    def list_datasets(self) -> list[Dataset]:
        return sorted(self._datasets.values(), key=lambda item: item.dataset_id)

    def parse_wal(self, dataset: Dataset) -> WalParseResult:
        if not dataset.has_wal:
            raise StorageError("dataset has no WAL file")
        blob = dataset.wal_path.read_bytes()
        return parse_wal(blob, db_page_size=dataset.db_page_size)

    def analyze(
        self,
        dataset: Dataset,
        meter_no: str,
        table: str,
        meter_column: str,
        multiplier_column: str,
    ) -> HistoryResult:
        key = (
            dataset.dataset_id,
            meter_no,
            table,
            meter_column,
            multiplier_column,
            dataset.wal_path.stat().st_mtime_ns if dataset.has_wal else 0,
        )
        with self._lock:
            cached = self._cache.get(key)
        if cached is not None:
            return cached

        if table not in dataset.table_info_cache:
            dataset.table_info_cache[table] = introspect_table(dataset.backup_path, table)
        table_info = dataset.table_info_cache[table]
        wal = self.parse_wal(dataset)
        analyzer = HistoryAnalyzer(
            dataset.backup_path,
            wal,
            table_info,
            meter_no=meter_no,
            meter_column=meter_column,
            value_column_name=multiplier_column,
        )
        result = analyzer.analyze()
        with self._lock:
            self._cache[key] = result
            self._cache_order.append(key)
            while len(self._cache_order) > self._cache_max:
                self._cache.pop(self._cache_order.pop(0), None)
        return result

    def commit_write_report(
        self, dataset: Dataset, commit_frame: int
    ) -> tuple[CommitWriteReport, WalParseResult]:
        """WAL write report for one verified commit frame's transaction.

        Only complete transactions inside the contiguous valid prefix are
        eligible; commits before a damaged tail stay queryable.  The
        analysis reads the backup through the WAL overlay and never makes a
        temporary copy of the database.
        """
        wal = self.parse_wal(dataset)
        if commit_frame not in wal.commit_frames:
            raise StorageError(_commit_frame_problem(wal, commit_frame))
        report = build_commit_write_report(
            dataset.backup_path,
            dataset.db_page_size,
            dataset.db_reserved,
            wal,
            commit_frame,
        )
        return report, wal


def _commit_frame_problem(wal: WalParseResult, commit_frame: int) -> str:
    if not wal.frames:
        detail = "the WAL has no valid frames, so no commit can be reported"
    elif commit_frame < 1 or commit_frame > wal.frames[-1].index:
        detail = (
            f"frame {commit_frame} is outside the contiguous valid prefix "
            f"(frames 1..{wal.frames[-1].index})"
        )
        if wal.error_kind:
            detail += f"; the WAL is {wal.error_kind} at frame {wal.error_frame_index}"
    else:
        detail = f"frame {commit_frame} is not a commit frame"
    if wal.last_verified_commit_frame is not None:
        detail += f"; last verified commit frame is {wal.last_verified_commit_frame}"
    elif wal.frames:
        detail += "; the valid prefix contains no commit frame"
    return detail


def read_db_header(path: Path) -> tuple[int, int]:
    with path.open("rb") as handle:
        header = handle.read(100)
    if len(header) < 100 or header[:16] != b"SQLite format 3\x00":
        raise StorageError(f"{path.name} is not a SQLite database")
    page_size = struct.unpack(">H", header[16:18])[0] or 65536
    reserved = header[20]
    return page_size, reserved
