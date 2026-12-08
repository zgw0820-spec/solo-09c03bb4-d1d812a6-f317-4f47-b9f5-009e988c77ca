"""FastAPI application: ingest backup + WAL and query multiplier history."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .btree import BTreeError
from .storage import Dataset, DatasetStore, StorageError

DATA_DIR = os.environ.get("APP_DATA_DIR", "/data")
DEFAULT_TABLE = "meter"
DEFAULT_METER_COLUMN = "meter_no"
DEFAULT_MULTIPLIER_COLUMN = "multiplier"


class WalStatus(BaseModel):
    intact: bool
    error_kind: str | None = None
    error_detail: str | None = None
    error_frame_index: int | None = None
    last_verified_commit_frame: int | None = None
    frames_verified: int
    total_frames_in_file: int | None = None
    valid_bytes: int | None = None
    total_bytes: int | None = None
    uncommitted_frames_after_last_commit: int = 0


class ChangeOut(BaseModel):
    commit_frame: int
    old_state: str = Field(description="present or missing (record absent before tx)")
    new_state: str = Field(description="present or missing (record absent after tx)")
    old: dict[str, Any] | None
    new: dict[str, Any] | None


class HistoryOut(BaseModel):
    dataset_id: str
    meter_no: str
    table: str
    baseline: dict[str, Any] | None
    changes: list[ChangeOut]
    commit_frames: list[int]
    wal: WalStatus


class _State:
    """Module-level holder populated during the FastAPI lifespan."""

    store: DatasetStore | None = None


state = _State()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    state.store = DatasetStore(DATA_DIR)
    yield


app = FastAPI(
    title="仪表倍率 WAL 核查服务",
    description=(
        "接收检查点后的 SQLite 主库备份与一轮未检查点 WAL，"
        "按仪表号还原每次已提交的倍率变动（提交帧号与前后值）。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.exception_handler(StorageError)
async def storage_error_handler(_request, exc: StorageError):
    status = 404 if "not found" in str(exc) else 400
    return JSONResponse(status_code=status, content={"detail": str(exc)})


@app.exception_handler(BTreeError)
async def btree_error_handler(_request, exc: BTreeError):
    return JSONResponse(status_code=400, content={"detail": str(exc)})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/api/datasets", status_code=201)
async def create_dataset(
    backup: UploadFile = File(..., description="检查点后的 SQLite 主库备份"),
    wal: UploadFile | None = File(None, description="随后一轮未做检查点的 WAL（可空）"),
):
    backup_bytes = await backup.read()
    wal_bytes = await wal.read() if wal is not None else None
    try:
        dataset = state.store.save_upload(backup_bytes, wal_bytes)
    except StorageError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return _dataset_payload(dataset)


@app.get("/api/datasets")
def list_datasets():
    return {"datasets": [_dataset_payload(item) for item in state.store.list_datasets()]}


@app.get("/api/datasets/{dataset_id}")
def get_dataset(dataset_id: str):
    return _dataset_payload(state.store.get(dataset_id))


@app.get("/api/datasets/{dataset_id}/history", response_model=HistoryOut)
def get_history(
    dataset_id: str,
    meter_no: str,
    table: str = DEFAULT_TABLE,
    meter_column: str = DEFAULT_METER_COLUMN,
    multiplier_column: str = DEFAULT_MULTIPLIER_COLUMN,
):
    dataset = state.store.get(dataset_id)
    try:
        wal_result = state.store.parse_wal(dataset)
        history = state.store.analyze(
            dataset,
            meter_no=meter_no,
            table=table,
            meter_column=meter_column,
            multiplier_column=multiplier_column,
        )
    except StorageError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    return HistoryOut(
        dataset_id=dataset.dataset_id,
        meter_no=history.meter_no,
        table=history.table,
        baseline=(
            None if not history.baseline.present
            else {"multiplier": history.baseline.multiplier}
        ),
        changes=[
            ChangeOut(
                commit_frame=entry.commit_frame,
                old_state=entry.old_state,
                new_state=entry.new_state,
                old=entry.old,
                new=entry.new,
            )
            for entry in history.changes
        ],
        commit_frames=list(history.commit_frames),
        wal=WalStatus(
            intact=history.intact,
            error_kind=history.error_kind,
            error_detail=history.error_detail,
            error_frame_index=history.error_frame_index,
            last_verified_commit_frame=history.last_verified_commit_frame,
            frames_verified=history.frames_verified,
            total_frames_in_file=(
                -(-(wal_result.total_bytes - 32) // (24 + wal_result.page_size))
                if wal_result.page_size
                else None
            ),
            valid_bytes=wal_result.valid_bytes,
            total_bytes=wal_result.total_bytes,
            uncommitted_frames_after_last_commit=(
                history.uncommitted_frames_after_last_commit
            ),
        ),
    )


def _dataset_payload(dataset: Dataset) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "dataset_id": dataset.dataset_id,
        "backup_file": "main.db",
        "backup_size": dataset.backup_path.stat().st_size,
        "db_page_size": dataset.db_page_size,
        "has_wal": dataset.has_wal,
    }
    if dataset.has_wal:
        payload["wal_file"] = "incoming.wal"
        payload["wal_size"] = dataset.wal_size
    return payload
