"""HTTP-level tests using FastAPI's in-process test client."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.conftest import make_wal_database


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("APP_DATA_DIR", str(tmp_path / "data"))
    from fastapi.testclient import TestClient

    from app.main import app

    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture()
def fixtures(tmp_path: Path):
    work = tmp_path / "fix"
    work.mkdir()
    db_path, wal_path = make_wal_database(work)
    from scripts.wal_fixtures import corrupt_trailing_frame, truncate_after_last_commit

    blob = wal_path.read_bytes()
    truncated = work / "truncated.wal"
    truncated.write_bytes(truncate_after_last_commit(blob))
    corrupt_path = work / "corrupt.wal"
    corrupt_path.write_bytes(corrupt_trailing_frame(blob))
    return db_path, wal_path, truncated, corrupt_path


def _upload(client, db_path: Path, wal_path: Path):
    with db_path.open("rb") as db_fh, wal_path.open("rb") as wal_fh:
        return client.post(
            "/api/datasets",
            files={
                "backup": ("main.db", db_fh, "application/octet-stream"),
                "wal": ("incoming.wal", wal_fh, "application/octet-stream"),
            },
        )


def test_health(client):
    assert client.get("/health").json() == {"status": "ok"}


def test_upload_and_history_end_to_end(client, fixtures):
    db_path, wal_path, _truncated, _corrupt = fixtures
    resp = _upload(client, db_path, wal_path)
    assert resp.status_code == 201, resp.text
    dataset = resp.json()
    assert dataset["has_wal"] is True

    history = client.get(
        f"/api/datasets/{dataset['dataset_id']}/history",
        params={"meter_no": "M-1001"},
    ).json()
    assert history["baseline"] == {"multiplier": 1.0}
    pairs = [(c["old"]["multiplier"], c["new"]["multiplier"]) for c in history["changes"]]
    assert pairs == [(1.0, 100.0), (100.0, 1.0)]
    assert history["wal"]["intact"] is True
    assert history["wal"]["uncommitted_frames_after_last_commit"] == 1


def test_missing_side_markers_via_api(client, fixtures):
    db_path, wal_path, _truncated, _corrupt = fixtures
    dataset_id = _upload(client, db_path, wal_path).json()["dataset_id"]

    deleted = client.get(
        f"/api/datasets/{dataset_id}/history", params={"meter_no": "M-3003"}
    ).json()
    entry = deleted["changes"][-1]
    assert entry["new_state"] == "missing" and entry["new"] is None
    assert entry["old_state"] == "present"

    inserted = client.get(
        f"/api/datasets/{dataset_id}/history", params={"meter_no": "M-4004"}
    ).json()
    entry = inserted["changes"][0]
    assert entry["old_state"] == "missing" and entry["old"] is None
    assert entry["new_state"] == "present"


def test_truncated_wal_response_marks_last_verified_commit(client, fixtures):
    db_path, _wal_path, truncated, _corrupt = fixtures
    dataset_id = _upload(client, db_path, truncated).json()["dataset_id"]
    payload = client.get(
        f"/api/datasets/{dataset_id}/history", params={"meter_no": "M-1001"}
    ).json()
    wal = payload["wal"]
    assert wal["intact"] is False
    assert wal["error_kind"] == "truncated"
    assert wal["last_verified_commit_frame"] is not None
    assert wal["frames_verified"] < wal["total_frames_in_file"]
    pairs = [(c["old"]["multiplier"], c["new"]["multiplier"]) for c in payload["changes"]]
    assert pairs == [(1.0, 100.0), (100.0, 1.0)]
    assert all(
        c["commit_frame"] <= wal["last_verified_commit_frame"] for c in payload["changes"]
    )


def test_corrupt_wal_response_marks_corruption(client, fixtures):
    db_path, _wal_path, _truncated, corrupt = fixtures
    dataset_id = _upload(client, db_path, corrupt).json()["dataset_id"]
    payload = client.get(
        f"/api/datasets/{dataset_id}/history", params={"meter_no": "M-1001"}
    ).json()
    wal = payload["wal"]
    assert wal["error_kind"] == "corrupted"
    assert "checksum" in wal["error_detail"]
    assert wal["last_verified_commit_frame"] is not None
    pairs = [(c["old"]["multiplier"], c["new"]["multiplier"]) for c in payload["changes"]]
    assert pairs == [(1.0, 100.0), (100.0, 1.0)]


def test_unknown_dataset_returns_404(client):
    resp = client.get("/api/datasets/deadbeef/history", params={"meter_no": "X"})
    assert resp.status_code == 404


def test_startup_scan_ignores_non_dataset_directories(tmp_path, monkeypatch):
    # A folder with only main.db (e.g. the demo fixture dir) must not be
    # registered as a dataset just because the backup file exists.
    root = tmp_path / "data2"
    fixture = root / "demo"
    fixture.mkdir(parents=True)
    (fixture / "main.db").write_bytes(b"SQLite format 3\x00" + b"\x00" * 200)
    monkeypatch.setenv("APP_DATA_DIR", str(root))
    from app.storage import DatasetStore

    local_store = DatasetStore(root)
    assert local_store.list_datasets() == []


def test_rejects_non_sqlite_backup(client, tmp_path):
    fake_db = tmp_path / "x.db"
    fake_db.write_bytes(b"not a database" * 10)
    wal = tmp_path / "x.wal"
    wal.write_bytes(b"")
    with fake_db.open("rb") as a, wal.open("rb") as b:
        resp = client.post(
            "/api/datasets",
            files={"backup": ("x.db", a, "application/octet-stream"),
                   "wal": ("x.wal", b, "application/octet-stream")},
        )
    assert resp.status_code == 400


def test_originals_remain_byte_identical(client, fixtures):
    db_path, wal_path, _truncated, _corrupt = fixtures
    db_before = db_path.read_bytes()
    wal_before = wal_path.read_bytes()
    dataset_id = _upload(client, db_path, wal_path).json()["dataset_id"]
    client.get(
        f"/api/datasets/{dataset_id}/history", params={"meter_no": "M-1001"}
    )
    from app.main import state

    dataset = state.store.get(dataset_id)
    assert dataset.backup_path.read_bytes() == db_before
    assert dataset.wal_path.read_bytes() == wal_before
    assert not dataset.backup_path.with_name("backup.db-wal").exists()
