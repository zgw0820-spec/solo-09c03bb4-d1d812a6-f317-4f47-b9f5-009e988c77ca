#!/usr/bin/env python3
"""End-to-end API demonstration.

Uploads the generated fixtures and prints, for each case, the multiplier
history returned by the service:

1. intact WAL        - wrong change and later correction for M-1001
2. intact WAL        - delete of M-3003 and insert of M-4004 (missing sides)
3. truncated WAL     - only the contiguous valid prefix, last verified commit
4. checksum-corrupt WAL tail - same prefix rule, corruption explicitly marked
"""

from __future__ import annotations

import argparse
import json
import os
import uuid
from pathlib import Path
from urllib import request as urlrequest
from urllib.error import HTTPError


def _multipart(fields: dict[str, Path]) -> tuple[bytes, str]:
    boundary = f"----wal-demo-{uuid.uuid4().hex}"
    body = bytearray()
    for name, path in fields.items():
        body.extend(f"--{boundary}\r\n".encode())
        body.extend(
            f'Content-Disposition: form-data; name="{name}"; filename="{path.name}"\r\n'.encode()
        )
        body.extend(b"Content-Type: application/octet-stream\r\n\r\n")
        body.extend(path.read_bytes())
        body.extend(b"\r\n")
    body.extend(f"--{boundary}--\r\n".encode())
    return bytes(body), boundary


def call(base_url: str, method: str, path: str, fields: dict[str, Path] | None = None):
    url = base_url.rstrip("/") + path
    if fields is None:
        req = urlrequest.Request(url, method=method)
    else:
        body, boundary = _multipart(fields)
        req = urlrequest.Request(
            url,
            data=body,
            method=method,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        )
    try:
        with urlrequest.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode())
    except HTTPError as exc:  # pragma: no cover - demo helper
        detail = exc.read().decode()
        raise SystemExit(f"HTTP {exc.code} for {method} {path}: {detail}") from exc


def _print_history(title: str, payload: dict) -> None:
    print(f"\n=== {title} ===")
    wal = payload["wal"]
    print(f"baseline (backup view)          : {payload['baseline']}")
    print(f"all commit frames in valid WAL  : {payload['commit_frames']}")
    for change in payload["changes"]:
        print(
            "  commit_frame={frame:<3} {old_state:<7} -> {new_state:<7} "
            "old={old} new={new}".format(frame=change["commit_frame"], **change)
        )
    if wal["intact"]:
        print(
            "WAL status                      : intact, "
            f"{wal['frames_verified']} frame(s) verified, "
            f"{wal['uncommitted_frames_after_last_commit']} trailing "
            "uncommitted frame(s) ignored"
        )
    else:
        print(
            "WAL status                      : {kind} at frame {frame} "
            "({detail})".format(
                kind=wal["error_kind"],
                frame=wal["error_frame_index"],
                detail=wal["error_detail"],
            )
        )
        print(
            "coverage                        : prefix only, "
            f"last verified commit frame = {wal['last_verified_commit_frame']}, "
            f"{wal['frames_verified']}/{wal['total_frames_in_file']} frame(s) verified"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=os.environ.get("BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument(
        "--fixture-dir",
        default=os.environ.get("DEMO_OUT", "/data/demo"),
        help="directory produced by scripts/generate_demo.py",
    )
    args = parser.parse_args()
    fixtures = Path(args.fixture_dir)
    backup = fixtures / "main.db"

    # Case 1+2: intact WAL
    created = call(
        args.base_url, "POST", "/api/datasets",
        {"backup": backup, "wal": fixtures / "incoming.wal"},
    )
    dataset_id = created["dataset_id"]
    print(f"uploaded intact-WAL dataset: {dataset_id}")

    history = call(
        args.base_url, "GET",
        f"/api/datasets/{dataset_id}/history?meter_no=M-1001",
    )
    _print_history("CASE 1: M-1001 multiplier changed wrongly then restored (intact WAL)", history)

    deleted_meter = call(
        args.base_url, "GET",
        f"/api/datasets/{dataset_id}/history?meter_no=M-3003",
    )
    _print_history("CASE 2a: M-3003 deleted -> new side missing", deleted_meter)

    inserted_meter = call(
        args.base_url, "GET",
        f"/api/datasets/{dataset_id}/history?meter_no=M-4004",
    )
    _print_history("CASE 2b: M-4004 inserted -> old side missing", inserted_meter)

    # Case 3: truncated tail
    truncated = call(
        args.base_url, "POST", "/api/datasets",
        {"backup": backup, "wal": fixtures / "incoming.truncated.wal"},
    )
    truncated_history = call(
        args.base_url, "GET",
        f"/api/datasets/{truncated['dataset_id']}/history?meter_no=M-1001",
    )
    _print_history("CASE 3: WAL tail truncated mid-frame", truncated_history)

    # Case 4: checksum-corrupted tail
    corrupt = call(
        args.base_url, "POST", "/api/datasets",
        {"backup": backup, "wal": fixtures / "incoming.corrupt.wal"},
    )
    corrupt_history = call(
        args.base_url, "GET",
        f"/api/datasets/{corrupt['dataset_id']}/history?meter_no=M-1001",
    )
    _print_history("CASE 4: WAL trailing frame checksum corrupted", corrupt_history)

    print("\nAll demo requests completed.")


if __name__ == "__main__":
    main()
