#!/usr/bin/env python3
"""End-to-end API demonstration.

Uploads the generated fixtures and prints, for each case, the multiplier
history returned by the service:

1. intact WAL        - wrong change and later correction for M-1001
2. intact WAL        - delete of M-3003 and insert of M-4004 (missing sides)
3. truncated WAL     - only the contiguous valid prefix, last verified commit
4. checksum-corrupt WAL tail - same prefix rule, corruption explicitly marked
5. commit write report - the device-ledger bulk commit: WAL bytes grouped by
   page ownership before/after the commit, including index pages reused by
   another b-tree mid-transaction
6. corrupt WAL       - the last verified commit stays reportable, a frame
   beyond the damaged tail is rejected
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


def call_expect_error(base_url: str, method: str, path: str) -> tuple[int, dict]:
    """Like ``call`` but returns (status, payload) for HTTP error responses."""
    url = base_url.rstrip("/") + path
    req = urlrequest.Request(url, method=method)
    try:
        with urlrequest.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode())
    except HTTPError as exc:  # pragma: no cover - demo helper
        return exc.code, json.loads(exc.read().decode())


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


def _owner_label(owner: dict) -> str:
    if owner["kind"] == "none":
        return f"none({owner['detail']})"
    return f"{owner['kind']}:{owner['name']}"


def _print_write_report(title: str, payload: dict) -> None:
    print(f"\n=== {title} ===")
    txn = payload["transaction"]
    print(
        f"commit frame {payload['commit_frame']}: transaction covers frames "
        f"{txn['first_frame']}..{txn['last_frame']} ({txn['frame_count']} frames, "
        f"{payload['frame_bytes']} bytes/frame incl. {payload['frame_header_bytes']}-byte "
        f"frame header)"
    )
    print(f"total WAL bytes written by this transaction: {payload['total_wal_bytes']}")
    print("groups by page ownership (before -> after):")
    for group in payload["groups"]:
        pages = ", ".join(
            f"p{p['page_no']}" + (f"x{p['frame_count']}" if p["frame_count"] > 1 else "")
            for p in group["pages"]
        )
        print(
            f"  {_owner_label(group['owner_before'])} -> "
            f"{_owner_label(group['owner_after'])}: "
            f"{group['frame_count']} frame(s), {group['wal_bytes']} bytes [{pages}]"
        )
    if payload["ownership_changes"]:
        print("ownership changes:")
        for change in payload["ownership_changes"]:
            print(
                f"  page {change['page_no']}: {_owner_label(change['owner_before'])}"
                f" -> {_owner_label(change['owner_after'])}"
            )
    wal = payload["wal"]
    if wal["intact"]:
        print("WAL status                      : intact")
    else:
        print(
            "WAL status                      : {kind} at frame {frame}; "
            "last verified commit frame {last}".format(
                kind=wal["error_kind"],
                frame=wal["error_frame_index"],
                last=wal["last_verified_commit_frame"],
            )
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

    # Case 5: commit write report - the device-ledger bulk commit that
    # inflated the WAL, with index pages reused by another b-tree.
    expected = json.loads((fixtures / "expected.json").read_text(encoding="utf-8"))
    reuse_commit = expected["write_report_demo"]["index_page_reuse_commit_frame"]
    report = call(
        args.base_url, "GET",
        f"/api/datasets/{dataset_id}/commits/{reuse_commit}/write-report",
    )
    _print_write_report(
        f"CASE 5: write report of the device-ledger bulk commit "
        f"(frame {reuse_commit}, index page reuse)",
        report,
    )

    # Case 6: corrupt WAL - the last verified commit is still reportable,
    # while a frame beyond the damaged tail is rejected.
    last_verified = corrupt_history["wal"]["last_verified_commit_frame"]
    corrupt_report = call(
        args.base_url, "GET",
        f"/api/datasets/{corrupt['dataset_id']}/commits/{last_verified}/write-report",
    )
    _print_write_report(
        f"CASE 6a: corrupt WAL, last verified commit frame {last_verified} "
        "still reportable",
        corrupt_report,
    )
    beyond = corrupt_history["wal"]["frames_verified"] + 1
    status, error = call_expect_error(
        args.base_url, "GET",
        f"/api/datasets/{corrupt['dataset_id']}/commits/{beyond}/write-report",
    )
    print(f"\n=== CASE 6b: frame {beyond} beyond the corrupt tail is rejected ===")
    print(f"HTTP {status}: {error['detail']}")

    print("\nAll demo requests completed.")


if __name__ == "__main__":
    main()
