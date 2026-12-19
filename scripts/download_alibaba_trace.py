#!/usr/bin/env python3
"""Download the Alibaba Cluster Trace 2018 archives and check their official SHA-256 sums.

The checksums and the download URL come from the official repository:
https://github.com/alibaba/clusterdata/blob/master/cluster-trace-v2018/trace_2018.md
https://github.com/alibaba/clusterdata/blob/master/cluster-trace-v2018/fetchData.sh

Examples:
    # Check archives you already have in data/raw (no download)
    python scripts/download_alibaba_trace.py --verify-only

    # Download machine_meta and machine_usage (about 1.7 GB), check them, extract the CSV
    python scripts/download_alibaba_trace.py --extract

    # Other tables (container_usage is 28 GB, batch_instance 20 GB)
    python scripts/download_alibaba_trace.py --tables container_meta container_usage --extract

Interrupted downloads resume where they stopped (HTTP Range). A file is only kept
under its final name once its SHA-256 matches the official one. Standard library only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import tarfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASE_URL = os.environ.get(
    "CLOUDOPT_TRACE_BASE_URL", "https://aliopentrace.oss-cn-beijing.aliyuncs.com/v2018Traces"
)
CHUNK_SIZE = 8 * 1024 * 1024

# Official sums from trace_2018.md, "(separate files)".
OFFICIAL_SHA256: dict[str, str] = {
    "batch_instance": "e73e5a9326669aa079ba20048ddd759383cabe1fe3e58620aa75bd034e2450c6",
    "batch_task": "7c4b32361bd1ec2083647a8f52a6854a03bc125ca5c202652316c499fbf978c6",
    "container_meta": "febd75e693d1f208a8941395e7faa7e466e50d21c256eff12a815b7e2fa2053f",
    "container_usage": "b4bd3b1b82f5407c1b0dd47fe736ff5152c4b016a9c30cb26f988e2d1c5e5031",
    "machine_meta": "b5b1b786b22cd413a3674b8f2ebfb2f02fac991c95df537f363ef2797c8f6d55",
    "machine_usage": "3e6ee87fd204bb85b9e234c5c75a5096580fdabc8f085b224033080090753a7a",
}
# Sizes announced in trace_2018.md, only used for messages.
ANNOUNCED_SIZE = {
    "batch_instance": "20 GB",
    "batch_task": "125 MB",
    "container_meta": "2.4 MB",
    "container_usage": "28 GB",
    "machine_meta": "92 KB",
    "machine_usage": "1.7 GB",
}
DEFAULT_TABLES = ["machine_meta", "machine_usage"]


class ChecksumError(RuntimeError):
    pass


def archive_name(table: str) -> str:
    return f"{table}.tar.gz"


def sha256_of(path: Path, show_progress: bool = False) -> str:
    digest = hashlib.sha256()
    total = path.stat().st_size
    done = 0
    with path.open("rb") as handle:
        while chunk := handle.read(CHUNK_SIZE):
            digest.update(chunk)
            done += len(chunk)
            if show_progress and total:
                print(f"\r  sha256 {path.name}: {done * 100 // total:3d}%", end="", flush=True)
    if show_progress:
        print()
    return digest.hexdigest()


def verify(path: Path, table: str, show_progress: bool = True) -> str:
    """Return the archive's SHA-256, or raise ChecksumError if it is not the official one."""
    actual = sha256_of(path, show_progress=show_progress)
    expected = OFFICIAL_SHA256[table]
    if actual != expected:
        raise ChecksumError(f"{path.name}: sha256 {actual} != official {expected}")
    return actual


def download(url: str, destination: Path, retries: int = 5) -> None:
    """Download url to destination, resuming from destination.part if it exists."""
    partial = destination.with_name(destination.name + ".part")
    for attempt in range(1, retries + 1):
        offset = partial.stat().st_size if partial.exists() else 0
        request = urllib.request.Request(url, headers={"User-Agent": "cloudopt-trace-downloader"})
        if offset:
            request.add_header("Range", f"bytes={offset}-")
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                if offset and response.status != 206:
                    offset = 0  # The server ignored Range: start again.
                length = response.headers.get("Content-Length")
                total = offset + int(length) if length else None
                done = offset
                with partial.open("ab" if offset else "wb") as out:
                    while chunk := response.read(CHUNK_SIZE):
                        out.write(chunk)
                        done += len(chunk)
                        if total:
                            print(f"\r  {destination.name}: {done * 100 // total:3d}% "
                                  f"({done / 1e9:.2f} / {total / 1e9:.2f} GB)", end="", flush=True)
                print()
            partial.replace(destination)
            return
        except urllib.error.HTTPError as error:
            if error.code == 416 and partial.exists():  # Range past the end: the file is complete.
                partial.replace(destination)
                return
            print(f"\n  attempt {attempt}/{retries} failed: HTTP {error.code}", file=sys.stderr)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            print(f"\n  attempt {attempt}/{retries} failed: {error}", file=sys.stderr)
        time.sleep(min(60, 5 * attempt))
    raise RuntimeError(f"Download failed after {retries} attempts: {url}")


def extract(archive: Path, destination: Path, force: bool = False) -> list[str]:
    """Extract the archive into destination; skip files that already exist unless force."""
    destination.mkdir(parents=True, exist_ok=True)
    extracted = []
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar.getmembers():
            if not member.isfile():
                continue
            target = destination / member.name
            if target.exists() and not force:
                print(f"  {target} already exists, not extracted again (--force to replace)")
                continue
            print(f"  extracting {member.name} ({member.size / 1e9:.2f} GB)")
            tar.extract(member, destination, filter="data")
            extracted.append(member.name)
    return extracted


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--tables",
        nargs="+",
        default=DEFAULT_TABLES,
        choices=[*sorted(OFFICIAL_SHA256), "all"],
        help="tables to fetch (default: machine_meta machine_usage)",
    )
    parser.add_argument("--raw-dir", type=Path, default=PROJECT_ROOT / "data/raw")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--verify-only", action="store_true", help="check existing archives, download nothing")
    parser.add_argument("--extract", action="store_true", help="extract the CSV into <raw-dir>/extracted")
    parser.add_argument("--force", action="store_true", help="overwrite CSV files that are already extracted")
    args = parser.parse_args(argv)
    if "all" in args.tables:
        args.tables = sorted(OFFICIAL_SHA256)
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    args.raw_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = args.raw_dir / "download_manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    failures = []

    for table in args.tables:
        archive = args.raw_dir / archive_name(table)
        print(f"[{table}] {archive} (announced size {ANNOUNCED_SIZE[table]})")
        if not archive.exists():
            if args.verify_only:
                print("  missing")
                failures.append(table)
                continue
            download(f"{args.base_url.rstrip('/')}/{archive_name(table)}", archive)
        try:
            sha = verify(archive, table)
        except ChecksumError as error:
            print(f"  FAILED: {error}", file=sys.stderr)
            if not args.verify_only:
                corrupt = archive.with_name(archive.name + ".bad")
                archive.replace(corrupt)
                print(f"  moved to {corrupt.name}; run the script again to download it again", file=sys.stderr)
            failures.append(table)
            continue
        print(f"  OK sha256 {sha}")
        manifest[table] = {
            "archive": archive.name,
            "bytes": archive.stat().st_size,
            "sha256": sha,
            "official_sha256": OFFICIAL_SHA256[table],
            "verified_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        }
        if args.extract:
            manifest[table]["extracted"] = extract(archive, args.raw_dir / "extracted", force=args.force)

    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    if failures:
        print(f"Checksum or download failure for: {', '.join(failures)}", file=sys.stderr)
        return 1
    print(f"All archives match the official SHA-256. Manifest: {manifest_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
