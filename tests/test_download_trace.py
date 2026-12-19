"""Checksum and extraction logic of scripts/download_alibaba_trace.py (no network)."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import tarfile
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "download_alibaba_trace.py"
spec = importlib.util.spec_from_file_location("download_alibaba_trace", SCRIPT)
trace = importlib.util.module_from_spec(spec)
spec.loader.exec_module(trace)


def make_archive(path: Path, member: str, content: bytes) -> str:
    with tarfile.open(path, "w:gz") as tar:
        info = tarfile.TarInfo(member)
        info.size = len(content)
        tar.addfile(info, io.BytesIO(content))
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_official_checksums_cover_the_six_tables():
    assert set(trace.OFFICIAL_SHA256) == {
        "batch_instance", "batch_task", "container_meta", "container_usage", "machine_meta", "machine_usage",
    }
    assert all(len(sha) == 64 and int(sha, 16) >= 0 for sha in trace.OFFICIAL_SHA256.values())


def test_verify_accepts_matching_sum(tmp_path, monkeypatch):
    archive = tmp_path / "machine_meta.tar.gz"
    sha = make_archive(archive, "machine_meta.csv", b"m_1,0,219,17,96,100,USING\n")
    monkeypatch.setitem(trace.OFFICIAL_SHA256, "machine_meta", sha)
    assert trace.verify(archive, "machine_meta", show_progress=False) == sha


def test_verify_rejects_other_file(tmp_path):
    archive = tmp_path / "machine_meta.tar.gz"
    make_archive(archive, "machine_meta.csv", b"tampered\n")
    with pytest.raises(trace.ChecksumError):
        trace.verify(archive, "machine_meta", show_progress=False)


def test_verify_only_fails_and_keeps_bad_archive(tmp_path):
    archive = tmp_path / "machine_meta.tar.gz"
    make_archive(archive, "machine_meta.csv", b"tampered\n")
    assert trace.main(["--verify-only", "--tables", "machine_meta", "--raw-dir", str(tmp_path)]) == 1
    assert archive.exists()


def test_verify_only_reports_missing_archive(tmp_path):
    assert trace.main(["--verify-only", "--tables", "machine_usage", "--raw-dir", str(tmp_path)]) == 1


def test_extract_writes_csv_and_skips_existing(tmp_path):
    archive = tmp_path / "machine_meta.tar.gz"
    make_archive(archive, "machine_meta.csv", b"m_1,0,219,17,96,100,USING\n")
    destination = tmp_path / "extracted"
    assert trace.extract(archive, destination) == ["machine_meta.csv"]
    assert (destination / "machine_meta.csv").read_bytes() == b"m_1,0,219,17,96,100,USING\n"
    assert trace.extract(archive, destination) == []


def test_extract_refuses_path_outside_destination(tmp_path):
    archive = tmp_path / "evil.tar.gz"
    make_archive(archive, "../evil.csv", b"x\n")
    with pytest.raises(tarfile.FilterError):
        trace.extract(archive, tmp_path / "extracted")


def test_main_writes_manifest(tmp_path, monkeypatch):
    archive = tmp_path / "machine_meta.tar.gz"
    sha = make_archive(archive, "machine_meta.csv", b"m_1,0,219,17,96,100,USING\n")
    monkeypatch.setitem(trace.OFFICIAL_SHA256, "machine_meta", sha)
    assert trace.main(["--tables", "machine_meta", "--raw-dir", str(tmp_path), "--extract"]) == 0
    manifest = (tmp_path / "download_manifest.json").read_text()
    assert sha in manifest and "machine_meta.csv" in manifest
